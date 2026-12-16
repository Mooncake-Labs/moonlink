#![warn(warnings)]
//! Physical WAL transport, heap decoding and commit-ordered Iceberg replication.
mod decoder;
mod heap;
pub use heap::{HeapChange, HeapSchema};
pub mod managed;
mod mirror;
mod record;
mod reorder;
pub(crate) mod shared;
pub use mirror::{PhysicalMirror, TemporalMode};
pub use reorder::{CommittedTransaction, ReorderBuffer};

use super::clients::postgres::{build_tls_connector, ReplicationClientError};
use bytes::Bytes;
use decoder::Decoder;
use futures::StreamExt;
use pg_escape::quote_identifier;
use postgres_replication::{protocol::ReplicationMessage, ReplicationStream};
pub use record::{Block, Relation, WalRecord};
use serde::{Deserialize, Serialize};
use std::{
    pin::Pin,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use thiserror::Error;
use tokio::{task::JoinHandle, time::Instant};
use tokio_postgres::{
    config::ReplicationMode, types::PgLsn, Client, Config, SimpleQueryMessage, SimpleQueryRow,
};

#[derive(Debug, Error)]
pub enum PhysicalError {
    #[error("physical mirror directory already in use")]
    WriterBusy,
    #[error(transparent)]
    Sink(#[from] crate::Error),
    #[error(transparent)]
    Storage(#[from] moonlink::Error),
    #[error("physical state store: {0}")]
    State(#[from] rusqlite::Error),
    #[error("physical state worker: {0}")]
    Worker(#[from] tokio::task::JoinError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Client(#[from] ReplicationClientError),
    #[error(transparent)]
    Postgres(#[from] tokio_postgres::Error),
    #[error("physical replication: {0}")]
    Invalid(&'static str),
    #[error("checkpoint at {checkpoint} is ahead of the Iceberg snapshot at {iceberg}")]
    History { checkpoint: PgLsn, iceberg: PgLsn },
    #[error("column {column}: {reason}")]
    Column { column: String, reason: String },
    #[error("invalid WAL at {lsn}: {reason}")]
    Wal { lsn: PgLsn, reason: &'static str },
}

type Result<T> = std::result::Result<T, PhysicalError>;

/// Persist together with the decoder's durable output, before acknowledging.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, bincode::Encode, bincode::Decode,
)]
pub struct WalPosition {
    pub system_id: u64,
    pub timeline: u32,
    pub lsn: u64,
}

/// A connection owns one walsender. Dropping it also releases a temporary slot.
pub struct PhysicalStream {
    stream: Pin<Box<ReplicationStream>>,
    driver: JoinHandle<()>,
    uri: String,
    decoder: Decoder,
    major: u32,
    position: WalPosition,
    flushed: u64,
    stopped: bool,
    next_status: Instant,
}

impl Drop for PhysicalStream {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

async fn query(client: &Client, command: &str) -> Result<SimpleQueryRow> {
    client
        .simple_query(command)
        .await?
        .into_iter()
        .find_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        })
        .ok_or(PhysicalError::Invalid("missing replication response"))
}

fn number<T: std::str::FromStr>(row: &SimpleQueryRow, field: &str) -> Result<T> {
    row.get(field)
        .and_then(|s| s.parse().ok())
        .ok_or(PhysicalError::Invalid("invalid replication response"))
}

fn segment_size(value: &str) -> Result<u64> {
    let size = match value.strip_suffix("MB") {
        Some(mb) => mb.parse::<u64>().ok().and_then(|n| n.checked_mul(1 << 20)),
        None if value == "1GB" => Some(1 << 30),
        _ => None,
    };
    size.filter(|n| n.is_power_of_two() && (1 << 20..=1 << 30).contains(n))
        .ok_or(PhysicalError::Invalid("invalid wal_segment_size"))
}

impl PhysicalStream {
    /// Tail from the server's current flush point with a session-scoped physical slot.
    pub async fn tail(uri: &str) -> Result<Self> {
        Self::connect(uri, None).await
    }

    /// Use an operator-provisioned physical slot and an explicit durable checkpoint.
    /// Never create a replacement slot or silently jump to the current WAL end.
    pub async fn resume(uri: &str, slot: &str, checkpoint: WalPosition) -> Result<Self> {
        if !super::is_valid_slot_name(slot) {
            return Err(PhysicalError::Invalid("invalid physical slot name"));
        }
        Self::connect(uri, Some((slot, checkpoint))).await
    }

    async fn connect(uri: &str, resume: Option<(&str, WalPosition)>) -> Result<Self> {
        let mut config = uri.parse::<Config>()?;
        config.replication_mode(ReplicationMode::Physical);
        let (client, connection) = config.connect(build_tls_connector()?).await?;
        let driver = tokio::spawn(async move {
            if let Err(err) = connection.await {
                tracing::debug!(%err, "physical replication connection closed");
            }
        });

        let version: u32 = number(
            &query(&client, "SHOW server_version_num").await?,
            "server_version_num",
        )?;
        let page_size: u32 = number(
            &query(&client, "SHOW wal_block_size").await?,
            "wal_block_size",
        )?;
        if page_size != decoder::PAGE as u32 {
            return Err(PhysicalError::Invalid("expected 8 KiB WAL pages"));
        }
        let size = query(&client, "SHOW wal_segment_size").await?;
        let segment = segment_size(size.get(0).unwrap_or_default())?;
        let slot = match resume {
            Some((slot, _)) => slot.to_owned(),
            None => {
                let name = format!("moonlink_physical_{}", uuid::Uuid::new_v4().simple());
                query(
                    &client,
                    &format!("CREATE_REPLICATION_SLOT {name} TEMPORARY PHYSICAL RESERVE_WAL"),
                )
                .await?;
                name
            }
        };
        let identity = query(&client, "IDENTIFY_SYSTEM").await?;
        let current = WalPosition {
            system_id: number(&identity, "systemid")?,
            timeline: number(&identity, "timeline")?,
            lsn: u64::from(number::<PgLsn>(&identity, "xlogpos")?),
        };
        let position = resume.map_or(current, |(_, pos)| pos);
        if position.system_id != current.system_id || position.timeline != current.timeline {
            return Err(PhysicalError::Invalid(
                "checkpoint belongs to a different cluster or timeline",
            ));
        }
        if position.lsn == 0 || !position.lsn.is_multiple_of(8) || position.lsn > current.lsn {
            return Err(PhysicalError::Invalid("invalid checkpoint LSN"));
        }
        let decoder = Decoder::new(version / 10000, segment, position, resume.is_none())?;
        let command = format!(
            "START_REPLICATION SLOT {} PHYSICAL {} TIMELINE {}",
            quote_identifier(&slot),
            PgLsn::from(decoder.received()),
            position.timeline
        );
        let copy = client.copy_both_simple::<Bytes>(&command).await?;
        Ok(Self {
            stream: Box::pin(ReplicationStream::new(copy)),
            driver,
            uri: uri.to_owned(),
            decoder,
            major: version / 10000,
            position,
            flushed: 0,
            stopped: false,
            next_status: Instant::now(),
        })
    }

    /// End of the last delivered record, or the initial start point.
    pub fn position(&self) -> WalPosition {
        self.position
    }

    /// Read one complete, CRC-checked record. Reconnect from a durable checkpoint
    /// after any error. The server's advertised WAL end never advances progress.
    pub async fn next_record(&mut self) -> Result<WalRecord> {
        if self.stopped {
            return Err(PhysicalError::Invalid(
                "stream stopped; reconnect from checkpoint",
            ));
        }
        let result = self.read_record().await;
        if result.is_err() {
            // A decode error can consume bytes. Never let a retry step over corruption.
            self.stopped = true;
            self.driver.abort();
        }
        result
    }

    // Drain only data already received. Never wait for a batch to fill while
    // the clock for a checkpoint or a shutdown request is running.
    async fn next_batch(&mut self) -> Result<Vec<WalRecord>> {
        let first = self.next_record().await?;
        let mut bytes = first.raw.len();
        let mut records = vec![first];
        while records.len() < 512 && bytes < (1 << 20) {
            let Some(record) = self.decoder.next()? else {
                break;
            };
            self.position.lsn = record.end_lsn;
            bytes += record.raw.len();
            records.push(record);
        }
        Ok(records)
    }

    async fn read_record(&mut self) -> Result<WalRecord> {
        loop {
            if Instant::now() >= self.next_status {
                self.status(self.flushed).await?;
            }
            if let Some(record) = self.decoder.next()? {
                self.position.lsn = record.end_lsn;
                return Ok(record);
            }
            let message = tokio::select! {
                _ = tokio::time::sleep_until(self.next_status) => continue,
                msg = self.stream.next() => msg.ok_or(PhysicalError::Invalid("WAL stream ended"))??,
            };
            match message {
                ReplicationMessage::XLogData(data) => {
                    self.decoder.push(data.wal_start(), data.into_data())?
                }
                ReplicationMessage::PrimaryKeepAlive(k) => {
                    if k.reply() != 0 {
                        self.status(self.flushed).await?;
                    }
                }
                _ => return Err(PhysicalError::Invalid("unknown replication message")),
            }
        }
    }

    /// Confirm that all records through the current position have been persisted.
    /// This allows PostgreSQL to recycle WAL. No apply/replay progress is claimed.
    pub async fn acknowledge(&mut self) -> Result<()> {
        self.acknowledge_through(self.position.lsn).await
    }

    // A live reader may have advanced beyond the last durable checkpoint.
    async fn acknowledge_through(&mut self, lsn: u64) -> Result<()> {
        if lsn < self.flushed || lsn > self.position.lsn {
            return Err(PhysicalError::Invalid("invalid physical acknowledgement"));
        }
        self.status(lsn).await?;
        self.flushed = lsn;
        Ok(())
    }

    async fn with_heartbeat<T>(&mut self, task: impl std::future::Future<Output = T>) -> Result<T> {
        tokio::pin!(task);
        loop {
            tokio::select! {
                result = &mut task => return Ok(result),
                _ = tokio::time::sleep_until(self.next_status) => {
                    if let Err(error) = self.status(self.flushed).await {
                        // A blocking worker retains the writer lock. Do not
                        // detach it and race a replacement writer on reconnect.
                        let _ = task.await;
                        return Err(error);
                    }
                }
            }
        }
    }

    async fn status(&mut self, flush: u64) -> Result<()> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| PhysicalError::Invalid("invalid system clock"))?
            .as_micros() as i64
            - 946_684_800_000_000;
        self.stream
            .as_mut()
            .standby_status_update(flush.into(), flush.into(), 0.into(), timestamp, 0)
            .await?;
        self.next_status = Instant::now() + Duration::from_secs(5);
        Ok(())
    }
}
