//! A single-table physical mirror feeding Moonlink's normal Iceberg writer.
//! The source slot must be persistent and reserved before opening the mirror.
mod state;
mod worker;
use self::{
    state::{Checkpoint, Store},
    worker::{ReadAhead, Worker},
};
use super::{
    heap::{self, RawChange, Tid},
    shared::{Input, Registration},
    HeapSchema,
    PhysicalError::Invalid,
    PhysicalStream, Relation, Result, WalPosition,
};
use crate::pg_replicate::{
    clients::postgres::ReplicationClient,
    table::TableName,
    table_init::{build_owned_table, TableComponents, TableResources},
    util::PostgresTableRow,
};
use moonlink::{
    row::{IdentityProp, MoonlinkRow},
    BaseIcebergSnapshotFetcher, IcebergSnapshotFetcher, TableEvent, TableEventManager,
};
use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};
use tokio_postgres::types::PgLsn;

/// Storage policy fixed at bootstrap for the lifetime of the mirror.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub enum TemporalMode {
    /// Use native Iceberg fields and reject unrepresentable values.
    #[default]
    Native,
    /// Use ISO text for date/time/timestamp fields, including special values.
    Text,
}

pub struct PhysicalMirror {
    stream: Input,
    worker: Option<Worker>,
    applied: u64,
    restart: WalPosition,
    table: TableResources,
    handler: moonlink::TableHandler,
    durable: u64,
    live: Option<LiveWriter>,
}

// On an error or cancellation step/checkpoint cannot be resumed. Closing
// this guard synchronously also invalidates cached reads and wakes LSN waiters,
// even if the handler has not yet responded to abort().
struct LiveWriter(tokio::sync::watch::Sender<moonlink::TableStatus>);

impl Drop for LiveWriter {
    fn drop(&mut self) {
        self.0.send_if_modified(|status| {
            if matches!(status, moonlink::TableStatus::Healthy) {
                *status = moonlink::TableStatus::Errored(
                    "physical mirror stopped, reacquire a reader after reconnect".into(),
                );
                true
            } else {
                false
            }
        });
    }
}

impl Drop for PhysicalMirror {
    fn drop(&mut self) {
        // The timer and the event loop each own a sender. Dropping just the
        // public resources would leave a second writer alive on reconnect.
        self.live.take();
        self.handler.abort();
    }
}

impl PhysicalMirror {
    /// Store a physical mirror in a local Iceberg warehouse. Give each
    /// database/table its own private root, separate from the source cluster.
    pub async fn open_local(uri: &str, slot: &str, name: TableName, root: &Path) -> Result<Self> {
        Self::open_local_with_temporal_mode(uri, slot, name, root, TemporalMode::Native).await
    }

    pub async fn open_local_with_temporal_mode(
        uri: &str,
        slot: &str,
        name: TableName,
        root: &Path,
        temporal: TemporalMode,
    ) -> Result<Self> {
        use moonlink::{
            AccessorConfig, IcebergCatalogConfig, IcebergTableConfig, MooncakeTableConfig,
            MoonlinkTableConfig, ObjectStorageCache, ObjectStorageCacheConfig, StorageConfig,
        };

        for id in [&name.schema, &name.name] {
            if id.is_empty() || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Err(Invalid(
                    "local mirror requires simple table and schema names",
                ));
            }
        }
        std::fs::create_dir_all(root)?;
        let root = root.canonicalize()?;
        let base = root
            .to_str()
            .ok_or(Invalid("invalid physical mirror directory"))?;
        let accessor = AccessorConfig::new_with_storage_config(StorageConfig::FileSystem {
            root_directory: format!("{base}/warehouse"),
            atomic_write_dir: None,
        });
        let config = IcebergTableConfig {
            namespace: vec![name.schema.clone()],
            table_name: name.name.clone(),
            data_accessor_config: accessor.clone(),
            metadata_accessor_config: IcebergCatalogConfig::File {
                accessor_config: accessor,
            },
        };
        Self::open_with_temporal_mode(
            uri,
            slot,
            name,
            &root.join("state"),
            TableComponents {
                read_state_filepath_remap: Arc::new(|path| path),
                object_storage_cache: ObjectStorageCache::new(ObjectStorageCacheConfig::new(
                    1 << 30,
                    format!("{base}/cache"),
                    true,
                )),
                moonlink_table_config: MoonlinkTableConfig {
                    physical_slot: None,
                    mooncake_table_config: MooncakeTableConfig::new(format!("{base}/temp")),
                    iceberg_table_config: config,
                },
            },
            temporal,
        )
        .await
    }

    pub fn resources(&self) -> &TableResources {
        &self.table
    }

    /// Obtain a live union reader before handing the mirror to `run_until`.
    /// The handle is scoped to this writer. Reacquire it after a reconnect.
    pub fn reader(&self) -> moonlink::ReadStateManager {
        self.table.read_state_manager.clone()
    }

    pub fn durable_lsn(&self) -> u64 {
        self.durable
    }

    /// Open or recover a dedicated Iceberg target. Keep the state directory
    /// together with the reserved slot. Use a private directory per mirror.
    pub async fn open(
        uri: &str,
        slot: &str,
        name: TableName,
        directory: &Path,
        components: TableComponents,
    ) -> Result<Self> {
        Self::open_with_temporal_mode(uri, slot, name, directory, components, TemporalMode::Native)
            .await
    }

    pub async fn open_with_temporal_mode(
        uri: &str,
        slot: &str,
        name: TableName,
        directory: &Path,
        components: TableComponents,
        temporal: TemporalMode,
    ) -> Result<Self> {
        Self::open_inner(uri, slot, name, directory, components, temporal, None).await
    }

    pub(super) async fn open_inner(
        uri: &str,
        slot: &str,
        name: TableName,
        directory: &Path,
        mut components: TableComponents,
        temporal: TemporalMode,
        managed: Option<(&Registration, bool)>,
    ) -> Result<Self> {
        let (client, connection) = ReplicationClient::connect(uri, false).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let client = &client.postgres_client;
        let require_checkpoint = managed.is_some_and(|(_, recovery)| recovery);
        let directory_path = directory;
        let directory = directory.to_owned();
        let (mut store, previous) = tokio::task::spawn_blocking(move || {
            if require_checkpoint {
                Store::recover(&directory)
            } else {
                Store::open(&directory)
            }
        })
        .await??;
        let quoted = name.as_quoted_identifier();
        // A short SHARE lock fences earlier writers, including prepared
        // transactions. A second connection takes a repeatable-read snapshot
        // and ACCESS SHARE under that fence. Release writers before the scan.
        let mut fence = None;
        if previous.is_none() {
            let (guard, connection) = ReplicationClient::connect(uri, false).await?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            guard
                .postgres_client
                .batch_execute(&format!(
                    "BEGIN; SET LOCAL lock_timeout='5s'; LOCK TABLE ONLY {quoted} IN SHARE MODE"
                ))
                .await?;
            fence = Some(guard);
        }
        client
            .batch_execute(&format!(
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL lock_timeout='5s';
             SET LOCAL row_security=off; SET LOCAL search_path=pg_catalog;
             LOCK TABLE ONLY {quoted} IN ACCESS SHARE MODE"
            ))
            .await?;
        let row = client.query_opt(
            "SELECT restart_lsn, (pg_control_system()).system_identifier::text,
                    (pg_control_checkpoint()).timeline_id, pg_current_wal_insert_lsn(),
                    pg_current_snapshot()::text, current_setting('server_version_num')::int / 10000
             FROM pg_catalog.pg_replication_slots
             WHERE slot_name=$1 AND slot_type='physical' AND NOT temporary AND restart_lsn IS NOT NULL AND (NOT active OR $2)",
            &[&slot, &managed.is_some()]).await?.ok_or(Invalid("expected a reserved persistent physical slot"))?;
        if let Some(guard) = fence {
            guard.postgres_client.batch_execute("COMMIT").await?;
        }
        let major = row.get::<_, i32>(5) as u32;
        let head = WalPosition {
            system_id: row
                .get::<_, &str>(1)
                .parse()
                .map_err(|_| Invalid("invalid system ID"))?,
            timeline: row.get::<_, i32>(2) as u32,
            lsn: row.get::<_, PgLsn>(3).into(),
        };
        let position = previous.as_ref().map_or(head, |c| c.position);
        if position.system_id != head.system_id || position.timeline != head.timeline {
            return Err(Invalid("source cluster or timeline changed"));
        }
        if position.lsn > head.lsn {
            return Err(Invalid("checkpoint ahead of source WAL"));
        }
        if u64::from(row.get::<_, PgLsn>(0)) > position.lsn {
            return Err(Invalid("physical slot advanced beyond local state"));
        }
        let schema = HeapSchema::load(uri, head.system_id, &name).await?;
        let config = &components.moonlink_table_config.iceberg_table_config;
        let target = (
            config.metadata_accessor_config.get_warehouse_uri(),
            config.namespace.clone(),
            config.table_name.clone(),
        );
        // Preserve the original native schema identity for existing checkpoints.
        let mut source = format!("{:?} {:?}", schema.table, schema.toast);
        let schema = if temporal == TemporalMode::Text {
            source.push_str(" temporal=text");
            schema.with_temporal_text()
        } else {
            schema
        };
        let fetcher = IcebergSnapshotFetcher::new(config.clone()).await?;
        let durable = fetcher.get_flush_lsn().await?.unwrap_or(0);
        let checkpoint = match previous {
            Some(mut state) => {
                if state.applied > position.lsn || durable > head.lsn {
                    return Err(Invalid("invalid Iceberg or checkpoint WAL boundary"));
                }
                if state.slot != slot {
                    return Err(Invalid("physical slot changed"));
                }
                if state.relation != schema.relation() {
                    return Err(Invalid("source relation changed"));
                }
                if state.source != source {
                    return Err(Invalid("source schema or temporal mode changed"));
                }
                if state.destination != target {
                    return Err(Invalid("Iceberg destination changed"));
                }
                if state.major != 0 && state.major != major {
                    return Err(Invalid("PostgreSQL major version changed"));
                }
                if state.applied > durable {
                    return Err(super::PhysicalError::History {
                        checkpoint: state.applied.into(),
                        iceberg: durable.into(),
                    });
                }
                if state.major == 0 {
                    state.major = major;
                    store.save(&state)?;
                }
                state
            }
            None => {
                if fetcher.fetch_table_schema().await?.is_some() {
                    return Err(Invalid(
                        "refusing to bootstrap over an existing Iceberg table",
                    ));
                }
                store.seed(client, &quoted, &schema).await?;
                let seed_pending =
                    store
                        .db
                        .query_row("SELECT EXISTS (SELECT 1 FROM heap)", [], |r| r.get(0))?;
                let state = Checkpoint {
                    position,
                    applied: 0,
                    relation: schema.relation(),
                    source,
                    destination: target,
                    slot: slot.to_owned(),
                    major,
                    seed_pending,
                };
                store.save(&state)?;
                state
            }
        };
        client.batch_execute("COMMIT").await?;
        // An asynchronous commit can be visible before the primary has flushed
        // the last bytes of the WAL record. Resume only at a complete boundary.
        let lsn = PgLsn::from(position.lsn);
        tokio::time::timeout(Duration::from_secs(15), async {
            while !client
                .query_one("SELECT pg_current_wal_flush_lsn() >= $1", &[&lsn])
                .await?
                .get::<_, bool>(0)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, tokio_postgres::Error>(())
        })
        .await
        .map_err(|_| Invalid("timed out waiting for bootstrap WAL"))??;
        let stream = if let Some((registration, _)) = managed {
            registration.subscribe(uri, major, position).await?
        } else {
            let stream = PhysicalStream::resume(uri, slot, position).await?;
            if stream.major != major {
                return Err(Invalid("inconsistent source WAL version"));
            }
            Input::Dedicated(Box::new(stream))
        };
        let settings = &mut components.moonlink_table_config.mooncake_table_config;
        settings.append_only = false;
        settings.row_identity = IdentityProp::FullRow;
        let (table, handler, status) = build_owned_table(
            "physical-writer".into(),
            schema.arrow.clone(),
            directory_path
                .to_str()
                .ok_or(Invalid("invalid work directory"))?,
            components,
            // Leave room for WAL transport and read materialization in a
            // 200 ms budget. This only schedules in-process union snapshots.
            || moonlink::TableHandlerTimer::with_snapshot_interval(Duration::from_millis(40)),
            Some(store.writer_lock.clone()),
        )
        .await?;
        let seed = checkpoint.seed_pending;
        let applied = checkpoint.applied;
        let worker = Worker {
            store,
            schema,
            checkpoint,
            sender: table.event_sender.clone(),
            commits: table.commit_state.as_ref().unwrap().clone(),
            replication: table.replication_state.clone(),
            replay_through: durable,
            queued_bytes: 0,
        };
        let mut mirror = Self {
            stream,
            worker: Some(worker),
            table,
            handler,
            durable,
            applied,
            restart: position,
            live: Some(LiveWriter(status)),
        };
        if seed {
            mirror.work(Worker::bootstrap).await?;
            mirror.checkpoint().await?;
        }
        // Also cover the initial position of an empty or recovered table.
        mirror.table.replication_state.mark(position.lsn);
        Ok(mirror)
    }

    // Disk, CPU and blocking channel sends stay off the Tokio reactor. Keep
    // reporting the previous safe LSN while a large commit is reconstructed.
    async fn work<T: Send + 'static>(
        &mut self,
        job: impl FnOnce(&mut Worker) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mut worker = self
            .worker
            .take()
            .ok_or(Invalid("physical state worker stopped"))?;
        let task = tokio::task::spawn_blocking(move || {
            let result = job(&mut worker);
            (worker, result)
        });
        let (worker, result) = self.stream.with_heartbeat(task).await??;
        self.applied = worker.checkpoint.applied;
        self.worker = Some(worker);
        result
    }

    pub fn restart_position(&self) -> WalPosition {
        self.restart
    }

    /// Process a single record for callers controlling the checkpoint cadence.
    /// Discard the mirror after cancellation or any error.
    pub async fn step(&mut self) -> Result<Option<u64>> {
        let live = self
            .live
            .take()
            .ok_or(Invalid("reopen the physical mirror"))?;
        self.table.table_event_manager.check_healthy()?;
        let record = self.stream.next_record().await?;
        let result = self.work(move |w| w.process(&[record])).await?;
        self.live = Some(live);
        Ok(result)
    }

    /// Checkpoint open transactions too. They can span many snapshots and
    /// no longer pin the physical replication slot.
    pub async fn run_until(mut self, stop: impl std::future::Future<Output = ()>) -> Result<u64> {
        if self.live.is_none() {
            return Err(Invalid("reopen the physical mirror"));
        }
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        // Report the already durable resume boundary even on an idle primary.
        // A previous process may have died just before sending this feedback.
        if self.stream.position() == self.restart {
            self.stream.acknowledge_through(self.restart.lsn).await?;
        }
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tokio::pin!(stop);
        loop {
            tokio::select! {
                _ = &mut stop => {
                    self.checkpoint().await?;
                    return Ok(self.durable);
                }
                _ = tick.tick() => {
                    self.table.table_event_manager.check_healthy()?;
                    if self.stream.position() != self.restart {
                        self.checkpoint_inner(true).await?;
                    }
                }
                batch = self.stream.next_batch() => {
                    let records = batch?;
                    self.work(move |w| w.process(&records)).await?;
                }
            }
        }
    }

    /// Persist Iceberg first, then atomically commit tuples, pending WAL and
    /// the decoder position. A crash at any point replays from the older state.
    pub async fn checkpoint(&mut self) -> Result<WalPosition> {
        // Callers driving step() expect the next record to remain unread.
        self.checkpoint_inner(false).await
    }

    async fn checkpoint_inner(&mut self, streaming: bool) -> Result<WalPosition> {
        let live = self
            .live
            .take()
            .ok_or(Invalid("reopen the physical mirror"))?;
        self.table.table_event_manager.check_healthy()?;
        let request = if self.applied > self.durable {
            let start = request_flush(&mut self.table.table_event_manager, self.applied);
            let bounded = tokio::time::timeout(Duration::from_secs(120), start);
            Some(
                self.stream
                    .with_heartbeat(bounded)
                    .await?
                    .map_err(|_| Invalid("Iceberg writer stalled"))?,
            )
        } else {
            None
        };
        let pos = self.finish_checkpoint(streaming, request).await?;
        self.live = Some(live);
        Ok(pos)
    }

    async fn finish_checkpoint(
        &mut self,
        streaming: bool,
        request: Option<impl std::future::Future<Output = Result<()>>>,
    ) -> Result<WalPosition> {
        let start = std::time::Instant::now();
        let pos = self.stream.position();
        let applied = self.applied;
        let mut ahead = ReadAhead::default();
        if let Some(wait) = request {
            let flush = tokio::time::timeout(Duration::from_secs(300), wait);
            tokio::pin!(flush);
            let result = loop {
                if !streaming || !ahead.has_capacity() {
                    break self.stream.with_heartbeat(flush).await?;
                }
                tokio::select! {
                    biased;
                    result = &mut flush => break result,
                    batch = self.stream.next_batch() => {
                        let records = batch?;
                        ahead = self.work(move |worker| {
                            ahead.push(worker, Arc::unwrap_or_clone(records))?;
                            Ok(ahead)
                        }).await?;
                    }
                }
            };
            result.map_err(|_| Invalid("Iceberg flush timed out"))??;
            self.table.table_event_manager.check_healthy()?;
            self.durable = applied;
        }
        self.work(move |worker| ahead.save(worker, pos, applied))
            .await?;
        self.stream.acknowledge_through(pos.lsn).await?;
        tracing::info!(
            target: "moonlink_physical",
            restart_lsn = %PgLsn::from(pos.lsn),
            iceberg_lsn = %PgLsn::from(self.durable),
            elapsed_ms = start.elapsed().as_millis(),
            "physical checkpoint persisted"
        );
        self.restart = pos;
        Ok(pos)
    }

    // Hold the completion notification until a later commit is readable.
    // The actual Iceberg publication and all slot feedback are real.
    #[cfg(all(test, feature = "physical-integration"))]
    pub(in crate::pg_replicate) async fn delay_confirmation_until_read(
        &mut self,
        marker: u64,
    ) -> Result<WalPosition> {
        let reader = self.reader();
        request_flush(&mut self.table.table_event_manager, self.applied)
            .await
            .await?;
        self.finish_checkpoint(
            true,
            Some(async move {
                reader.try_read(Some(marker)).await?;
                Ok(())
            }),
        )
        .await
    }
}

// The receivers are independent of the handler, so we can keep feeding it
// committed rows while waiting for publication of the checkpoint.
async fn request_flush(
    manager: &mut TableEventManager,
    lsn: u64,
) -> impl std::future::Future<Output = Result<()>> + use<> {
    // The normal force-snapshot answer can include replication progress
    // observed while the table was idle. It can even be cached from a request
    // preceding our writes. Physical mirrors never send ReplicationProgress,
    // so only a completed Iceberg snapshot advances this flush receiver.
    let mut flush = manager.subscribe_flush_lsn();
    let mut result = manager.initiate_snapshot(lsn).await;
    async move {
        while *flush.borrow_and_update() < lsn {
            tokio::select! {
                changed = flush.changed() => {
                    changed.map_err(|_| Invalid("Iceberg flush channel closed"))?;
                }
                changed = result.changed() => {
                    changed.map_err(|_| Invalid("Iceberg snapshot channel closed"))?;
                    if let Some(Err(err)) = &*result.borrow_and_update() {
                        return Err(err.clone().into());
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use moonlink::event_sync::create_table_event_syncer;

    #[tokio::test]
    async fn physical_snapshot_waits_for_actual_iceberg_flush() {
        let (signals, rx) = create_table_event_syncer();
        let (tx, mut events) = tokio::sync::mpsc::channel(4);
        let mut manager = TableEventManager::new(tx, rx);
        // A periodic force request observed replication progress while a
        // recovered table was idle. Its answer is cached before our write.
        signals.flush_lsn_tx.send_replace(41);
        signals
            .force_snapshot_completion_tx
            .send_replace(Some(Ok(42)));
        let mut waiting = std::pin::pin!(request_flush(&mut manager, 42).await);
        assert!(
            futures::poll!(&mut waiting).is_pending(),
            "checkpoint escaped before Iceberg persisted commit 42"
        );
        assert!(matches!(
            events.try_recv().unwrap(),
            TableEvent::ForceSnapshot { lsn: Some(42) }
        ));
        signals
            .force_snapshot_completion_tx
            .send_replace(Some(Ok(42)));
        assert!(futures::poll!(&mut waiting).is_pending());
        signals.flush_lsn_tx.send_replace(42);
        waiting.await.unwrap();
    }
}
