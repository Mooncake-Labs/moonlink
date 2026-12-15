//! A service mirror owns a persistent slot and a private checkpoint. The slot
//! name doubles as an opaque directory name, independent of SQL identifiers.
use super::{PhysicalError, PhysicalMirror, ReplicationClientError};
use crate::pg_replicate::{connect_control_client, table::TableName, table_init::TableComponents};
use crate::{errored_tables, Error, Result};
use moonlink::{IcebergTableConfig, ReadStateManager, TableEventManager, TableStatusReader};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle, time::sleep};
use tracing::{error, warn};

const PREFIX: &str = "moonlink_physical_";

pub fn new_slot_name() -> String {
    format!("{PREFIX}{}", uuid::Uuid::new_v4().simple())
}

/// Use an ordinary SQL connection. In particular this must work before any
/// database-scoped replication session or publication has been created.
pub async fn default_to_physical(uri: &str) -> Result<bool> {
    let client = connect_control_client(uri).await?;
    let row = client.query_one("SHOW wal_level", &[]).await?;
    match row.get::<_, &str>(0) {
        "replica" => Ok(true),
        "logical" => Ok(false),
        _ => Err(Error::unsupported_source_table(
            "PostgreSQL",
            "set wal_level to replica or higher",
        )),
    }
}

fn directory(base: &str, slot: &str) -> Result<PathBuf> {
    if !slot
        .strip_prefix(PREFIX)
        .is_some_and(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(Error::table_errored(
            "invalid service physical slot in metadata",
        ));
    }
    Ok(Path::new(base).join("physical").join(slot))
}

fn connector_error(error: PhysicalError) -> Error {
    match error {
        PhysicalError::Postgres(e)
        | PhysicalError::Client(ReplicationClientError::TokioPostgresError(e)) => e.into(),
        PhysicalError::Io(e) => e.into(),
        PhysicalError::Sink(e) => e,
        PhysicalError::Storage(e) => e.into(),
        PhysicalError::WriterBusy | PhysicalError::Invalid("WAL stream ended") => {
            std::io::Error::new(std::io::ErrorKind::TimedOut, error).into()
        }
        _ => Error::table_errored(&format!("physical replication failed: {error}")),
    }
}

struct Source {
    uri: String,
    slot: String,
    name: TableName,
    directory: PathBuf,
    components: TableComponents,
}

impl Source {
    async fn open(&self, recovery: bool) -> Result<PhysicalMirror> {
        if recovery && !tokio::fs::try_exists(self.directory.join("physical.sqlite")).await? {
            return Err(Error::table_errored(
                "physical checkpoint missing; drop and re-create the mirror",
            ));
        }
        PhysicalMirror::open(
            &self.uri,
            &self.slot,
            self.name.clone(),
            &self.directory,
            self.components.clone(),
        )
        .await
        .map_err(connector_error)
    }

    async fn serve(self, mut mirror: PhysicalMirror, readers: watch::Sender<Handles>) {
        loop {
            let Err(err) = mirror.run_until(std::future::pending()).await else {
                return;
            };
            let mut failure = connector_error(err);
            let mut delay = 1;
            loop {
                if !failure.is_transient_source_error() {
                    error!(slot = %self.slot, error = %failure, "physical replication stopped");
                    return;
                }
                // The old reader is invalidated by the writer before reopening.
                // Never allow a retry to reseed, replace a slot or skip history.
                warn!(slot = %self.slot, error = %failure, delay, "reconnecting physical mirror");
                sleep(Duration::from_secs(delay)).await;
                delay = (delay * 2).min(30);
                match self.open(true).await {
                    Ok(reopened) => {
                        readers.send_replace(Handles::new(&reopened));
                        mirror = reopened;
                        break;
                    }
                    Err(err) => failure = err,
                }
            }
        }
    }
}

pub(crate) struct Handles {
    pub reader: Arc<ReadStateManager>,
    pub status: TableStatusReader,
    pub events: TableEventManager,
}

impl Handles {
    fn new(mirror: &PhysicalMirror) -> Self {
        Self {
            reader: Arc::new(mirror.reader()),
            status: mirror.resources().table_status_reader.clone(),
            events: mirror.resources().table_event_manager.request_handle(),
        }
    }
}

pub(crate) struct ManagedPhysical {
    pub uri: String,
    slot: String,
    iceberg: IcebergTableConfig,
    pub handles: watch::Receiver<Handles>,
    task: Option<JoinHandle<()>>,
}

impl Drop for ManagedPhysical {
    fn drop(&mut self) {
        // Service shutdown preserves the slot, local state and Iceberg.
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl ManagedPhysical {
    pub async fn start(
        base: &str,
        uri: &str,
        slot: &str,
        table: &str,
        components: TableComponents,
        recovery: bool,
    ) -> Result<Self> {
        let (schema, name) = TableName::parse_schema_name(table)?;
        let directory = directory(base, slot)?;
        let iceberg = components
            .moonlink_table_config
            .iceberg_table_config
            .clone();
        let source = Source {
            uri: uri.into(),
            slot: slot.into(),
            name: TableName { schema, name },
            directory,
            components,
        };
        if !recovery {
            let client = connect_control_client(uri).await?;
            client.query_one(
                "SELECT slot_name FROM pg_catalog.pg_create_physical_replication_slot($1, true)",
                &[&slot],
            ).await?;
        }
        let mirror = match source.open(recovery).await {
            Ok(mirror) => mirror,
            Err(e) => {
                if !recovery {
                    // Never remove an existing Iceberg table on failed bootstrap.
                    if let Err(cleanup) = cleanup(base, uri, slot, None).await {
                        warn!(%slot, error = %cleanup, "failed to release physical slot after bootstrap error");
                    }
                }
                return Err(e);
            }
        };
        let (tx, handles) = watch::channel(Handles::new(&mirror));
        let task = tokio::spawn(source.serve(mirror, tx));
        Ok(Self {
            uri: uri.into(),
            slot: slot.into(),
            iceberg,
            handles,
            task: Some(task),
        })
    }

    /// Server shutdown normally preserves everything for recovery. An explicit
    /// source teardown only releases WAL, leaving the Iceberg data in place.
    pub fn shutdown(&self, drop_all: bool) {
        if let Some(task) = &self.task {
            task.abort();
        }
        if drop_all {
            let uri = self.uri.clone();
            let slot = self.slot.clone();
            tokio::spawn(async move {
                if let Err(error) = drop_slot(&uri, &slot).await {
                    warn!(%slot, %error, "failed to drop physical slot during shutdown");
                }
            });
        }
    }

    pub async fn remove(&mut self, base: &str) -> Result<()> {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        cleanup(base, &self.uri, &self.slot, Some(&self.iceberg)).await
    }
}

async fn drop_slot(uri: &str, slot: &str) -> Result<()> {
    let client = connect_control_client(uri).await?;
    let mut retries = 0;
    loop {
        match client
            .query_opt(
                "SELECT pg_catalog.pg_drop_replication_slot(slot_name)
             FROM pg_catalog.pg_replication_slots
             WHERE slot_name=$1 AND slot_type='physical' AND NOT temporary",
                &[&slot],
            )
            .await
        {
            Err(e)
                if e.code() == Some(&tokio_postgres::error::SqlState::OBJECT_IN_USE)
                    && retries < 100 =>
            {
                retries += 1;
                sleep(Duration::from_millis(50)).await;
            }
            result => {
                result?;
                break;
            }
        }
    }
    Ok(())
}

/// A drop may race the walsender disconnect or a detached blocking checkpoint.
/// Wait for both before allowing another mirror to reuse the Iceberg destination.
pub(crate) async fn cleanup(
    base: &str,
    uri: &str,
    slot: &str,
    iceberg: Option<&IcebergTableConfig>,
) -> Result<()> {
    let dir = directory(base, slot)?;
    drop_slot(uri, slot).await?;
    let lock = match std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join("writer.lock"))
    {
        Ok(file) => {
            let mut retries = 0;
            loop {
                match file.try_lock() {
                    Ok(()) => break,
                    Err(std::fs::TryLockError::WouldBlock) if retries < 200 => {
                        retries += 1;
                        sleep(Duration::from_millis(50)).await;
                    }
                    Err(e) => return Err(std::io::Error::from(e).into()),
                }
            }
            Some(file)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    if let Some(config) = iceberg {
        errored_tables::drop_iceberg_table_files(config).await?;
    }
    if lock.is_some() {
        tokio::fs::remove_dir_all(dir).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_private_slot_names_are_paths_and_drop_targets() {
        let first = new_slot_name();
        assert_ne!(first, new_slot_name());
        assert!(directory("/root", &first)
            .unwrap()
            .starts_with("/root/physical"));
        for invalid in [
            "other_slot",
            "../outside",
            "moonlink_physical_../../data",
            "moonlink_physical_",
        ] {
            assert!(directory("/root", invalid).is_err());
        }
    }
}
