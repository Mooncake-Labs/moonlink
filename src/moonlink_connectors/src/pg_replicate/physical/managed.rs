//! A mirror has a private checkpoint and shares the source cluster's slot.
use super::shared::Registration;
use super::{PhysicalError, PhysicalMirror, ReplicationClientError};
use crate::pg_replicate::{connect_control_client, table::TableName, table_init::TableComponents};
use crate::{errored_tables, Error, Result};
use moonlink::PhysicalSlot;
use moonlink::{IcebergTableConfig, ReadStateManager, TableEventManager, TableStatusReader};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle, time::sleep};
use tokio_postgres::Client;
use tracing::{error, warn};

const PREFIX: &str = "moonlink_physical_";
// A failed or interrupted CREATE may have reserved WAL but never owned the
// destination. Never reopen it or remove pre-existing Iceberg files on DROP.
const BOOTSTRAPPING: &str = "bootstrap.pending";

pub(crate) async fn bootstrapping(base: &str, slot: &str) -> Result<bool> {
    Ok(tokio::fs::try_exists(directory(base, slot)?.join(BOOTSTRAPPING)).await?)
}

pub fn new_slot_name() -> String {
    format!("{PREFIX}{}", uuid::Uuid::new_v4().simple())
}

/// Physical WAL covers every database. Use the same cluster discriminator
/// as the logical connector, excluding the database and connection spelling.
pub async fn cluster_key(uri: &str) -> Result<String> {
    let client = connect_control_client(uri).await?;
    Ok(client.query_one(
        "SELECT (pg_catalog.pg_control_system()).system_identifier::text || '/' || pg_catalog.current_setting('port')",
        &[],
    ).await?.get(0))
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
    if !slot.strip_prefix(PREFIX).is_some_and(|id| {
        id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    }) {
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
    registration: Registration,
    uri: String,
    slot: String,
    name: TableName,
    directory: PathBuf,
    components: TableComponents,
}

impl Source {
    async fn open(&self, recovery: bool) -> Result<PhysicalMirror> {
        if recovery && tokio::fs::try_exists(self.directory.join(BOOTSTRAPPING)).await? {
            return Err(Error::table_errored(
                "interrupted physical bootstrap; drop and re-create the mirror",
            ));
        }
        PhysicalMirror::open_inner(
            &self.uri,
            &self.slot,
            self.name.clone(),
            &self.directory,
            self.components.clone(),
            super::TemporalMode::Native,
            Some((&self.registration, recovery)),
        )
        .await
        .map_err(connector_error)
    }

    async fn bootstrap(&self, create_slot: bool) -> Result<PhysicalMirror> {
        let control = if create_slot {
            Some(connect_control_client(&self.uri).await?)
        } else {
            None
        };
        // Never reuse private state from another creation attempt.
        tokio::fs::create_dir_all(self.directory.parent().unwrap()).await?;
        tokio::fs::create_dir(&self.directory).await?;
        let pending = self.directory.join(BOOTSTRAPPING);
        tokio::fs::File::create_new(&pending)
            .await?
            .sync_all()
            .await?;

        // Keep the creating session until the seed has completed. A source
        // that denies new connections must still be able to release its WAL.
        let reservation = match &control {
            Some(client) => client.query_one(
                "SELECT slot_name FROM pg_catalog.pg_create_physical_replication_slot($1, true)",
                &[&self.slot],
            ).await.map(|_| ()),
            None => Ok(()),
        };
        // A definite refusal grants no ownership. A lost response leaves
        // the outcome uncertain, so retain the marker until rollback.
        if let Err(e) = &reservation {
            if e.as_db_error().is_some_and(|db| db.severity() == "ERROR") {
                tokio::fs::remove_file(&pending).await?;
                tokio::fs::remove_dir(&self.directory).await?;
                return Err(reservation.unwrap_err().into());
            }
        }
        let open = async {
            reservation?;
            let mirror = self.open(false).await?;
            tokio::fs::remove_file(&pending).await?;
            Ok::<_, Error>(mirror)
        }
        .await;
        let Err(failure) = open else {
            return open;
        };
        if let Err(e) = self.rollback(control.as_ref()).await {
            return Err(Error::table_errored(&format!(
                "{failure}; cleanup of physical slot {} is pending: {e}",
                self.slot
            )));
        }
        Err(failure)
    }

    async fn rollback(&self, control: Option<&Client>) -> Result<()> {
        if let Some(client) = control {
            if let Err(e) = release_slot(client, &self.slot).await {
                if !client.is_closed() {
                    return Err(e);
                }
                drop_slot(&self.uri, &self.slot).await?;
            }
        }
        remove_files(&self.directory, None).await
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
    pub binding: PhysicalSlot,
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
        registration: Registration,
        table: &str,
        components: TableComponents,
        recovery: bool,
        create_slot: bool,
    ) -> Result<Self> {
        let (schema, name) = TableName::parse_schema_name(table)?;
        let binding = components
            .moonlink_table_config
            .physical_slot
            .clone()
            .unwrap();
        directory(base, binding.name())?;
        let directory = directory(base, binding.member())?;
        let iceberg = components
            .moonlink_table_config
            .iceberg_table_config
            .clone();
        let source = Source {
            registration,
            uri: uri.into(),
            slot: binding.name().into(),
            name: TableName { schema, name },
            directory,
            components,
        };
        let mirror = if recovery {
            source.open(true).await?
        } else {
            source.bootstrap(create_slot).await?
        };
        let (tx, handles) = watch::channel(Handles::new(&mirror));
        let task = tokio::spawn(source.serve(mirror, tx));
        Ok(Self {
            uri: uri.into(),
            binding,
            iceberg,
            handles,
            task: Some(task),
        })
    }

    pub async fn stop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }

    pub async fn remove(&mut self, base: &str, last: bool) -> Result<()> {
        self.stop().await;
        cleanup(base, &self.uri, &self.binding, last, Some(&self.iceberg)).await
    }
}

/// An errored or pending mirror may still own a valid checkpoint. Only an
/// interrupted initial copy can release WAL without an explicit DROP.
pub struct CleanupCandidate {
    pub(crate) base: String,
    pub(crate) uri: String,
    pub(crate) binding: PhysicalSlot,
}

impl CleanupCandidate {
    pub fn slot(&self) -> &str {
        self.binding.name()
    }

    pub async fn interrupted(&self) -> Result<bool> {
        bootstrapping(&self.base, self.binding.member()).await
    }

    pub(crate) async fn release_slot(&self) -> Result<()> {
        directory(&self.base, self.slot())?;
        tokio::time::timeout(Duration::from_secs(10), drop_slot(&self.uri, self.slot()))
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "physical slot cleanup timed out",
                )
            })??;
        Ok(())
    }

    pub(crate) async fn remove_private_state(&self) -> Result<()> {
        remove_files(&directory(&self.base, self.binding.member())?, None).await
    }
}

pub(crate) async fn drop_slot(uri: &str, slot: &str) -> Result<()> {
    let client = connect_control_client(uri).await?;
    release_slot(&client, slot).await
}

async fn release_slot(client: &Client, slot: &str) -> Result<()> {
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
            // A concurrent explicit DROP may have released our slot after
            // pg_replication_slots was read but before the function ran.
            Err(e) if e.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_OBJECT) => break,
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
    binding: &PhysicalSlot,
    last: bool,
    iceberg: Option<&IcebergTableConfig>,
) -> Result<()> {
    let dir = directory(base, binding.member())?;
    if last {
        directory(base, binding.name())?;
        drop_slot(uri, binding.name()).await?;
    }
    let iceberg = if bootstrapping(base, binding.member()).await? {
        None
    } else {
        iceberg
    };
    remove_files(&dir, iceberg).await
}

async fn remove_files(dir: &Path, iceberg: Option<&IcebergTableConfig>) -> Result<()> {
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
    // A failed CREATE can stop before Store::open creates writer.lock.
    // Keep the lock, if present, through removal of the private directory.
    match tokio::fs::remove_dir_all(dir).await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    drop(lock);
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
            "moonlink_physical_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "../outside",
            "moonlink_physical_../../data",
            "moonlink_physical_",
        ] {
            assert!(directory("/root", invalid).is_err());
        }
    }

    #[tokio::test]
    async fn cleanup_before_writer_lock_is_idempotent_and_scoped() {
        let root = tempfile::tempdir().unwrap();
        let base = root.path().to_str().unwrap();
        let slot = new_slot_name();
        let dir = directory(base, &slot).unwrap();
        let sibling = directory(base, &new_slot_name()).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir(&sibling).unwrap();
        std::fs::write(dir.join(BOOTSTRAPPING), []).unwrap();
        assert!(bootstrapping(base, &slot).await.unwrap());
        for _ in 0..2 {
            remove_files(&dir, None).await.unwrap();
            assert!(!dir.exists());
            assert!(sibling.exists());
        }
    }
}
