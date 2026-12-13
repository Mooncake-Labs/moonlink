//! A single-table physical mirror feeding Moonlink's normal Iceberg writer.
//! The source slot must be persistent and reserved before opening the mirror.
mod state;
use self::state::State;
use super::{
    heap::{self, RawChange, Tid},
    CommittedTransaction, HeapSchema,
    PhysicalError::Invalid,
    PhysicalStream, Relation, ReorderBuffer, Result, WalPosition,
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
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio_postgres::types::PgLsn;

enum Change {
    Insert(MoonlinkRow),
    Delete(MoonlinkRow),
}

pub struct PhysicalMirror {
    stream: PhysicalStream,
    schema: HeapSchema,
    reorder: ReorderBuffer,
    state: State,
    directory: PathBuf,
    _lock: std::fs::File,
    table: TableResources,
    handler: moonlink::TableHandler,
    durable: u64,
    stopped: bool,
}

impl Drop for PhysicalMirror {
    fn drop(&mut self) {
        // The timer and the event loop each own a sender. Dropping just the
        // public resources would leave a second writer alive on reconnect.
        self.handler.abort();
    }
}

impl PhysicalMirror {
    /// Store a physical mirror in a local Iceberg warehouse. Give each
    /// database/table its own private root, separate from the source cluster.
    pub async fn open_local(uri: &str, slot: &str, name: TableName, root: &Path) -> Result<Self> {
        use moonlink::{
            AccessorConfig, IcebergCatalogConfig, IcebergTableConfig, MooncakeTableConfig,
            MoonlinkTableConfig, ObjectStorageCache, ObjectStorageCacheConfig, StorageConfig,
        };
        use std::sync::Arc;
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
        Self::open(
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
                    mooncake_table_config: MooncakeTableConfig::new(format!("{base}/temp")),
                    iceberg_table_config: config,
                },
            },
        )
        .await
    }

    pub fn resources(&self) -> &TableResources {
        &self.table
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
        mut components: TableComponents,
    ) -> Result<Self> {
        let (client, connection) = ReplicationClient::connect(uri, false).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let client = &client.postgres_client;
        let quoted = name.as_quoted_identifier();
        std::fs::create_dir_all(directory)?;
        let writer_lock = std::fs::File::create(directory.join("writer.lock"))?;
        writer_lock
            .try_lock()
            .map_err(|_| Invalid("physical mirror directory already in use"))?;
        let previous = State::load(directory)?;
        // SHARE waits for earlier writers (including prepared writers). Keep
        // it until the seed and its WAL boundary are fixed. Recovery only
        // needs to exclude DDL during schema validation.
        let lock = if previous.is_none() {
            "SHARE"
        } else {
            "ACCESS SHARE"
        };
        client
            .batch_execute(&format!(
                "BEGIN; SET LOCAL row_security = off; LOCK TABLE ONLY {quoted} IN {lock} MODE"
            ))
            .await?;
        let row = client.query_opt(
            "SELECT restart_lsn, (pg_control_system()).system_identifier::text,
                    (pg_control_checkpoint()).timeline_id, pg_current_wal_insert_lsn()
             FROM pg_catalog.pg_replication_slots
             WHERE slot_name=$1 AND slot_type='physical' AND NOT temporary AND restart_lsn IS NOT NULL",
            &[&slot]).await?.ok_or(Invalid("expected a reserved persistent physical slot"))?;
        let position = if let Some(state) = &previous {
            state.position
        } else {
            let lsn: PgLsn = row.get(3);
            // Include locally committed asynchronous writes in the seed, and
            // start at a record boundary even if the flush point is mid-page.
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
            WalPosition {
                system_id: row
                    .get::<_, &str>(1)
                    .parse()
                    .map_err(|_| Invalid("invalid system ID"))?,
                timeline: row.get::<_, i32>(2) as u32,
                lsn: lsn.into(),
            }
        };
        if u64::from(row.get::<_, PgLsn>(0)) > position.lsn {
            return Err(Invalid("physical slot advanced beyond local state"));
        }
        let stream = PhysicalStream::resume(uri, slot, position).await?;
        let schema = stream.heap_schema(&name).await?;
        let config = &components.moonlink_table_config.iceberg_table_config;
        let target = (
            config.metadata_accessor_config.get_warehouse_uri(),
            config.namespace.clone(),
            config.table_name.clone(),
        );
        let source = format!("{:?} {:?}", schema.table, schema.toast);
        let fetcher = IcebergSnapshotFetcher::new(config.clone()).await?;
        let durable = fetcher.get_flush_lsn().await?.unwrap_or(0);
        let state = match previous {
            Some(state) => {
                if state.slot != slot {
                    return Err(Invalid("physical slot changed"));
                }
                if state.relation != schema.relation() {
                    return Err(Invalid("source relation changed"));
                }
                if state.source != source {
                    return Err(Invalid("source schema changed"));
                }
                if state.destination != target {
                    return Err(Invalid("Iceberg destination changed"));
                }
                if state.applied > durable {
                    return Err(super::PhysicalError::History {
                        checkpoint: state.applied.into(),
                        iceberg: durable.into(),
                    });
                }
                state
            }
            None => {
                if fetcher.fetch_table_schema().await?.is_some() {
                    return Err(Invalid(
                        "refusing to bootstrap over an existing Iceberg table",
                    ));
                }
                let mut state = State {
                    position,
                    applied: 0,
                    relation: schema.relation(),
                    source,
                    destination: target,
                    slot: slot.to_string(),
                    toast: heap::Toast::default(),
                    rows: HashMap::new(),
                };
                state.seed(client, &quoted, &schema).await?;
                for tuple in state.rows.values() {
                    schema.tuple_with_toast(tuple, Some(&state.toast))?;
                }
                state.save(directory)?;
                state
            }
        };
        client.batch_execute("COMMIT").await?;
        let settings = &mut components.moonlink_table_config.mooncake_table_config;
        settings.append_only = false;
        settings.row_identity = IdentityProp::FullRow;
        let (table, handler) = build_owned_table(
            "physical-writer".into(),
            schema.arrow.clone(),
            directory
                .to_str()
                .ok_or(Invalid("invalid work directory"))?,
            components,
        )
        .await?;
        let mut mirror = Self {
            stream,
            schema,
            reorder: ReorderBuffer::new(256 << 20),
            state,
            directory: directory.to_owned(),
            _lock: writer_lock,
            handler,
            table,
            durable,
            stopped: false,
        };
        if mirror.state.applied == 0 && !mirror.state.rows.is_empty() {
            if durable == 0 {
                for tuple in mirror.state.rows.values() {
                    let row = PostgresTableRow(
                        mirror
                            .schema
                            .tuple_with_toast(tuple, Some(&mirror.state.toast))?,
                    )
                    .into();
                    mirror
                        .send(TableEvent::Append {
                            row,
                            lsn: position.lsn,
                            xact_id: None,
                        })
                        .await?;
                }
                mirror.commit(position.lsn).await?;
            }
            mirror.state.applied = position.lsn;
            mirror.checkpoint().await?;
        }
        Ok(mirror)
    }

    async fn send(&self, event: TableEvent) -> Result<()> {
        self.table
            .event_sender
            .send(event)
            .await
            .map_err(|_| Invalid("Iceberg writer stopped"))
    }

    async fn commit(&self, lsn: u64) -> Result<()> {
        self.send(TableEvent::Commit { lsn, xact_id: None }).await?;
        self.table.commit_state.as_ref().unwrap().mark(lsn);
        self.table.replication_state.mark(lsn);
        Ok(())
    }

    /// Process one WAL record. Returns a commit end LSN only for a transaction
    /// delivered to this table. After cancellation or failure reopen the mirror.
    pub async fn step(&mut self) -> Result<Option<u64>> {
        if self.stopped {
            return Err(Invalid("reopen the physical mirror"));
        }
        self.stopped = true;
        self.table.table_event_manager.check_healthy()?;
        let record = self.stream.next_record().await?;
        self.process(record).await
    }

    /// Checkpoint on a timer, even for quiet tables. Never interrupt delivery
    /// of a transaction when stopping or when the snapshot timer fires.
    pub async fn run_until(mut self, stop: impl std::future::Future<Output = ()>) -> Result<u64> {
        if self.stopped {
            return Err(Invalid("reopen the physical mirror"));
        }
        let mut tick = tokio::time::interval(Duration::from_secs(5));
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
                    if self.state.applied > self.durable ||
                       (self.reorder.is_empty() && self.stream.position().lsn.saturating_sub(self.state.position.lsn) >= 16 << 20) {
                        self.checkpoint().await?;
                    }
                }
                record = self.stream.next_record() => { self.process(record?).await?; }
            }
        }
    }

    async fn process(&mut self, record: super::WalRecord) -> Result<Option<u64>> {
        let result = if let Some(tx) = self.reorder.push(&self.schema, record)? {
            self.apply(tx).await?
        } else {
            None
        };
        self.stopped = false;
        Ok(result)
    }

    async fn apply(&mut self, tx: CommittedTransaction) -> Result<Option<u64>> {
        // Validate the complete transaction before sending the first table
        // event. A failure discards the in-memory TID index on reconnect.
        let changes = reconstruct(&self.schema, &mut self.state, &tx)?;
        if changes.is_empty() {
            return Ok(None);
        }
        self.state.applied = tx.end_lsn;
        if tx.end_lsn <= self.durable {
            return Ok(None);
        }
        let lsn = tx.commit_lsn;
        for change in changes {
            self.send(match change {
                Change::Insert(row) => TableEvent::Append {
                    row,
                    lsn,
                    xact_id: None,
                },
                Change::Delete(row) => TableEvent::Delete {
                    row,
                    lsn,
                    xact_id: None,
                    delete_if_exists: false,
                },
            })
            .await?;
        }
        self.commit(tx.end_lsn).await?;
        Ok(Some(tx.end_lsn))
    }

    /// Force a durable Iceberg snapshot. An open transaction pins the earlier
    /// restart point. Its records must remain replayable after a crash.
    pub async fn checkpoint(&mut self) -> Result<WalPosition> {
        if self.stopped {
            return Err(Invalid("reopen the physical mirror"));
        }
        self.stopped = true;
        let lsn = self.state.applied;
        if lsn > self.durable {
            persist(&mut self.table.table_event_manager, lsn).await?;
            self.durable = lsn;
        }
        if self.reorder.is_empty() && lsn >= self.durable {
            self.state.position = self.stream.position();
            self.state.save(&self.directory)?;
            self.stream.acknowledge().await?;
        }
        self.stopped = false;
        Ok(self.state.position)
    }
}

fn reconstruct(
    schema: &HeapSchema,
    state: &mut State,
    tx: &CommittedTransaction,
) -> Result<Vec<Change>> {
    let mut retired = Vec::new();
    for record in tx.records.iter().filter(|r| schema.is_toast(r)) {
        let change = schema
            .raw_change(record)?
            .ok_or(Invalid("missing queued TOAST change"))?;
        state.toast.collect(change, &mut retired)?;
    }
    let rows = &mut state.rows;
    let mut changes = Vec::new();
    let mut speculative = HashMap::new();
    let decode = |tuple: &[u8]| -> Result<MoonlinkRow> {
        Ok(PostgresTableRow(schema.tuple_with_toast(tuple, Some(&state.toast))?).into())
    };
    let insert = |rows: &mut HashMap<Tid, Vec<u8>>,
                  changes: &mut Vec<Change>,
                  tid: Tid,
                  tuple: Vec<u8>|
     -> Result<()> {
        if tid.1 == 0 || rows.contains_key(&tid) {
            return Err(Invalid("unexpected live heap TID"));
        }
        changes.push(Change::Insert(decode(&tuple)?));
        rows.insert(tid, tuple);
        Ok(())
    };
    for record in tx.records.iter().filter(|r| !schema.is_toast(r)) {
        match schema
            .raw_change(record)?
            .ok_or(Invalid("missing queued heap change"))?
        {
            RawChange::Insert(tid, tuple, false) => {
                insert(rows, &mut changes, tid, tuple.to_vec())?
            }
            RawChange::Insert(tid, tuple, true) => {
                if speculative.insert(tid, tuple).is_some() {
                    return Err(Invalid("duplicate speculative insert"));
                }
            }
            RawChange::MultiInsert(tuples) => {
                for (tid, tuple) in tuples {
                    insert(rows, &mut changes, tid, tuple.to_vec())?;
                }
            }
            RawChange::Confirm(tid) => {
                let tuple = speculative
                    .remove(&tid)
                    .ok_or(Invalid("missing speculative insert"))?;
                insert(rows, &mut changes, tid, tuple.to_vec())?;
            }
            RawChange::Cancel(tid) => {
                speculative
                    .remove(&tid)
                    .ok_or(Invalid("missing speculative insert"))?;
            }
            RawChange::Update { from, to, new, .. } => {
                let old = rows
                    .remove(&from)
                    .ok_or(Invalid("missing update predecessor"))?;
                changes.push(Change::Delete(decode(&old)?));
                insert(rows, &mut changes, to, new.restore(&old)?)?;
            }
            RawChange::Delete(tid, _) => {
                let old = rows
                    .remove(&tid)
                    .ok_or(Invalid("missing delete predecessor"))?;
                changes.push(Change::Delete(decode(&old)?));
            }
        }
    }
    if !speculative.is_empty() {
        return Err(Invalid("unresolved speculative insert"));
    }
    state.toast.purge(retired);
    Ok(changes)
}

async fn persist(manager: &mut TableEventManager, lsn: u64) -> Result<()> {
    // The normal force-snapshot answer can include replication progress
    // observed while the table was idle. It can even be cached from a request
    // preceding our writes. Physical mirrors never send ReplicationProgress,
    // so only a completed Iceberg snapshot advances this flush receiver.
    let mut flush = manager.subscribe_flush_lsn();
    let mut result = manager.initiate_snapshot(lsn).await;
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
    manager.check_healthy()?;
    Ok(())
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
        let mut waiting = std::pin::pin!(persist(&mut manager, 42));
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
