use crate::observability::iceberg_persistence::IcebergPersistenceStats;
use crate::observability::iceberg_table_recovery::IcebergTableRecoveryStats;
use crate::observability::latency_exporter::BaseLatencyExporter;
use crate::storage::cache::object_storage::base_cache::CacheTrait;
use crate::storage::filesystem::accessor::base_filesystem_accessor::BaseFileSystemAccess;
use crate::storage::index::FileIndex as MooncakeFileIndex;
use crate::storage::mooncake_table::delete_vector::BatchDeletionVector;
use crate::storage::mooncake_table::PersistenceSnapshotPayload;
use crate::storage::mooncake_table::Snapshot as MooncakeSnapshot;
use crate::storage::mooncake_table::TableMetadata as MooncakeTableMetadata;
use crate::storage::storage_utils::FileId;
use crate::storage::table::common::table_manager::{
    PersistenceFileParams, PersistenceResult, TableManager,
};
use crate::storage::table::iceberg::catalog_utils;
use crate::storage::table::iceberg::gc::GcTrigger;
use crate::storage::table::iceberg::moonlink_catalog::MoonlinkCatalog;
use crate::storage::table::iceberg::utils;
use crate::IcebergTableConfig;
use crate::{Error, Result};

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use iceberg::spec::DataFile;
use iceberg::table::Table as IcebergTable;
use iceberg::writer::file_writer::location_generator::DefaultLocationGenerator;
use iceberg::writer::file_writer::location_generator::LocationGenerator;
use iceberg::{NamespaceIdent, Result as IcebergResult, TableIdent};
use uuid::Uuid;

/// TODO(hjiang): store snapshot property in snapshot summary, instead of table property.
///
/// Key for iceberg snapshot property, to record flush lsn.
pub(crate) const MOONCAKE_TABLE_FLUSH_LSN: &str = "moonlink.table-flush-lsn";

#[derive(Clone, Debug)]
pub(crate) struct DataFileEntry {
    /// Iceberg data file, used to decide what to persist at new commit requests.
    pub(crate) data_file: DataFile,
    /// In-memory deletion vector.
    pub(crate) deletion_vector: BatchDeletionVector,
}

#[derive(Debug)]
pub struct IcebergTableManager {
    /// Iceberg snapshot should be loaded only once at recovery, this boolean records whether recovery has attempted.
    pub(super) snapshot_loaded: bool,

    /// Iceberg table configuration.
    pub(crate) config: IcebergTableConfig,

    /// Mooncake table metadata.
    pub(crate) mooncake_table_metadata: Arc<MooncakeTableMetadata>,

    /// Iceberg catalog, which interacts with the iceberg table.
    pub(crate) catalog: Box<dyn MoonlinkCatalog>,

    /// The iceberg table it's managing.
    pub(crate) iceberg_table: Option<IcebergTable>,

    /// Object storage cache.
    pub(crate) object_storage_cache: Arc<dyn CacheTrait>,

    /// Filesystem accessor.
    pub(crate) filesystem_accessor: Arc<dyn BaseFileSystemAccess>,

    /// Maps from already persisted data file filepath to its deletion vector, and iceberg `DataFile`.
    pub(crate) persisted_data_files: HashMap<FileId, DataFileEntry>,

    /// Maps from mooncake file index to remote puffin filepath.
    pub(crate) persisted_file_indices: HashMap<MooncakeFileIndex, String>,

    /// Remote index block files of each persisted index puffin (keyed by puffin path); the
    /// in-memory file indices refer to cache copies instead.
    pub(crate) persisted_index_block_files: HashMap<String, Vec<String>>,

    /// Maps from remote data file path to its file id.
    pub(crate) remote_data_file_to_file_id: HashMap<String, FileId>,

    /// Iceberg persistence stats.
    pub(crate) persistence_stats: Arc<IcebergPersistenceStats>,

    /// Set for tables owned by a mooncake table; enables garbage collection.
    pub(crate) gc_context: Option<Arc<crate::storage::table::iceberg::gc::IcebergGcContext>>,
    /// Data-directory files no longer referenced, with when / after which commit (see
    /// `IcebergGcContext::committed`) they were first seen unreferenced.
    pub(crate) gc_unreferenced_since: HashMap<String, (std::time::Instant, u64)>,
    /// Files the current version referenced at the last garbage collection, i.e. what its
    /// successor's predecessor references.
    pub(crate) gc_previous_referenced: Option<std::collections::HashSet<String>>,
    /// Paths a dry run of garbage collection already reported (nothing is deleted then).
    pub(crate) gc_dry_run_reported: std::collections::HashSet<String>,
}

impl IcebergTableManager {
    pub async fn new(
        mooncake_table_metadata: Arc<MooncakeTableMetadata>,
        object_storage_cache: Arc<dyn CacheTrait>,
        filesystem_accessor: Arc<dyn BaseFileSystemAccess>,
        config: IcebergTableConfig,
    ) -> IcebergResult<IcebergTableManager> {
        let iceberg_schema =
            iceberg::arrow::arrow_schema_to_schema(mooncake_table_metadata.schema.as_ref())?;
        let catalog = catalog_utils::create_catalog(config.clone(), iceberg_schema).await?;
        let mooncake_table_id = mooncake_table_metadata.mooncake_table_id.clone();
        Ok(Self {
            snapshot_loaded: false,
            config,
            mooncake_table_metadata,
            catalog,
            iceberg_table: None,
            object_storage_cache,
            filesystem_accessor,
            persisted_data_files: HashMap::new(),
            persisted_file_indices: HashMap::new(),
            persisted_index_block_files: HashMap::new(),
            remote_data_file_to_file_id: HashMap::new(),
            persistence_stats: Arc::new(IcebergPersistenceStats::new(mooncake_table_id)),
            gc_context: None,
            gc_unreferenced_since: HashMap::new(),
            gc_previous_referenced: None,
            gc_dry_run_reported: std::collections::HashSet::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn new_with_filesystem_accessor(
        mooncake_table_metadata: Arc<MooncakeTableMetadata>,
        object_storage_cache: Arc<dyn CacheTrait>,
        filesystem_accessor: Arc<dyn BaseFileSystemAccess>,
        config: IcebergTableConfig,
    ) -> IcebergResult<IcebergTableManager> {
        let iceberg_schema =
            iceberg::arrow::arrow_schema_to_schema(mooncake_table_metadata.schema.as_ref())?;
        let catalog = catalog_utils::create_catalog_with_filesystem_accessor(
            filesystem_accessor.clone(),
            iceberg_schema,
        )?;
        let mooncake_table_id = mooncake_table_metadata.mooncake_table_id.clone();
        Ok(Self {
            snapshot_loaded: false,
            config,
            mooncake_table_metadata,
            catalog,
            iceberg_table: None,
            object_storage_cache,
            filesystem_accessor,
            persisted_data_files: HashMap::new(),
            persisted_file_indices: HashMap::new(),
            persisted_index_block_files: HashMap::new(),
            remote_data_file_to_file_id: HashMap::new(),
            persistence_stats: Arc::new(IcebergPersistenceStats::new(mooncake_table_id)),
            gc_context: None,
            gc_unreferenced_since: HashMap::new(),
            gc_previous_referenced: None,
            gc_dry_run_reported: std::collections::HashSet::new(),
        })
    }

    /// Get table identity.
    pub(super) fn get_table_ident(&self) -> TableIdent {
        TableIdent {
            namespace: NamespaceIdent::from_strs(&self.config.namespace).unwrap(),
            name: self.config.table_name.clone(),
        }
    }

    /// Get a unique puffin filepath under table warehouse uri.
    pub(super) fn get_unique_deletion_vector_filepath(&self) -> String {
        let location_generator =
            DefaultLocationGenerator::new(self.iceberg_table.as_ref().unwrap().metadata().clone())
                .unwrap();
        location_generator.generate_location(
            /*partition_key=*/ None,
            &format!("{}-deletion-vector-v1-puffin.bin", Uuid::now_v7()),
        )
    }

    /// Get or create an iceberg table based on the iceberg manager config.
    ///
    /// This function is executed in a lazy style, so no iceberg table will get created if
    /// (1) It doesn't exist before any mooncake table events
    /// (2) Iceberg snapshot is not requested to create
    pub(crate) async fn initialize_iceberg_table_for_once(&mut self) -> IcebergResult<()> {
        if self.iceberg_table.is_none() {
            let table = utils::get_or_create_iceberg_table(
                &*self.catalog,
                &self.config.metadata_accessor_config.get_warehouse_uri(),
                &self.config.namespace,
                &self.config.table_name,
                self.mooncake_table_metadata.schema.as_ref(),
            )
            .await?;
            self.iceberg_table = Some(table);
        }
        Ok(())
    }

    /// Initialize table if it exists.
    pub(crate) async fn initialize_iceberg_table_if_exists(&mut self) -> IcebergResult<()> {
        assert!(self.iceberg_table.is_none());
        self.iceberg_table = utils::get_table_if_exists(
            &*self.catalog,
            &self.config.namespace,
            &self.config.table_name,
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl TableManager for IcebergTableManager {
    fn get_warehouse_location(&self) -> String {
        self.config.metadata_accessor_config.get_warehouse_uri()
    }

    async fn sync_snapshot(
        &mut self,
        snapshot_payload: PersistenceSnapshotPayload,
        file_params: PersistenceFileParams,
    ) -> Result<PersistenceResult> {
        #[cfg(feature = "test-utils")]
        crate::test_hooks::wait_at_persistence_gate(&self.config.table_name).await;
        let backup = self.backup_sync_state();
        match self
            .sync_snapshot_and_evolve_schema(snapshot_payload, file_params)
            .await
        {
            Ok(result) => {
                if let Some(gc_context) = &self.gc_context {
                    gc_context
                        .committed
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                // Best effort: a failed cleanup only leaves files behind for the next run.
                if let Err(e) = Box::pin(self.collect_garbage(GcTrigger::Commit)).await {
                    tracing::warn!(error = ?e, "iceberg garbage collection failed");
                }
                Ok(result)
            }
            Err(err) => {
                let err = self.recover_after_failed_sync(backup, err).await;
                // Free what the failed commit wrote (e.g. on a full disk), unless it may have
                // committed after all.
                if !matches!(err, Error::IcebergCommitOutcomeUnknown(_)) {
                    if let Err(e) = Box::pin(self.collect_garbage(GcTrigger::FailedCommit)).await {
                        tracing::warn!(error = ?e, "iceberg garbage collection after a failed commit failed");
                    }
                }
                Err(err)
            }
        }
    }

    async fn load_snapshot_from_table(&mut self) -> Result<(u32, MooncakeSnapshot)> {
        // Start recording iceberg recovery latency
        let recovery_stats =
            IcebergTableRecoveryStats::new(self.mooncake_table_metadata.mooncake_table_id.clone());
        let _guard = recovery_stats.start();
        let snapshot = Box::pin(self.load_snapshot_from_table_impl()).await?;
        // No reader exists yet: remove everything left over by earlier runs.
        if let Err(e) = Box::pin(self.collect_garbage(GcTrigger::Load)).await {
            tracing::warn!(error = ?e, "iceberg garbage collection at load failed");
        }
        Ok(snapshot)
    }

    async fn drop_table(&mut self) -> Result<()> {
        let table_ident = TableIdent::new(
            NamespaceIdent::from_strs(&self.config.namespace).unwrap(),
            self.config.table_name.clone(),
        );
        self.catalog.drop_table(&table_ident).await?;

        // Unset all data members.
        self.snapshot_loaded = false;
        self.persisted_data_files.clear();
        self.persisted_file_indices.clear();
        self.persisted_index_block_files.clear();
        self.remote_data_file_to_file_id.clear();

        Ok(())
    }
}

/// In-memory state mutated by a sync, restored if the sync fails.
struct SyncStateBackup {
    persisted_data_files: HashMap<FileId, DataFileEntry>,
    persisted_file_indices: HashMap<MooncakeFileIndex, String>,
    persisted_index_block_files: HashMap<String, Vec<String>>,
    remote_data_file_to_file_id: HashMap<String, FileId>,
    current_snapshot_id: Option<i64>,
}

impl IcebergTableManager {
    fn backup_sync_state(&self) -> SyncStateBackup {
        SyncStateBackup {
            persisted_data_files: self.persisted_data_files.clone(),
            persisted_file_indices: self.persisted_file_indices.clone(),
            persisted_index_block_files: self.persisted_index_block_files.clone(),
            remote_data_file_to_file_id: self.remote_data_file_to_file_id.clone(),
            current_snapshot_id: self
                .iceberg_table
                .as_ref()
                .and_then(|t| t.metadata().current_snapshot_id()),
        }
    }

    /// Restore in-memory state after a failed sync and check the committed table is unchanged,
    /// so the next sync can simply retry. If the failed attempt did change (or we cannot read)
    /// the committed table, return an [`Error::IcebergCommitOutcomeUnknown`].
    async fn recover_after_failed_sync(&mut self, backup: SyncStateBackup, err: Error) -> Error {
        self.persisted_data_files = backup.persisted_data_files;
        self.persisted_file_indices = backup.persisted_file_indices;
        self.persisted_index_block_files = backup.persisted_index_block_files;
        self.remote_data_file_to_file_id = backup.remote_data_file_to_file_id;
        self.catalog.clear_puffin_metadata();
        match utils::get_table_if_exists(
            &*self.catalog,
            &self.config.namespace,
            &self.config.table_name,
        )
        .await
        {
            Ok(table) => {
                let committed_snapshot_id = table
                    .as_ref()
                    .and_then(|t| t.metadata().current_snapshot_id());
                if committed_snapshot_id == backup.current_snapshot_id {
                    self.iceberg_table = table;
                    err
                } else {
                    Error::iceberg_commit_outcome_unknown(format!(
                        "iceberg commit failed after the table changed (snapshot {:?} -> {:?}): {err}",
                        backup.current_snapshot_id, committed_snapshot_id
                    ))
                }
            }
            Err(load_err) => Error::iceberg_commit_outcome_unknown(format!(
                "iceberg commit failed ({err}) and the table could not be re-read ({load_err})"
            )),
        }
    }

    async fn sync_snapshot_and_evolve_schema(
        &mut self,
        mut snapshot_payload: PersistenceSnapshotPayload,
        file_params: PersistenceFileParams,
    ) -> Result<PersistenceResult> {
        let new_table_schema = std::mem::take(&mut snapshot_payload.new_table_schema);
        let persistence_result = self
            .sync_snapshot_impl(snapshot_payload, file_params)
            .await?;

        // Perform schema evolution if necessary.
        if let Some(new_table_schema) = new_table_schema {
            self.alter_table_schema_impl(new_table_schema).await?;
        }
        Ok(persistence_result)
    }
}
