pub mod error;
pub mod event_sync;
pub mod lsn_state;
pub mod mooncake_table_id;
mod observability;
pub mod row;
mod storage;
pub(crate) mod table_handler;
pub mod table_handler_timer;
pub(crate) mod table_notify;
#[cfg(any(test, feature = "test-utils"))]
pub mod test_hooks;
mod union_read;

pub use error::*;
pub use event_sync::{EventSyncSender, TableStatus};
pub use lsn_state::{CommitState, ReplicationState};
pub use mooncake_table_id::MooncakeTableId;
pub use storage::mooncake_table::batch_id_counter::BatchIdCounter;
pub use storage::mooncake_table::data_batches::{ColumnBatchBuilder, ColumnStoreBuffer};
pub use storage::parquet_utils::get_default_parquet_properties;
pub use storage::storage_utils::create_data_file;
pub(crate) use storage::NonEvictableHandle;
pub use storage::{
    AccessorConfig, BaseFileSystemAccess, BaseIcebergSnapshotFetcher, CacheTrait,
    DataCompactionConfig, DiskSliceWriterConfig, EventSyncReceiver, FileIndexMergeConfig,
    FileSystemAccessor, FsChaosConfig, FsRetryConfig, FsThrottleConfig, FsTimeoutConfig,
    IcebergCatalogConfig, IcebergFileCatalogConfig, IcebergPersistenceConfig,
    IcebergSnapshotFetcher, IcebergTableConfig, IcebergTableManager, MooncakeTable,
    MooncakeTableConfig, MoonlinkTableConfig, ObjectStorageCache, ObjectStorageCacheConfig,
    PhysicalSlot, SnapshotReadOutput, StorageConfig, TableEventManager, TableManager,
    TableSnapshotStatus, TableStatusReader,
};
pub use table_handler::TableHandler;
pub use table_handler_timer::TableHandlerTimer;
pub use table_notify::TableEvent;
pub use union_read::{ReadState, ReadStateFilepathRemap, ReadStateManager};

#[cfg(any(test, feature = "test-utils"))]
pub use union_read::{decode_read_state_for_testing, decode_serialized_read_state_for_testing};

#[cfg(feature = "bench")]
pub use storage::GlobalIndex;
#[cfg(feature = "bench")]
pub use storage::GlobalIndexBuilder;

#[cfg(feature = "profile-test")]
pub use table_handler::profile_test::{
    test_append_only_table_profile_on_local_fs, test_no_iceberg_persistence_on_local_fs,
    test_normal_profile_on_local_fs,
};
