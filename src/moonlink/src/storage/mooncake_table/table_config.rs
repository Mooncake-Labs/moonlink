use crate::storage::mooncake_table_config::MooncakeTableConfig;
use crate::storage::table::iceberg::iceberg_table_config::IcebergTableConfig;

/// Configuration including everything related to a column storage table.

#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableConfig {
    /// A service-owned physical slot. Older logical mirrors have no slot here.
    pub physical_slot: Option<PhysicalSlot>,
    /// Mooncake table config.
    pub mooncake_table_config: MooncakeTableConfig,
    /// Iceberg table config.
    pub iceberg_table_config: IcebergTableConfig,
}

/// The original format used a single string as both the PostgreSQL slot
/// and the local directory. New mirrors share a slot, never a directory.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum PhysicalSlot {
    Legacy(String),
    Shared {
        cluster: String,
        slot: String,
        member: String,
    },
}

impl PhysicalSlot {
    pub fn name(&self) -> &str {
        match self {
            Self::Legacy(slot) | Self::Shared { slot, .. } => slot,
        }
    }

    pub fn member(&self) -> &str {
        match self {
            Self::Legacy(member) | Self::Shared { member, .. } => member,
        }
    }

    pub fn cluster(&self) -> Option<&str> {
        match self {
            Self::Legacy(_) => None,
            Self::Shared { cluster, .. } => Some(cluster),
        }
    }
}
