use crate::storage::timer::base_timer::Ticker;
use crate::storage::timer::tokio_timer::TokioTicker;

use std::time::Duration;

/// Event timers.
pub struct TableHandlerTimer {
    /// Timer for periodical mooncake snapshot.
    pub mooncake_snapshot_timer: Box<dyn Ticker>,
    /// Timer for periodical force snapshot.
    pub force_snapshot_timer: Box<dyn Ticker>,
}

/// Util function to create table handler timers, with default config.
pub fn create_table_handler_timers() -> TableHandlerTimer {
    TableHandlerTimer::with_snapshot_interval(Duration::from_millis(500))
}

impl TableHandlerTimer {
    /// Schedule publication of committed changes for live union reads.
    /// The forced Iceberg persistence interval is independent.
    pub fn with_snapshot_interval(interval: Duration) -> Self {
        Self {
            mooncake_snapshot_timer: Box::new(TokioTicker::new(interval)),
            force_snapshot_timer: Box::new(TokioTicker::new(Duration::from_secs(300))),
        }
    }
}
