pub mod allocator;
pub mod config;
pub mod db;
pub mod error;
pub mod indexer;
pub mod notify;
pub mod parity;
pub mod pool;
pub mod rebalance;
pub mod scanner;
pub mod scheduler;
pub mod smart;

pub use allocator::{
    compute_pool_parity_reserves, disk_parity_reserve_bytes, effective_data_shards,
    DiskReserveInput,
};
pub use parity::{RecoverProgress, RecoveryDestination, ScrubProgress, SyncProgress};
pub use config::{
    AutoSyncConfig, DbBackupConfig, DiskMarker, NotificationConfig, PoolConfig, PARITY_DIR_NAME,
    PARITY_EXT,
};
pub use db::{
    AlertRecord, ChunkKind, ChunkRecord, DiskHealthAckRecord, DiskHealthRecord, DiskRecord,
    DiskState, EventLogRecord, FileState, MetadataDb, StripeState, VolumeRecord,
};
pub use error::{Result, NifsError};
pub use pool::{
    DedupeKeepPolicy, DedupeProgress, DedupeReport, FullSyncReport, PoolStatus, NifsPool,
};
pub use rebalance::{DrainReport, RebalanceProgress, RebalanceReport};
pub use scanner::{
    evaluate_smart_with_history, inspect_disk, run_scanner_cycle, surface_scan_disk_resumable,
    surface_scan_disk_with_idle_pause, surface_scan_disk_with_progress, DiskInspectionReport,
    ScanAction, ScanPauseAction, ScannerPolicy, SurfaceScanOutcome, SurfaceScanResult,
};
pub use scheduler::{AutoSyncEvaluator, IdleScheduler, LocalClock, ScheduledAction, SchedulerConfig};
pub use smart::{
    is_disk_in_standby, poll_smartctl, poll_smartctl_if_awake, put_disk_to_standby, SmartAttribute,
    SmartHealth, SmartReport,
};
