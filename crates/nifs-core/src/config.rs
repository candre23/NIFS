use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use uuid::Uuid;

use crate::error::{Result, NifsError};

pub const DISK_MARKER_FILENAME: &str = ".nifs-disk.json";
pub const PARITY_DIR_NAME: &str = ".nifs-parity";
pub const META_DIR_NAME: &str = ".nifs-meta";
pub const DEFAULT_DATA_ROOT_NAME: &str = "NIFSData";
pub const PARITY_EXT: &str = "poolpar";

/// Default pool parameters (configurable per pool; tests can use smaller sizes).
/// Configuration for outbound alert notifications (all channels optional; leave blank to disable).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NotificationConfig {
    /// Minimum severity that triggers outbound notifications: "CRITICAL" (default) or "WARNING".
    #[serde(default = "default_notify_min_severity")]
    pub min_severity: String,
    /// Optional HTTP(S) webhook URL (supports ntfy, Discord, Slack, Gotify, Home Assistant, generic JSON).
    #[serde(default)]
    pub webhook_url: String,
    /// Optional SMTP server host (e.g. "smtp.gmail.com").
    #[serde(default)]
    pub smtp_host: String,
    /// SMTP port (default: 587 for STARTTLS).
    #[serde(default = "default_smtp_port")]
    pub smtp_port: u16,
    /// SMTP login username.
    #[serde(default)]
    pub smtp_user: String,
    /// SMTP password / App Password.
    #[serde(default)]
    pub smtp_pass: String,
    /// Sender email address (defaults to `smtp_user` if blank).
    #[serde(default)]
    pub smtp_from: String,
    /// Recipient email address (or email-to-SMS gateway address).
    #[serde(default)]
    pub smtp_to: String,
    /// Optional custom command/script executed with `NIFS_ALERT_SEVERITY`, `NIFS_ALERT_MESSAGE`, `NIFS_POOL_NAME`.
    #[serde(default)]
    pub custom_command: String,
}

fn default_notify_min_severity() -> String {
    "CRITICAL".to_string()
}

fn default_smtp_port() -> u16 {
    587
}

/// Configuration for redundant NIFS metadata database backup copies updated after every parity sync.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DbBackupConfig {
    /// Number of redundant DB copies to maintain. `None` defaults to `parity_shards + 1`.
    /// `Some(0)` disables automatic DB backups.
    #[serde(default)]
    pub copy_count: Option<usize>,
    /// Destination directory paths (one per copy). Each directory receives `nifs-backup.db`.
    #[serde(default)]
    pub paths: Vec<String>,
    /// When false (default), writes a fast, self-contained recovery DB excluding the multi-GB
    /// `block_hashes` scrub table (100% sufficient to mount the pool and rebuild up to P failed disks).
    /// When true, copies the entire DB including `block_hashes` via SQLite's online backup API.
    #[serde(default)]
    pub include_block_hashes: bool,
    /// Unix timestamp of the last backup run.
    #[serde(default)]
    pub last_backup_at: Option<i64>,
    /// Summary of the last backup run.
    #[serde(default)]
    pub last_backup_status: String,
}

/// Configuration for automatic parity sync triggering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoSyncConfig {
    /// Auto-sync trigger scheme:
    /// - `"INACTIVITY"` (default): sync after `inactivity_minutes` of write-idle time.
    /// - `"DAILY"`: sync once per day at local `daily_hour:daily_minute` (only if writes occurred).
    /// - `"INTERVAL"`: sync after `interval_hours`h `interval_minutes`m since last sync completed (only if writes occurred).
    /// - `"MANUAL"`: disable automatic syncs (manual Sync Now only).
    #[serde(default = "default_auto_sync_scheme")]
    pub scheme: String,
    /// Minutes of write inactivity required before starting a sync ("INACTIVITY" scheme, default: 15).
    #[serde(default = "default_auto_sync_inactivity_minutes")]
    pub inactivity_minutes: u32,
    /// Local wall-clock hour (0..23) for "DAILY" scheme (default: 3 = 03:00).
    #[serde(default = "default_auto_sync_daily_hour")]
    pub daily_hour: u8,
    /// Local wall-clock minute (0..59) for "DAILY" scheme (default: 0).
    #[serde(default)]
    pub daily_minute: u8,
    /// Hours component of the "INTERVAL" scheme (default: 6).
    #[serde(default = "default_auto_sync_interval_hours")]
    pub interval_hours: u32,
    /// Minutes component of the "INTERVAL" scheme (default: 0).
    #[serde(default)]
    pub interval_minutes: u32,
    /// Written-bytes threshold in GiB for "THRESHOLD_OR_DAILY" scheme (default: 20 GiB).
    #[serde(default = "default_auto_sync_threshold_gib")]
    pub threshold_gib: u64,
}

fn default_auto_sync_scheme() -> String {
    "INACTIVITY".to_string()
}

fn default_auto_sync_inactivity_minutes() -> u32 {
    15
}

fn default_auto_sync_daily_hour() -> u8 {
    3
}

fn default_auto_sync_interval_hours() -> u32 {
    6
}

fn default_auto_sync_threshold_gib() -> u64 {
    20
}

impl Default for AutoSyncConfig {
    fn default() -> Self {
        Self {
            scheme: default_auto_sync_scheme(),
            inactivity_minutes: default_auto_sync_inactivity_minutes(),
            daily_hour: default_auto_sync_daily_hour(),
            daily_minute: 0,
            interval_hours: default_auto_sync_interval_hours(),
            interval_minutes: 0,
            threshold_gib: default_auto_sync_threshold_gib(),
        }
    }
}

impl AutoSyncConfig {
    pub fn interval_secs(&self) -> u64 {
        let total = (self.interval_hours as u64) * 3600 + (self.interval_minutes as u64) * 60;
        total.max(60)
    }

    pub fn threshold_bytes(&self) -> u64 {
        self.threshold_gib.max(1).saturating_mul(1024 * 1024 * 1024)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolConfig {
    pub pool_uuid: Uuid,
    pub name: String,
    /// Number of data chunks per stripe (K).
    pub data_shards: usize,
    /// Number of parity chunks per stripe (P).
    pub parity_shards: usize,
    /// Logical size of each data/parity chunk in bytes (default: 32 GiB).
    pub chunk_size: u64,
    /// Alignment & BLAKE3 hash block size in bytes (default: 1 MiB).
    pub block_size: u64,
    /// Default max fill percentage before allocator stops placing new chunks on a disk.
    pub default_max_fill_pct: f64,
    /// Default write placement policy for the pool ("MOST_FREE", "LOWEST_FILL", "ROUND_ROBIN").
    #[serde(default = "default_placement_str")]
    pub default_placement: String,
    /// Maximum number of entries retained in the rolling event log (default: 500).
    #[serde(default = "default_log_max_entries")]
    pub log_max_entries: usize,
    /// Target interval between full disk surface scans in days (default: 30).
    #[serde(default = "default_surface_scan_interval_days")]
    pub surface_scan_interval_days: u32,
    /// Maximum number of disks surface-scanned simultaneously (default: 2).
    #[serde(default = "default_max_concurrent_surface_scans")]
    pub max_concurrent_surface_scans: usize,
    /// Interval between background SMART health checks in hours (default: 4).
    #[serde(default = "default_smart_check_interval_hours")]
    pub smart_check_interval_hours: u32,
    /// Daily rolling BLAKE3 scrub quota as a percentage of pool stripes (default: 3.5%).
    #[serde(default = "default_daily_scrub_pct")]
    pub daily_scrub_pct: f64,
    /// Minutes a disk must be read+write idle before background scan/scrub starts or resumes (default: 5).
    #[serde(default = "default_disk_idle_minutes")]
    pub disk_idle_minutes: u32,
    /// Minutes an HDD must be read+write idle before NIFS puts it into standby via `smartctl`
    /// (`0` = disabled / OS-managed). Recommended: disable Windows disk spin-down (`powercfg /change disk-timeout-ac 0`)
    /// when enabling this on large SAS expanders so NIFS controls staggered spin-up.
    #[serde(default)]
    pub idle_spindown_minutes: u32,
    /// Outbound alert notification settings (Webhook, SMTP Email, Custom Command).
    #[serde(default)]
    pub notifications: NotificationConfig,
    /// Redundant metadata database backup copy settings.
    #[serde(default)]
    pub db_backups: DbBackupConfig,
    /// Automatic parity sync trigger settings (On Inactivity, Daily, Time Increment, or Manual).
    #[serde(default)]
    pub auto_sync: AutoSyncConfig,
    /// Persisted parity sync pause deadline: `None` = not paused, `Some(0)` = paused until
    /// manually resumed, `Some(unix_ts)` = paused until `unix_ts`. Survives restarts/reboots!
    #[serde(default)]
    pub sync_pause_until: Option<i64>,
    /// Relative top-level names/prefixes excluded from indexing.
    pub excludes: Vec<String>,
}

fn default_placement_str() -> String {
    "MOST_FREE".to_string()
}

fn default_log_max_entries() -> usize {
    500
}

fn default_surface_scan_interval_days() -> u32 {
    30
}

fn default_max_concurrent_surface_scans() -> usize {
    2
}

fn default_smart_check_interval_hours() -> u32 {
    4
}

fn default_daily_scrub_pct() -> f64 {
    3.5
}

fn default_disk_idle_minutes() -> u32 {
    5
}

impl PoolConfig {
    pub fn new(name: impl Into<String>, data_shards: usize, parity_shards: usize) -> Result<Self> {
        let cfg = Self {
            pool_uuid: Uuid::new_v4(),
            name: name.into(),
            data_shards,
            parity_shards,
            chunk_size: 32 * 1024 * 1024 * 1024, // 32 GiB
            block_size: 1024 * 1024,             // 1 MiB
            default_max_fill_pct: 92.0,
            default_placement: default_placement_str(),
            log_max_entries: default_log_max_entries(),
            surface_scan_interval_days: default_surface_scan_interval_days(),
            max_concurrent_surface_scans: default_max_concurrent_surface_scans(),
            smart_check_interval_hours: default_smart_check_interval_hours(),
            daily_scrub_pct: default_daily_scrub_pct(),
            disk_idle_minutes: default_disk_idle_minutes(),
            idle_spindown_minutes: 0,
            notifications: NotificationConfig::default(),
            db_backups: DbBackupConfig::default(),
            auto_sync: AutoSyncConfig::default(),
            sync_pause_until: None,
            excludes: vec![
                PARITY_DIR_NAME.to_string(),
                META_DIR_NAME.to_string(),
                DISK_MARKER_FILENAME.to_string(),
                "nifs-backup.db".to_string(),
                "nifs-backup.db.tmp".to_string(),
                "snapraid.content".to_string(),
                "snapraid.parity".to_string(),
                "System Volume Information".to_string(),
                "$RECYCLE.BIN".to_string(),
            ],
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.data_shards == 0 {
            return Err(NifsError::Config("data_shards (K) must be >= 1".into()));
        }
        if self.data_shards + self.parity_shards > 256 {
            return Err(NifsError::Config(
                "data_shards + parity_shards must be <= 256 for GF(2^8) Reed-Solomon".into(),
            ));
        }
        if self.block_size == 0 || self.chunk_size == 0 || self.chunk_size % self.block_size != 0 {
            return Err(NifsError::Config(
                "chunk_size must be a positive multiple of block_size".into(),
            ));
        }
        if !(10.0..=100.0).contains(&self.default_max_fill_pct) {
            return Err(NifsError::Config(
                "default_max_fill_pct must be between 10.0 and 100.0".into(),
            ));
        }
        Ok(())
    }

    pub fn blocks_per_chunk(&self) -> u64 {
        self.chunk_size / self.block_size
    }

    pub fn parity_filename(stripe_id: i64, parity_index: usize) -> String {
        format!("stripe_{:06}_p{}.{}", stripe_id, parity_index + 1, PARITY_EXT)
    }

    /// Effective number of redundant DB backup copies (defaults to `parity_shards + 1`).
    pub fn effective_db_backup_copies(&self) -> usize {
        self.db_backups.copy_count.unwrap_or(self.parity_shards + 1)
    }
}

/// Persisted at `<disk_root>/.nifs-disk.json` so disks keep a stable identity
/// even if mount points or drive letters change.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiskMarker {
    pub disk_uuid: Uuid,
    pub pool_uuid: Uuid,
    /// Relative subdirectory inside the disk root containing pooled files
    /// (e.g. `PoolPart.<guid>` for DrivePool adoption, or `""` for the disk root).
    pub data_root_rel: String,
}

impl DiskMarker {
    pub fn write_to_disk(&self, mount_path: &Path) -> Result<PathBuf> {
        let path = mount_path.join(DISK_MARKER_FILENAME);
        let json = serde_json::to_string_pretty(self)?;
        fs::write(&path, json)?;
        Ok(path)
    }

    pub fn read_from_disk(mount_path: &Path) -> Result<Option<Self>> {
        let path = mount_path.join(DISK_MARKER_FILENAME);
        if !path.exists() {
            return Ok(None);
        }
        let raw = fs::read_to_string(&path)?;
        let marker: Self = serde_json::from_str(&raw)?;
        Ok(Some(marker))
    }
}
