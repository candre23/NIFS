use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

use std::sync::Arc;

use nifs_core::{compute_pool_parity_reserves, DiskReserveInput, PoolConfig, NifsPool};
use nifs_vfs::query_fs_space;

use crate::system::{
    available_drive_letters, query_disk_details, resolve_device_path_for_mount, ActiveMountView,
    DedupeJobManager, DedupeJobProgress, DiskDetailsView, MountManager, RebalanceJobManager,
    RebalanceJobProgress, RecoverJobManager, RecoverJobProgress, ScanJobManager, ScanProgressView,
    ScrubJobManager, ScrubJobProgress, SyncJobManager, SyncJobProgress,
};

#[derive(Debug, Serialize)]
pub struct ApiState {
    pub initialized: bool,
    pub os: String,
    pub db_path: String,
    pub pool: Option<PoolSummary>,
    pub disks: Vec<DiskView>,
    pub volumes: Vec<VolumeView>,
    pub alerts: Vec<AlertView>,
    pub logs: Vec<EventLogView>,
    pub log_max_entries: usize,
    pub active_mounts: Vec<ActiveMountView>,
    pub available_drive_letters: Vec<String>,
    pub active_scan: Option<ScanProgressView>,
    pub active_sync: Option<SyncJobProgress>,
    pub sync_paused: bool,
    pub sync_pause_until: Option<i64>,
    pub active_recover: Option<RecoverJobProgress>,
    pub active_scrub: Option<ScrubJobProgress>,
    pub active_dedupe: Option<DedupeJobProgress>,
    pub active_rebalance: Option<RebalanceJobProgress>,
}

#[derive(Debug, Serialize)]
pub struct NotificationView {
    pub min_severity: String,
    pub webhook_url: String,
    pub smtp_host: String,
    pub smtp_port: u16,
    pub smtp_user: String,
    pub smtp_pass_set: bool,
    pub smtp_from: String,
    pub smtp_to: String,
    pub custom_command: String,
}

#[derive(Debug, Serialize)]
pub struct DbBackupView {
    pub copy_count: Option<usize>,
    pub effective_copies: usize,
    pub default_copies: usize,
    pub paths: Vec<String>,
    pub include_block_hashes: bool,
    pub last_backup_at: Option<i64>,
    pub last_backup_status: String,
}

#[derive(Debug, Serialize)]
pub struct AutoSyncView {
    pub scheme: String,
    pub inactivity_minutes: u32,
    pub daily_hour: u8,
    pub daily_minute: u8,
    pub interval_hours: u32,
    pub interval_minutes: u32,
    pub threshold_gib: u64,
}

#[derive(Debug, Serialize)]
pub struct PoolSummary {
    pub name: String,
    pub uuid: String,
    pub data_shards: usize,
    pub parity_shards: usize,
    pub chunk_size: u64,
    pub block_size: u64,
    pub default_max_fill_pct: f64,
    pub default_placement: String,
    pub surface_scan_interval_days: u32,
    pub max_concurrent_surface_scans: usize,
    pub smart_check_interval_hours: u32,
    pub daily_scrub_pct: f64,
    pub disk_idle_minutes: u32,
    pub idle_spindown_minutes: u32,
    pub notifications: NotificationView,
    pub db_backups: DbBackupView,
    pub auto_sync: AutoSyncView,
    pub excludes: Vec<String>,
    pub total_stripes: usize,
    pub clean_stripes: usize,
    pub dirty_stripes: usize,
    pub total_data_chunks: usize,
    pub total_parity_chunks: usize,
    pub total_bytes: u64,
    pub data_bytes: u64,
    pub parity_bytes: u64,
    pub parity_reserve_bytes: u64,
    pub other_bytes: u64,
    pub free_bytes: u64,
    pub duplicate_paths: usize,
    pub duplicate_extra_bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct DiskHealthAckView {
    pub ack_id: i64,
    pub acked_at: i64,
    pub reason: String,
    pub reallocated_sectors: u64,
    pub pending_sectors: u64,
    pub offline_uncorrectable: u64,
    pub surface_bad_sectors: u64,
}

#[derive(Debug, Serialize)]
pub struct DiskView {
    pub disk_id: i64,
    pub name: String,
    pub mount_path: String,
    pub data_root_rel: String,
    pub state: String,
    pub missing: bool,
    pub max_fill_pct: f64,
    pub total_bytes: u64,
    pub data_bytes: u64,
    pub parity_bytes: u64,
    pub parity_reserve_bytes: u64,
    pub other_bytes: u64,
    pub free_bytes: u64,
    pub data_chunks: usize,
    pub parity_chunks: usize,
    pub unsynced_files: usize,
    pub unsynced_bytes: u64,
    pub device_path: Option<String>,
    pub smart_health: String,
    pub temperature_c: Option<i64>,
    pub power_on_hours: Option<u64>,
    pub reallocated_sectors: u64,
    pub pending_sectors: u64,
    pub offline_uncorrectable: u64,
    pub surface_bad_sectors: u64,
    pub last_surface_scan_at: Option<i64>,
    pub surface_scan_progress_bytes: u64,
    pub scrubbed_stripes_30d: usize,
    pub total_stripes_on_disk: usize,
    pub scrub_pct_30d: f64,
    pub idle_secs: u64,
    pub health_warnings: Vec<String>,
    pub health_acknowledged: bool,
    pub health_ack_history: Vec<DiskHealthAckView>,
}

#[derive(Debug, Serialize)]
pub struct VolumeView {
    pub volume_id: i64,
    pub name: String,
    pub subdir_prefix: String,
    pub quota_bytes: Option<u64>,
    pub read_only: bool,
    pub placement_policy: String,
}

#[derive(Debug, Serialize)]
pub struct AlertView {
    pub alert_id: i64,
    pub disk_id: Option<i64>,
    pub severity: String,
    pub message: String,
    pub created_at: i64,
    pub acknowledged: bool,
}

#[derive(Debug, Serialize)]
pub struct EventLogView {
    pub log_id: i64,
    pub created_at: i64,
    pub level: String,
    pub category: String,
    pub message: String,
}

#[derive(Debug, Deserialize)]
pub struct LogConfigReq {
    pub max_entries: usize,
}

#[derive(Debug, Deserialize)]
pub struct MaintenanceConfigReq {
    pub surface_scan_interval_days: u32,
    pub max_concurrent_surface_scans: usize,
    pub smart_check_interval_hours: u32,
    pub daily_scrub_pct: f64,
    pub disk_idle_minutes: u32,
    #[serde(default)]
    pub idle_spindown_minutes: u32,
}

#[derive(Debug, Deserialize)]
pub struct DbBackupConfigReq {
    pub copy_count: usize,
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub include_block_hashes: bool,
}

#[derive(Debug, Deserialize)]
pub struct DbBackupRestoreReq {
    pub backup_path: String,
}

#[derive(Debug, Deserialize)]
pub struct AutoSyncConfigReq {
    pub scheme: String,
    #[serde(default = "default_inact_min_req")]
    pub inactivity_minutes: u32,
    #[serde(default)]
    pub daily_hour: u8,
    #[serde(default)]
    pub daily_minute: u8,
    #[serde(default)]
    pub interval_hours: u32,
    #[serde(default)]
    pub interval_minutes: u32,
    #[serde(default = "default_thresh_gib_req")]
    pub threshold_gib: u64,
}

fn default_thresh_gib_req() -> u64 {
    20
}

#[derive(Debug, Deserialize)]
pub struct FsMkdirReq {
    pub path: String,
}

#[derive(Debug, Deserialize)]
pub struct LocateFilesReq {
    pub queries: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct LocatedFileMatch {
    pub query: String,
    pub disk_name: String,
    pub device_path: Option<String>,
    pub physical_path: String,
    pub rel_path: String,
    pub size_bytes: u64,
    pub state: String,
    pub exists_on_disk: bool,
    pub stripe_ids: Vec<i64>,
}

#[derive(Debug, Serialize)]
pub struct DiskMatchCount {
    pub disk_name: String,
    pub count: usize,
}

#[derive(Debug, Serialize)]
pub struct LocateFilesResponse {
    pub ok: bool,
    pub matches: Vec<LocatedFileMatch>,
    pub not_found: Vec<String>,
    pub disk_summary: Vec<DiskMatchCount>,
}

/// Normalizes a user-pasted pool path (e.g. `Z:\Videos\Movies\Foo.mkv`,
/// `\\192.168.1.250\Vault\Videos\Movies\Foo.mkv`, `/mnt/nifs/Vault/Videos/Foo.mkv`, or
/// `Foo.mkv`) into candidate relative path strings to check on disk and in SQLite.
fn normalize_locate_candidates(raw: &str) -> Vec<String> {
    let s = raw.trim().trim_matches('"').trim_matches('\'').trim();
    if s.is_empty() {
        return Vec::new();
    }
    let norm = s.replace('\\', "/");
    let mut cands: Vec<String> = Vec::new();
    let mut push_uniq = |v: String| {
        let trimmed = v.trim_start_matches('/').to_string();
        if !trimmed.is_empty() && !cands.iter().any(|x| x.eq_ignore_ascii_case(&trimmed)) {
            cands.push(trimmed);
        }
    };

    // Strip UNC `//host/share/rest` -> try both `share/rest` and `rest`
    if let Some(after_unc) = norm.strip_prefix("//") {
        if let Some((_, after_host)) = after_unc.split_once('/') {
            push_uniq(after_host.to_string());
            if let Some((_, after_share)) = after_host.split_once('/') {
                push_uniq(after_share.to_string());
            }
        }
    } else if norm.len() >= 2 && norm.as_bytes()[1] == b':' && norm.as_bytes()[0].is_ascii_alphabetic() {
        // Strip Windows drive letter `Z:/...`
        let rest = norm[2..].trim_start_matches('/');
        push_uniq(rest.to_string());
    } else {
        push_uniq(norm.clone());
    }

    // If user pasted a path from a mapped share like `Z:\Videos\...` where the pool root
    // has a top-level folder (e.g. `Vault/Videos/...`), we'll also match by suffix in SQLite
    // and check directly under each disk's data_root!
    cands
}

pub fn locate_pool_files(db_path: &Path, queries: &[String]) -> Result<LocateFilesResponse, String> {
    let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
    let disks = pool.db().list_disks().map_err(|e| e.to_string())?;
    let health_by_disk = pool.db().list_all_disk_health().unwrap_or_default();
    let disk_map: std::collections::HashMap<i64, &nifs_core::DiskRecord> =
        disks.iter().map(|d| (d.disk_id, d)).collect();

    let mut matches: Vec<LocatedFileMatch> = Vec::new();
    let mut not_found: Vec<String> = Vec::new();
    let mut seen_keys: std::collections::HashSet<(String, i64, String)> =
        std::collections::HashSet::new();

    for raw_q in queries {
        let q_trim = raw_q.trim();
        if q_trim.is_empty() {
            continue;
        }
        let cands = normalize_locate_candidates(q_trim);
        if cands.is_empty() {
            continue;
        }

        let mut found_for_q = false;

        // 1. Check live on every pool disk for exact candidate paths (catches brand-new unsynced files too)
        for cand in &cands {
            for d in &disks {
                let data_root = if d.data_root_rel.is_empty() {
                    d.mount_path.clone()
                } else {
                    d.mount_path.join(&d.data_root_rel)
                };
                let full_p = data_root.join(cand);
                if let Ok(meta) = std::fs::metadata(&full_p) {
                    if meta.is_file() {
                        let key = (q_trim.to_string(), d.disk_id, cand.to_ascii_lowercase());
                        if seen_keys.insert(key) {
                            // Look up DB record & stripe IDs if indexed
                            let (state, stripe_ids) =
                                pool.db().lookup_file_state_and_stripes(d.disk_id, cand);
                            matches.push(LocatedFileMatch {
                                query: q_trim.to_string(),
                                disk_name: d.name.clone(),
                                device_path: health_by_disk
                                    .get(&d.disk_id)
                                    .and_then(|h| h.device_path.clone()),
                                physical_path: full_p.display().to_string(),
                                rel_path: cand.clone(),
                                size_bytes: meta.len(),
                                state,
                                exists_on_disk: true,
                                stripe_ids,
                            });
                            found_for_q = true;
                        }
                    }
                }
            }
        }

        // 2. Query SQLite `files` table (exact match, suffix match for share-mapped paths like
        //    `Z:\Videos\...` -> `Vault/Videos/...`, or filename substring search)
        if !found_for_q {
            for cand in &cands {
                let rows = pool
                    .db()
                    .find_files_matching(cand, 50)
                    .map_err(|e| e.to_string())?;
                for (file_id, disk_id, rel_path, size_bytes, state) in rows {
                    let Some(d) = disk_map.get(&disk_id) else {
                        continue;
                    };
                    let key = (q_trim.to_string(), disk_id, rel_path.to_ascii_lowercase());
                    if !seen_keys.insert(key) {
                        continue;
                    }
                    let data_root = if d.data_root_rel.is_empty() {
                        d.mount_path.clone()
                    } else {
                        d.mount_path.join(&d.data_root_rel)
                    };
                    let full_p = data_root.join(&rel_path);
                    let exists = full_p.is_file();
                    let stripe_ids = pool
                        .db()
                        .list_extents_with_stripe_for_file(file_id)
                        .unwrap_or_default()
                        .into_iter()
                        .map(|(_, sid)| sid)
                        .collect::<std::collections::BTreeSet<_>>()
                        .into_iter()
                        .collect();
                    matches.push(LocatedFileMatch {
                        query: q_trim.to_string(),
                        disk_name: d.name.clone(),
                        device_path: health_by_disk
                            .get(&disk_id)
                            .and_then(|h| h.device_path.clone()),
                        physical_path: full_p.display().to_string(),
                        rel_path,
                        size_bytes,
                        state,
                        exists_on_disk: exists,
                        stripe_ids,
                    });
                    found_for_q = true;
                }
                if found_for_q {
                    break;
                }
            }
        }

        if !found_for_q {
            not_found.push(q_trim.to_string());
        }
    }

    let mut counts: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for m in &matches {
        *counts.entry(m.disk_name.clone()).or_insert(0) += 1;
    }
    let mut disk_summary: Vec<DiskMatchCount> = counts
        .into_iter()
        .map(|(disk_name, count)| DiskMatchCount { disk_name, count })
        .collect();
    disk_summary.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.disk_name.cmp(&b.disk_name)));

    Ok(LocateFilesResponse {
        ok: true,
        matches,
        not_found,
        disk_summary,
    })
}

#[derive(Debug, Serialize)]
pub struct FsBrowseEntry {
    pub name: String,
    pub path: String,
    pub is_dir: bool,
    pub size_bytes: u64,
    pub label: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct FsBrowseResponse {
    pub ok: bool,
    pub current_path: String,
    pub parent_path: Option<String>,
    pub entries: Vec<FsBrowseEntry>,
    pub shortcuts: Vec<FsBrowseEntry>,
}

pub fn browse_server_fs(db_path: &Path, req_path: &str, include_files: bool) -> Result<FsBrowseResponse, String> {
    let mut shortcuts = Vec::new();
    if let Ok(pool) = NifsPool::open(db_path) {
        if let Ok(mut disks) = pool.db().list_disks() {
            disks.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
            for d in disks {
                let p = d.mount_path.display().to_string();
                shortcuts.push(FsBrowseEntry {
                    name: d.name,
                    path: p,
                    is_dir: true,
                    size_bytes: 0,
                    label: Some("Pool Disk".to_string()),
                });
            }
        }
    }

    let trimmed = req_path.trim();
    if trimmed.is_empty() {
        let mut roots = Vec::new();
        #[cfg(windows)]
        {
            for ch in 'A'..='Z' {
                let r = format!("{ch}:\\");
                if Path::new(&r).exists() {
                    roots.push(FsBrowseEntry {
                        name: r.clone(),
                        path: r,
                        is_dir: true,
                        size_bytes: 0,
                        label: Some("Drive".to_string()),
                    });
                }
            }
        }
        #[cfg(not(windows))]
        {
            roots.push(FsBrowseEntry {
                name: "/".to_string(),
                path: "/".to_string(),
                is_dir: true,
                size_bytes: 0,
                label: Some("Root".to_string()),
            });
            for p in ["/mnt", "/media", "/home", "/var/lib/nifs"] {
                if Path::new(p).is_dir() {
                    roots.push(FsBrowseEntry {
                        name: p.to_string(),
                        path: p.to_string(),
                        is_dir: true,
                        size_bytes: 0,
                        label: Some("Shortcut".to_string()),
                    });
                }
            }
        }
        return Ok(FsBrowseResponse {
            ok: true,
            current_path: String::new(),
            parent_path: None,
            entries: roots,
            shortcuts,
        });
    }

    let cur = Path::new(trimmed);
    if !cur.is_dir() {
        return Err(format!("Directory does not exist: {trimmed}"));
    }

    let parent_path = cur
        .parent()
        .map(|p| p.display().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| Some(String::new())); // "" goes back to drive roots list

    let mut dirs = Vec::new();
    let mut files = Vec::new();
    let rd = std::fs::read_dir(cur).map_err(|e| format!("Cannot read '{trimmed}': {e}"))?;
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        let full = entry.path();
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            dirs.push(FsBrowseEntry {
                name,
                path: full.display().to_string(),
                is_dir: true,
                size_bytes: 0,
                label: None,
            });
        } else if include_files {
            files.push(FsBrowseEntry {
                name,
                path: full.display().to_string(),
                is_dir: false,
                size_bytes: meta.len(),
                label: None,
            });
        }
    }
    dirs.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
    files.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
    dirs.extend(files);

    Ok(FsBrowseResponse {
        ok: true,
        current_path: cur.display().to_string(),
        parent_path,
        entries: dirs,
        shortcuts,
    })
}

fn default_inact_min_req() -> u32 {
    15
}

#[derive(Debug, Deserialize)]
pub struct DedupeReq {
    pub policy: String,
    pub prefer_disk: Option<String>,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Serialize)]
pub struct ActionResult {
    pub ok: bool,
    pub message: String,
}

#[derive(Debug, Deserialize)]
pub struct InitReq {
    pub name: String,
    pub data_shards: usize,
    pub parity_shards: usize,
    pub chunk_mib: u64,
    pub block_kib: u64,
    pub max_fill_pct: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct AddDiskReq {
    pub name: String,
    pub mount_path: String,
    pub data_root_rel: Option<String>,
    /// Optional explicit mode: "isolated" (default for fresh disks: uses NIFSData/),
    /// "adopt_all" (uses disk root "" so all existing files join the pool), or "auto"
    /// (adopts PoolPart.* if present, otherwise NIFSData/).
    pub mode: Option<String>,
    pub max_fill_pct: Option<f64>,
    pub device_path: Option<String>,
    /// If true and the disk belongs to a different NIFS pool, remove old pool markers &
    /// `.nifs-parity`/`.nifs-meta` and adopt the disk into this pool (keeping user files intact).
    #[serde(default)]
    pub force_adopt: bool,
}

#[derive(Debug, Deserialize)]
pub struct DrainDiskReq {
    pub disk_name: String,
}

#[derive(Debug, Deserialize)]
pub struct SetDeviceReq {
    pub disk_name: String,
    pub device_path: String,
}

#[derive(Debug, Deserialize)]
pub struct RecoverDiskReq {
    pub disk_name: String,
    #[serde(default)]
    pub into_pool: bool,
    #[serde(default)]
    pub dest_dir: String,
}

#[derive(Debug, Deserialize)]
pub struct ScrubReq {
    pub percent: Option<f64>,
    pub heal: bool,
}

#[derive(Debug, Deserialize)]
pub struct RebalanceReq {
    pub max_moves: usize,
    pub target_spread_pct: f64,
}

#[derive(Debug, Deserialize)]
pub struct ScannerReq {
    pub force: bool,
    pub auto_evacuate: bool,
}

#[derive(Debug, Deserialize)]
pub struct ExpandParityReq {
    pub new_p: usize,
}

#[derive(Debug, Deserialize)]
pub struct CreateVolumeReq {
    pub name: String,
    pub subdir_prefix: String,
    pub quota_gib: Option<u64>,
    pub read_only: bool,
    pub placement_policy: String,
}

#[derive(Debug, Deserialize)]
pub struct SetQuotaReq {
    pub name: String,
    pub quota_gib: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct AckAlertReq {
    pub alert_id: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateNotificationsReq {
    pub min_severity: String,
    pub webhook_url: String,
    pub smtp_host: String,
    pub smtp_port: u16,
    pub smtp_user: String,
    #[serde(default)]
    pub smtp_pass: Option<String>,
    pub smtp_from: String,
    pub smtp_to: String,
    pub custom_command: String,
}

#[derive(Debug, Deserialize)]
pub struct UpdateConfigReq {
    pub default_max_fill_pct: f64,
    pub excludes: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct MountReq {
    pub mount_point: String,
    pub volume_name: Option<String>,
    #[serde(default)]
    pub custom_config_path: Option<String>,
    pub read_only: bool,
    pub auto_sync: bool,
}

#[derive(Debug, Deserialize)]
pub struct UnmountReq {
    pub mount_point: String,
}

#[derive(Debug, Deserialize)]
pub struct UpdateCustomMountConfigReq {
    pub mount_point: String,
    pub config_text: String,
}

#[derive(Debug, Deserialize)]
pub struct SetPlacementReq {
    pub policy: String,
}

struct DupCacheEntry {
    db_path: PathBuf,
    counts: (usize, u64),
    updated_at: std::time::Instant,
    refreshing: bool,
}

/// Returns cached `(duplicate_paths, duplicate_extra_bytes)` immediately without blocking `/api/state`,
/// refreshing asynchronously in the background at most once every 60 seconds.
fn cached_duplicate_counts(db_path: &Path) -> (usize, u64) {
    use std::sync::{Mutex, OnceLock};
    static CACHE: OnceLock<Mutex<Option<DupCacheEntry>>> = OnceLock::new();
    let mtx = CACHE.get_or_init(|| Mutex::new(None));
    let mut guard = match mtx.lock() {
        Ok(g) => g,
        Err(_) => return (0, 0),
    };
    let ttl = std::time::Duration::from_secs(60);
    let now = std::time::Instant::now();
    let needs_refresh = match guard.as_ref() {
        Some(e) if e.db_path == db_path => !e.refreshing && now.duration_since(e.updated_at) >= ttl,
        _ => true,
    };
    let current = match guard.as_ref() {
        Some(e) if e.db_path == db_path => e.counts,
        _ => (0, 0),
    };
    if needs_refresh {
        *guard = Some(DupCacheEntry {
            db_path: db_path.to_path_buf(),
            counts: current,
            updated_at: now,
            refreshing: true,
        });
        let p = db_path.to_path_buf();
        std::thread::spawn(move || {
            let res = NifsPool::open(&p)
                .ok()
                .and_then(|pool| pool.db().count_duplicate_paths().ok());
            if let Ok(mut g) = mtx.lock() {
                if let Some(ref mut e) = *g {
                    if e.db_path == p {
                        if let Some(c) = res {
                            e.counts = c;
                        }
                        e.updated_at = std::time::Instant::now();
                        e.refreshing = false;
                    }
                }
            }
        });
    }
    current
}

/// Builds human-readable health warning explanations from SMART + surface-scan counters.
fn compute_disk_health_warnings(
    smart_health: &str,
    reallocated: u64,
    pending: u64,
    offline_unc: u64,
    surface_bad: u64,
) -> Vec<String> {
    let mut warnings = Vec::new();
    if smart_health == "CRITICAL" {
        warnings.push("SMART overall health check reported CRITICAL / FAILING".to_string());
    }
    if surface_bad > 0 {
        warnings.push(format!(
            "Surface scan detected {} unreadable/bad sector{}",
            surface_bad,
            if surface_bad == 1 { "" } else { "s" }
        ));
    }
    if reallocated > 0 {
        warnings.push(format!(
            "SMART Reallocated Sector Count: {}",
            reallocated
        ));
    }
    if pending > 0 {
        warnings.push(format!(
            "SMART Current Pending Sector Count: {}",
            pending
        ));
    }
    if offline_unc > 0 {
        warnings.push(format!(
            "SMART Offline Uncorrectable Sectors: {}",
            offline_unc
        ));
    }
    if warnings.is_empty() && smart_health == "WARNING" {
        warnings.push("SMART reported WARNING status".to_string());
    }
    warnings
}

pub fn build_state(
    db_path: &Path,
    mounts: &MountManager,
    scans: &ScanJobManager,
    syncs: &SyncJobManager,
    recovers: &RecoverJobManager,
    scrubs: &ScrubJobManager,
    dedupes: &DedupeJobManager,
    rebalances: &RebalanceJobManager,
) -> Result<ApiState, String> {
    if !db_path.exists() {
        return Ok(ApiState {
            initialized: false,
            os: std::env::consts::OS.to_string(),
            db_path: db_path.display().to_string(),
            pool: None,
            disks: Vec::new(),
            volumes: Vec::new(),
            alerts: Vec::new(),
            logs: Vec::new(),
            log_max_entries: 500,
            active_mounts: mounts.list(),
            available_drive_letters: available_drive_letters(),
            active_scan: scans.progress(),
            active_sync: syncs.progress(),
            sync_paused: syncs.is_paused(),
            sync_pause_until: syncs.pause_until_ts(),
            active_recover: recovers.progress(),
            active_scrub: scrubs.progress(),
            active_dedupe: dedupes.progress(),
            active_rebalance: rebalances.progress(),
        });
    }

    let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
    let st = pool.status().map_err(|e| e.to_string())?;
    // O(1) live unsynced write deltas from active VFS mounts (zero filesystem walking!)
    let live_deltas = mounts.snapshot_live_deltas();

    // Fast single-query bulk aggregates (avoids loading millions of FileRecord rows on every refresh!)
    let chunk_summaries = pool
        .db()
        .summarize_chunks_by_disk()
        .map_err(|e| e.to_string())?;
    let file_summaries = pool
        .db()
        .summarize_files_by_disk()
        .map_err(|e| e.to_string())?;
    let health_by_disk = pool
        .db()
        .list_all_disk_health()
        .map_err(|e| e.to_string())?;
    let acks_by_disk = pool
        .db()
        .list_all_disk_health_acks()
        .unwrap_or_default();
    let unack_alerts = pool.db().list_alerts(true).unwrap_or_default();
    let now_ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|t| t.as_secs() as i64)
        .unwrap_or(0);
    let since_30d = now_ts.saturating_sub(30 * 86_400);
    let scrub_cov_by_disk = pool
        .db()
        .disk_scrub_coverage_all_since(since_30d)
        .unwrap_or_default();
    // Pre-query OS space for every disk so we can compute pool-aware parity reserves in one pass
    let mut disk_spaces: std::collections::HashMap<i64, (u64, u64)> =
        std::collections::HashMap::with_capacity(st.disks.len());
    let mut reserve_inputs: Vec<DiskReserveInput> = Vec::with_capacity(st.disks.len());
    for d in &st.disks {
        let cs = chunk_summaries.get(&d.disk_id).copied().unwrap_or_default();
        let fs = file_summaries.get(&d.disk_id).copied().unwrap_or_default();
        let live = live_deltas.get(&d.disk_id).copied().unwrap_or_default();
        let data_bytes = cs
            .synced_data_bytes
            .max(fs.indexed_file_bytes)
            .saturating_add(live.bytes_written);
        let (total_bytes, os_free_bytes) = match query_fs_space(&d.mount_path) {
            Ok(sp) => (sp.total_bytes, sp.available_bytes),
            Err(_) => {
                let cap = d.capacity_bytes;
                let used = data_bytes.saturating_add(cs.parity_bytes);
                (cap, cap.saturating_sub(used))
            }
        };
        disk_spaces.insert(d.disk_id, (total_bytes, os_free_bytes));
        reserve_inputs.push(DiskReserveInput {
            disk_id: d.disk_id,
            total_bytes,
            max_fill_pct: d.max_fill_pct,
            existing_parity_bytes: cs.parity_bytes,
            is_active: d.state == nifs_core::DiskState::Active,
        });
    }
    let pool_reserves = compute_pool_parity_reserves(
        &reserve_inputs,
        st.config.data_shards,
        st.config.parity_shards,
        st.config.chunk_size,
    );

    let mut disk_views = Vec::new();
    let mut sum_total = 0u64;
    let mut sum_data = 0u64;
    let mut sum_parity = 0u64;
    let mut sum_parity_reserve = 0u64;
    let mut sum_other = 0u64;
    let mut sum_free = 0u64;

    for d in &st.disks {
        let cs = chunk_summaries.get(&d.disk_id).copied().unwrap_or_default();
        let data_chunks = cs.data_chunks;
        let parity_chunks = cs.parity_chunks;
        let synced_data_bytes = cs.synced_data_bytes;
        let parity_bytes = cs.parity_bytes;

        let fs = file_summaries.get(&d.disk_id).copied().unwrap_or_default();
        let indexed_file_bytes = fs.indexed_file_bytes;
        let mut unsynced_files = fs.unsynced_files;
        let mut unsynced_bytes = fs.unsynced_bytes;
        let live = live_deltas.get(&d.disk_id).copied().unwrap_or_default();
        unsynced_files += live.created_files;
        unsynced_bytes = unsynced_bytes.saturating_add(live.bytes_written);
        let data_bytes = synced_data_bytes
            .max(indexed_file_bytes)
            .saturating_add(live.bytes_written);

        let (total_bytes, os_free_bytes) = disk_spaces
            .get(&d.disk_id)
            .copied()
            .unwrap_or((d.capacity_bytes, 0));

        let parity_reserve_bytes = *pool_reserves.get(&d.disk_id).unwrap_or(&0);

        let os_used = total_bytes.saturating_sub(os_free_bytes);
        let pooled = data_bytes.saturating_add(parity_bytes);
        let other_bytes = os_used.saturating_sub(pooled);
        // True net data-available free space subtracts unallocated parity reserve!
        let free_bytes = os_free_bytes.saturating_sub(parity_reserve_bytes);

        sum_total = sum_total.saturating_add(total_bytes);
        sum_data = sum_data.saturating_add(data_bytes);
        sum_parity = sum_parity.saturating_add(parity_bytes);
        sum_parity_reserve = sum_parity_reserve.saturating_add(parity_reserve_bytes);
        sum_other = sum_other.saturating_add(other_bytes);
        sum_free = sum_free.saturating_add(free_bytes);

        // Detect physically disconnected / missing drives AND previously missing drives reappearing!
        // Treat ERROR_NOT_READY (os error 21) as "spinning up / present" rather than missing so
        // sleeping HDDs never trigger false-positive missing-disk alerts!
        let check_disk_missing = || -> bool {
            if !d.mount_path.exists() {
                return true;
            }
            match std::fs::metadata(d.mount_path.join(nifs_core::config::DISK_MARKER_FILENAME)) {
                Ok(_) => false,
                Err(e) if matches!(e.raw_os_error(), Some(11 | 16 | 21 | 170)) => false,
                Err(_) => true,
            }
        };
        let mut is_missing = d.state != nifs_core::DiskState::Retired && check_disk_missing();
        if is_missing {
            std::thread::sleep(std::time::Duration::from_millis(500));
            is_missing = check_disk_missing();
        }
        let missing_alerts: Vec<_> = unack_alerts
            .iter()
            .filter(|a| a.disk_id == Some(d.disk_id) && a.message.contains("physically missing"))
            .collect();
        if is_missing {
            if missing_alerts.is_empty() {
                let msg = format!(
                    "Disk '{}' ({}) is physically missing or disconnected! Check cabling/power or recover its files from Maintenance.",
                    d.name,
                    d.mount_path.display()
                );
                let _ = pool
                    .db()
                    .add_alert(Some(d.disk_id), "CRITICAL", &msg, now_ts);
                pool.log_event("ERROR", "DISK", &msg);
            }
        } else if !missing_alerts.is_empty() {
            // Previously missing drive came back online! Re-resolve physical drive numbers in background.
            for a in missing_alerts {
                let _ = pool.db().acknowledge_alert(a.alert_id);
            }
            let db_bg = db_path.to_path_buf();
            std::thread::spawn(move || {
                let _ = crate::system::refresh_all_disk_device_paths(&db_bg);
            });
            pool.log_event(
                "INFO",
                "DISK",
                &format!(
                    "Previously missing disk '{}' ({}) reappeared online.",
                    d.name,
                    d.mount_path.display()
                ),
            );
        }

        let health = health_by_disk.get(&d.disk_id);
        let (scrubbed_stripes_30d, total_stripes_on_disk) = scrub_cov_by_disk
            .get(&d.disk_id)
            .copied()
            .unwrap_or((0, 0));
        let scrub_pct_30d = if total_stripes_on_disk == 0 {
            100.0
        } else {
            ((scrubbed_stripes_30d as f64) / (total_stripes_on_disk as f64)) * 100.0
        };
        let idle_secs = mounts.disk_idle_secs(d.disk_id);

        let smart_health = health
            .as_ref()
            .map(|h| h.smart_health.clone())
            .unwrap_or_else(|| "UNKNOWN".to_string());
        let reallocated_sectors = health.as_ref().map(|h| h.reallocated_sectors).unwrap_or(0);
        let pending_sectors = health.as_ref().map(|h| h.pending_sectors).unwrap_or(0);
        let offline_uncorrectable = health.as_ref().map(|h| h.offline_uncorrectable).unwrap_or(0);
        let surface_bad_sectors = health.as_ref().map(|h| h.surface_bad_sectors).unwrap_or(0);
        let health_warnings = compute_disk_health_warnings(
            &smart_health,
            reallocated_sectors,
            pending_sectors,
            offline_uncorrectable,
            surface_bad_sectors,
        );
        let raw_acks = acks_by_disk
            .get(&d.disk_id)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        // Acknowledged only if warnings exist, at least one ack exists, none of the four
        // health counters have worsened since the most recent ack, and no newly-critical SMART
        // overall failure appeared after the last ack.
        let health_acknowledged = if health_warnings.is_empty() {
            false
        } else if let Some(latest) = raw_acks.first() {
            let counters_ok = reallocated_sectors <= latest.reallocated_sectors
                && pending_sectors <= latest.pending_sectors
                && offline_uncorrectable <= latest.offline_uncorrectable
                && surface_bad_sectors <= latest.surface_bad_sectors;
            let smart_crit_ok = smart_health != "CRITICAL"
                || latest.reason.contains("SMART overall health");
            counters_ok && smart_crit_ok
        } else {
            false
        };
        let health_ack_history: Vec<DiskHealthAckView> = raw_acks
            .iter()
            .map(|a| DiskHealthAckView {
                ack_id: a.ack_id,
                acked_at: a.acked_at,
                reason: a.reason.clone(),
                reallocated_sectors: a.reallocated_sectors,
                pending_sectors: a.pending_sectors,
                offline_uncorrectable: a.offline_uncorrectable,
                surface_bad_sectors: a.surface_bad_sectors,
            })
            .collect();

        disk_views.push(DiskView {
            disk_id: d.disk_id,
            name: d.name.clone(),
            mount_path: d.mount_path.display().to_string(),
            data_root_rel: d.data_root_rel.clone(),
            state: d.state.as_str().to_string(),
            missing: is_missing,
            max_fill_pct: d.max_fill_pct,
            total_bytes,
            data_bytes,
            parity_bytes,
            parity_reserve_bytes,
            other_bytes,
            free_bytes,
            data_chunks,
            parity_chunks,
            unsynced_files,
            unsynced_bytes,
            device_path: health.as_ref().and_then(|h| h.device_path.clone()),
            smart_health,
            temperature_c: health
                .as_ref()
                .and_then(|h| h.device_path.as_deref())
                .and_then(crate::system::get_live_disk_temp)
                .or_else(|| health.as_ref().and_then(|h| h.temperature_c)),
            power_on_hours: health.as_ref().and_then(|h| h.power_on_hours),
            reallocated_sectors,
            pending_sectors,
            offline_uncorrectable,
            surface_bad_sectors,
            last_surface_scan_at: health.as_ref().and_then(|h| h.last_surface_scan_at),
            surface_scan_progress_bytes: health
                .as_ref()
                .map(|h| h.surface_scan_progress_bytes)
                .unwrap_or(0),
            scrubbed_stripes_30d,
            total_stripes_on_disk,
            scrub_pct_30d,
            idle_secs,
            health_warnings,
            health_acknowledged,
            health_ack_history,
        });
    }

    // Sort disks alphabetically (case-insensitive) for Overview, Maintenance, and all dropdowns
    disk_views.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));

    let volumes = pool
        .db()
        .list_volumes()
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|v| VolumeView {
            volume_id: v.volume_id,
            name: v.name,
            subdir_prefix: v.subdir_prefix,
            quota_bytes: v.quota_bytes,
            read_only: v.read_only,
            placement_policy: v.placement_policy,
        })
        .collect();

    let alerts = pool
        .db()
        .list_alerts(false)
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|a| AlertView {
            alert_id: a.alert_id,
            disk_id: a.disk_id,
            severity: a.severity,
            message: a.message,
            created_at: a.created_at,
            acknowledged: a.acknowledged,
        })
        .collect();

    let log_max_entries = st.config.log_max_entries;
    let logs = pool
        .db()
        .list_logs(log_max_entries)
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|l| EventLogView {
            log_id: l.log_id,
            created_at: l.created_at,
            level: l.level,
            category: l.category,
            message: l.message,
        })
        .collect();

    let (duplicate_paths, duplicate_extra_bytes) = cached_duplicate_counts(db_path);

    Ok(ApiState {
        initialized: true,
        os: std::env::consts::OS.to_string(),
        db_path: db_path.display().to_string(),
        pool: Some(PoolSummary {
            name: st.config.name,
            uuid: st.config.pool_uuid.to_string(),
            data_shards: st.config.data_shards,
            parity_shards: st.config.parity_shards,
            chunk_size: st.config.chunk_size,
            block_size: st.config.block_size,
            default_max_fill_pct: st.config.default_max_fill_pct,
            default_placement: st.config.default_placement,
            surface_scan_interval_days: st.config.surface_scan_interval_days,
            max_concurrent_surface_scans: st.config.max_concurrent_surface_scans,
            smart_check_interval_hours: st.config.smart_check_interval_hours,
            daily_scrub_pct: st.config.daily_scrub_pct,
            disk_idle_minutes: st.config.disk_idle_minutes,
            idle_spindown_minutes: st.config.idle_spindown_minutes,
            notifications: NotificationView {
                min_severity: st.config.notifications.min_severity,
                webhook_url: st.config.notifications.webhook_url,
                smtp_host: st.config.notifications.smtp_host,
                smtp_port: st.config.notifications.smtp_port,
                smtp_user: st.config.notifications.smtp_user,
                smtp_pass_set: !st.config.notifications.smtp_pass.is_empty(),
                smtp_from: st.config.notifications.smtp_from,
                smtp_to: st.config.notifications.smtp_to,
                custom_command: st.config.notifications.custom_command,
            },
            db_backups: DbBackupView {
                copy_count: st.config.db_backups.copy_count,
                effective_copies: st.config.db_backups.copy_count.unwrap_or(st.config.parity_shards + 1),
                default_copies: st.config.parity_shards + 1,
                paths: st.config.db_backups.paths,
                include_block_hashes: st.config.db_backups.include_block_hashes,
                last_backup_at: st.config.db_backups.last_backup_at,
                last_backup_status: st.config.db_backups.last_backup_status,
            },
            auto_sync: AutoSyncView {
                scheme: st.config.auto_sync.scheme,
                inactivity_minutes: st.config.auto_sync.inactivity_minutes,
                daily_hour: st.config.auto_sync.daily_hour,
                daily_minute: st.config.auto_sync.daily_minute,
                interval_hours: st.config.auto_sync.interval_hours,
                interval_minutes: st.config.auto_sync.interval_minutes,
                threshold_gib: st.config.auto_sync.threshold_gib,
            },
            excludes: st.config.excludes,
            total_stripes: st.total_stripes,
            clean_stripes: st.clean_stripes,
            dirty_stripes: st.dirty_stripes,
            total_data_chunks: st.total_data_chunks,
            total_parity_chunks: st.total_parity_chunks,
            total_bytes: sum_total,
            data_bytes: sum_data,
            parity_bytes: sum_parity,
            parity_reserve_bytes: sum_parity_reserve,
            other_bytes: sum_other,
            free_bytes: sum_free,
            duplicate_paths,
            duplicate_extra_bytes,
        }),
        disks: disk_views,
        volumes,
        alerts,
        logs,
        log_max_entries,
        active_mounts: mounts.list(),
        available_drive_letters: available_drive_letters(),
        active_scan: scans.progress(),
        active_sync: syncs.progress(),
        sync_paused: syncs.is_paused(),
        sync_pause_until: syncs.pause_until_ts(),
        active_recover: recovers.progress(),
        active_scrub: scrubs.progress(),
        active_dedupe: dedupes.progress(),
        active_rebalance: rebalances.progress(),
    })
}

/// Formats all retained event logs as a plain-text file for download via `GET /api/logs/export`.
pub fn export_logs_text(db_path: &Path) -> Result<String, String> {
    if !db_path.exists() {
        return Ok("No NIFS pool database initialized yet.\n".to_string());
    }
    let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
    let limit = pool.config().log_max_entries;
    let logs = pool
        .db()
        .list_logs(limit)
        .map_err(|e| e.to_string())?;
    let alerts = pool
        .db()
        .list_alerts(true)
        .unwrap_or_default();

    // Merge event_logs + alerts chronologically so exported logs match the Web UI timeline
    // (including CRITICAL sync/scrub/recovery failures and missing-disk alerts).
    let mut combined: Vec<(i64, String, String, String)> =
        Vec::with_capacity(logs.len() + alerts.len());
    for r in logs {
        combined.push((r.created_at, r.level, r.category, r.message));
    }
    for a in alerts {
        let ack = if a.acknowledged { " [ACK]" } else { "" };
        combined.push((
            a.created_at,
            a.severity,
            "ALERT".to_string(),
            format!("{}{}", a.message, ack),
        ));
    }
    combined.sort_by_key(|(ts, _, _, _)| *ts);

    let mut out = String::new();
    for (ts, lvl, cat, msg) in combined {
        out.push_str(&format!("[{}] [{}] [{}] {}\n", ts, lvl, cat, msg));
    }
    Ok(out)
}

pub fn build_disk_details(db_path: &Path, disk_name: &str) -> Result<DiskDetailsView, String> {
    let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
    let disk = pool
        .db()
        .get_disk_by_name(disk_name)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("unknown disk: {disk_name}"))?;
    let health = pool
        .db()
        .get_disk_health(disk.disk_id)
        .map_err(|e| e.to_string())?;
    let det = query_disk_details(&disk, health.as_ref());
    if let Some(ref live_dev) = det.device_path {
        let old = health.as_ref().and_then(|h| h.device_path.as_deref());
        if old != Some(live_dev.as_str()) {
            let _ = pool.set_disk_device(&disk.name, live_dev);
        }
    }
    Ok(det)
}

pub fn handle_post(
    db_path: &Path,
    mounts: &Arc<MountManager>,
    scans: &ScanJobManager,
    syncs: &SyncJobManager,
    recovers: &RecoverJobManager,
    scrubs: &ScrubJobManager,
    dedupes: &DedupeJobManager,
    rebalances: &RebalanceJobManager,
    path: &str,
    body: &str,
) -> (u16, String) {
    let res: Result<String, String> = (|| match path {
        "/api/init" => {
            let req: InitReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let mut cfg = PoolConfig::new(req.name, req.data_shards, req.parity_shards)
                .map_err(|e| e.to_string())?;
            cfg.chunk_size = req.chunk_mib * 1024 * 1024;
            cfg.block_size = req.block_kib * 1024;
            if let Some(pct) = req.max_fill_pct {
                cfg.default_max_fill_pct = pct;
            }
            cfg.validate().map_err(|e| e.to_string())?;
            let pool = NifsPool::init(db_path, cfg).map_err(|e| e.to_string())?;
            let msg = format!(
                "Initialized NIFS '{}' (K={}, P={})",
                pool.config().name,
                pool.config().data_shards,
                pool.config().parity_shards
            );
            pool.log_event("INFO", "POOL", &msg);
            Ok(msg)
        }
        "/api/disks/add" => {
            let req: AddDiskReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let mp = PathBuf::from(&req.mount_path);
            let cap = query_fs_space(&mp).map(|s| s.total_bytes).unwrap_or(0);
            let explicit_rel = req.data_root_rel.as_deref().filter(|s| !s.trim().is_empty());
            let chosen_rel: Option<String> = if let Some(r) = explicit_rel {
                Some(r.to_string())
            } else {
                match req.mode.as_deref().unwrap_or("auto") {
                    "adopt_all" => Some(String::new()),
                    "isolated" => Some(nifs_core::config::DEFAULT_DATA_ROOT_NAME.to_string()),
                    _ => {
                        // Auto: adopt PoolPart.* if present, otherwise isolate in NIFSData/
                        // so pre-existing non-pooled files are NOT silently absorbed into parity!
                        let detected = nifs_core::indexer::detect_data_root_rel(&mp);
                        if !detected.is_empty() {
                            Some(detected)
                        } else {
                            Some(nifs_core::config::DEFAULT_DATA_ROOT_NAME.to_string())
                        }
                    }
                }
            };
            let rec = pool
                .add_disk_with_options(
                    &req.name,
                    &mp,
                    chosen_rel.as_deref(),
                    cap,
                    req.max_fill_pct,
                    req.force_adopt,
                )
                .map_err(|e| e.to_string())?;
            let resolved_dev = req
                .device_path
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
                .or_else(|| resolve_device_path_for_mount(&mp));
            if let Some(ref dev) = resolved_dev {
                pool.set_disk_device(&rec.name, dev)
                    .map_err(|e| e.to_string())?;
            }
            // Immediately scan existing files on the newly added disk so Data size appears right away!
            let scan = nifs_core::indexer::scan_disk(pool.db(), pool.config(), &rec)
                .map_err(|e| e.to_string())?;
            let msg = format!(
                "Added disk '{}' (data_root='{}', {} existing files detected — click Sync to build parity)",
                rec.name, rec.data_root_rel, scan.new_files
            );
            pool.log_event("INFO", "DISK", &msg);
            Ok(msg)
        }
        "/api/disks/drain" => {
            let req: DrainDiskReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            pool.log_event("INFO", "DISK", &format!("Started draining disk '{}'", req.disk_name));
            let rep = pool.drain_disk(&req.disk_name).map_err(|e| {
                pool.log_event("ERROR", "DISK", &format!("Drain of '{}' failed: {e}", req.disk_name));
                e.to_string()
            })?;
            let msg = format!(
                "Drained & retired '{}': {} data, {} .poolpar chunks moved ({} reconstructed)",
                rep.disk_name,
                rep.data_chunks_moved,
                rep.parity_chunks_moved,
                rep.chunks_reconstructed_from_parity
            );
            pool.log_event("INFO", "DISK", &msg);
            Ok(msg)
        }
        "/api/disks/detach" => {
            let req: DrainDiskReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            pool.detach_disk(&req.disk_name).map_err(|e| e.to_string())?;
            let msg = format!(
                "Detached '{}' from pool (all user files left untouched in place)",
                req.disk_name
            );
            pool.log_event("INFO", "DISK", &msg);
            Ok(msg)
        }
        "/api/disks/device" => {
            let req: SetDeviceReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            pool.set_disk_device(&req.disk_name, &req.device_path)
                .map_err(|e| e.to_string())?;
            Ok(format!(
                "Mapped '{}' -> '{}'",
                req.disk_name, req.device_path
            ))
        }
        "/api/disks/health-ack" => {
            let req: DrainDiskReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let disk = pool
                .db()
                .get_disk_by_name(&req.disk_name)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("disk '{}' not found", req.disk_name))?;
            let health = pool
                .db()
                .get_disk_health(disk.disk_id)
                .map_err(|e| e.to_string())?;
            let smart_health = health
                .as_ref()
                .map(|h| h.smart_health.as_str())
                .unwrap_or("UNKNOWN");
            let reallocated = health.as_ref().map(|h| h.reallocated_sectors).unwrap_or(0);
            let pending = health.as_ref().map(|h| h.pending_sectors).unwrap_or(0);
            let offline_unc = health.as_ref().map(|h| h.offline_uncorrectable).unwrap_or(0);
            let surface_bad = health.as_ref().map(|h| h.surface_bad_sectors).unwrap_or(0);
            let warnings = compute_disk_health_warnings(
                smart_health,
                reallocated,
                pending,
                offline_unc,
                surface_bad,
            );
            let reason = if warnings.is_empty() {
                "Manual acknowledgement (no active warnings)".to_string()
            } else {
                warnings.join("; ")
            };
            let now_ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|t| t.as_secs() as i64)
                .unwrap_or(0);
            pool.db()
                .add_disk_health_ack(
                    disk.disk_id,
                    now_ts,
                    &reason,
                    reallocated,
                    pending,
                    offline_unc,
                    surface_bad,
                )
                .map_err(|e| e.to_string())?;
            let msg = format!(
                "Acknowledged health warning(s) on '{}': {} (baseline r:{} p:{} o:{} b:{} — will re-alert if any counter increases).",
                disk.name, reason, reallocated, pending, offline_unc, surface_bad
            );
            pool.log_event("INFO", "HEALTH", &msg);
            Ok(msg)
        }
        "/api/disks/recover" => {
            let req: RecoverDiskReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let dest = if req.into_pool {
                None
            } else {
                let trimmed = req.dest_dir.trim();
                if trimmed.is_empty() {
                    return Err("Please choose a destination folder for external recovery.".to_string());
                }
                Some(PathBuf::from(trimmed))
            };
            recovers.start(db_path.to_path_buf(), req.disk_name, req.into_pool, dest)
        }
        "/api/disks/recover/cancel" => {
            if recovers.cancel() {
                Ok("Cancellation requested — stopping recovery...".to_string())
            } else {
                Ok("No active recovery to cancel.".to_string())
            }
        }
        "/api/actions/sync" => syncs.start(db_path.to_path_buf(), Arc::clone(mounts)),
        "/api/actions/sync/cancel" => {
            if syncs.cancel() {
                Ok("Cancellation requested — keeping completed stripes and stopping sync...".to_string())
            } else {
                Ok("No active parity sync to cancel.".to_string())
            }
        }
        "/api/actions/dedupe" => {
            let req: DedupeReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let policy = match req.policy.as_str() {
                "NEWEST" => nifs_core::DedupeKeepPolicy::NewestMtime,
                "PREFER_DISK" => {
                    let dname = req.prefer_disk.unwrap_or_default();
                    if dname.trim().is_empty() {
                        return Err("Please select a preferred disk to keep copies on.".to_string());
                    }
                    nifs_core::DedupeKeepPolicy::PreferDisk(dname)
                }
                _ => nifs_core::DedupeKeepPolicy::MostFreeSpace,
            };
            dedupes.start(db_path.to_path_buf(), policy, req.dry_run)
        }
        "/api/actions/dedupe/cancel" => {
            if dedupes.cancel() {
                Ok("Cancellation requested — stopping deduplication...".to_string())
            } else {
                Ok("No active deduplication job to cancel.".to_string())
            }
        }
        "/api/actions/scrub" => {
            if syncs.progress().map_or(false, |s| s.running) {
                return Err(
                    "Bit-rot scrub is blocked while a parity sync is running (parity sync takes priority)."
                        .to_string(),
                );
            }
            let req: ScrubReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            scrubs.start(db_path.to_path_buf(), Arc::clone(mounts), req.percent, req.heal)
        }
        "/api/actions/scrub/cancel" => {
            if scrubs.cancel() {
                Ok("Cancellation requested — stopping scrub after current stripe...".to_string())
            } else {
                Ok("No active scrub to cancel.".to_string())
            }
        }
        "/api/actions/rebalance" => {
            let req: RebalanceReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            rebalances.start(db_path.to_path_buf(), req.max_moves, req.target_spread_pct)
        }
        "/api/actions/rebalance/cancel" => {
            if rebalances.cancel() {
                Ok("Cancellation requested — stopping rebalance after current chunk move...".to_string())
            } else {
                Ok("No active rebalance to cancel.".to_string())
            }
        }
        "/api/actions/sync/pause" => {
            #[derive(Deserialize)]
            struct PauseReq {
                #[serde(default)]
                minutes: u64,
            }
            let req: PauseReq = serde_json::from_str(body).unwrap_or(PauseReq { minutes: 0 });
            let msg = syncs.pause(db_path, req.minutes);
            if let Ok(pool) = NifsPool::open(db_path) {
                pool.log_event("INFO", "SYNC", &msg);
            }
            Ok(msg)
        }
        "/api/actions/sync/resume" => {
            let msg = syncs.resume(db_path);
            if let Ok(pool) = NifsPool::open(db_path) {
                pool.log_event("INFO", "SYNC", &msg);
            }
            Ok(msg)
        }
        "/api/actions/scanner" => {
            if syncs.progress().map_or(false, |s| s.running) {
                return Err(
                    "Surface scan is blocked while a parity sync is running (parity sync takes priority)."
                        .to_string(),
                );
            }
            let req: ScannerReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            scans.start(db_path.to_path_buf(), Arc::clone(mounts), req.force, req.auto_evacuate)
        }
        "/api/actions/scanner/cancel" => {
            if scans.cancel() {
                Ok("Cancellation requested — scanner stopping...".to_string())
            } else {
                Ok("No active scan to cancel.".to_string())
            }
        }
        "/api/actions/reset-parity" => {
            let any_busy = syncs.progress().map_or(false, |s| s.running)
                || scrubs.progress().map_or(false, |s| s.running)
                || rebalances.progress().map_or(false, |s| s.running)
                || recovers.progress().map_or(false, |s| s.running);
            if any_busy {
                return Err(
                    "Stop/cancel any running sync, scrub, rebalance, or recovery before resetting parity."
                        .to_string(),
                );
            }
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let (stripes_cleared, files_deleted) = pool.reset_parity().map_err(|e| e.to_string())?;
            Ok(format!(
                "Parity reset complete: deleted {} .poolpar files and cleared {} stripes. Click Sync Now to rebuild parity cleanly from scratch.",
                files_deleted, stripes_cleared
            ))
        }
        "/api/actions/set-parity" | "/api/actions/expand-parity" => {
            let req: ExpandParityReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let mut pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let old_p = pool.config().parity_shards;
            let rep = pool.set_parity(req.new_p).map_err(|e| e.to_string())?;
            let msg = if req.new_p == 0 && old_p > 0 {
                "Parity disabled (P=0): all .poolpar files removed; pooling, SMART, and BLAKE3 bit-rot detection remain active".to_string()
            } else if req.new_p > old_p {
                format!(
                    "Redundancy increased to P={}: {} new .poolpar chunks, {} stripes synced",
                    req.new_p, rep.allocation.new_parity_chunks_created, rep.sync.stripes_synced
                )
            } else if req.new_p < old_p {
                format!(
                    "Redundancy reduced to P={}: excess .poolpar files removed with zero parity recalc",
                    req.new_p
                )
            } else {
                format!("Redundancy is already P={}", req.new_p)
            };
            pool.log_event("INFO", "PARITY", &msg);
            Ok(msg)
        }
        "/api/volumes/create" => {
            let req: CreateVolumeReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let quota_bytes = req.quota_gib.map(|g| g * 1024 * 1024 * 1024);
            let rec = pool
                .db()
                .create_volume(
                    &req.name,
                    &req.subdir_prefix,
                    quota_bytes,
                    req.read_only,
                    &req.placement_policy,
                )
                .map_err(|e| e.to_string())?;
            Ok(format!("Created volume '{}'", rec.name))
        }
        "/api/volumes/quota" => {
            let req: SetQuotaReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let quota_bytes = req.quota_gib.map(|g| g * 1024 * 1024 * 1024);
            pool.db()
                .set_volume_quota(&req.name, quota_bytes)
                .map_err(|e| e.to_string())?;
            Ok(format!("Updated quota for volume '{}'", req.name))
        }
        "/api/alerts/ack" => {
            let req: AckAlertReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            match req.alert_id {
                Some(id) => pool.db().acknowledge_alert(id).map_err(|e| e.to_string())?,
                None => pool.db().acknowledge_all_alerts().map_err(|e| e.to_string())?,
            }
            Ok("Alert(s) acknowledged".to_string())
        }
        "/api/notifications/config" => {
            let req: UpdateNotificationsReq =
                serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let mut cfg = pool.config().clone();
            cfg.notifications.min_severity = req.min_severity.trim().to_ascii_uppercase();
            cfg.notifications.webhook_url = req.webhook_url.trim().to_string();
            cfg.notifications.smtp_host = req.smtp_host.trim().to_string();
            cfg.notifications.smtp_port = if req.smtp_port == 0 { 587 } else { req.smtp_port };
            cfg.notifications.smtp_user = req.smtp_user.trim().to_string();
            if let Some(p) = req.smtp_pass {
                if !p.is_empty() {
                    cfg.notifications.smtp_pass = p;
                }
            }
            cfg.notifications.smtp_from = req.smtp_from.trim().to_string();
            cfg.notifications.smtp_to = req.smtp_to.trim().to_string();
            cfg.notifications.custom_command = req.custom_command.trim().to_string();
            pool.db().save_config(&cfg).map_err(|e| e.to_string())?;
            pool.log_event("INFO", "POOL", "Alert notification settings saved.");
            Ok("Alert notification settings saved.".to_string())
        }
        "/api/notifications/test" => {
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let cfg = pool.config();
            if !nifs_core::notify::any_channel_configured(&cfg.notifications) {
                return Err(
                    "Configure at least one notification channel (Webhook, SMTP, or Custom Command) and click Save before sending a test."
                        .to_string(),
                );
            }
            let msg = format!(
                "Test alert from NIFS pool '{}'. Outbound alert notifications are working!",
                cfg.name
            );
            match nifs_core::notify::dispatch_alert_notifications(
                &cfg.notifications,
                &cfg.name,
                "CRITICAL",
                &msg,
            ) {
                Ok(results) => {
                    let out = format!("Test notification succeeded: {}", results.join("; "));
                    pool.log_event("INFO", "POOL", &out);
                    Ok(out)
                }
                Err(errs) => {
                    let out = format!("Test notification failed: {}", errs.join("; "));
                    pool.log_event("ERROR", "POOL", &out);
                    Err(out)
                }
            }
        }
        "/api/config/update" => {
            let req: UpdateConfigReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let mut cfg = pool.config().clone();
            cfg.default_max_fill_pct = req.default_max_fill_pct;
            cfg.excludes = req.excludes;
            cfg.validate().map_err(|e| e.to_string())?;
            pool.db().save_config(&cfg).map_err(|e| e.to_string())?;
            Ok("Pool settings saved".to_string())
        }
        "/api/mounts/mount" => {
            let req: MountReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let view = match mounts.mount(
                db_path,
                &req.mount_point,
                req.volume_name.as_deref(),
                req.custom_config_path.as_deref(),
                req.read_only,
                req.auto_sync,
            ) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("[nifs] Mount '{}' failed: {}", req.mount_point, err);
                    if let Ok(pool) = NifsPool::open(db_path) {
                        pool.log_event(
                            "ERROR",
                            "MOUNT",
                            &format!("Mount '{}' failed: {}", req.mount_point, err),
                        );
                    }
                    return Err(err);
                }
            };
            if let Ok(pool) = NifsPool::open(db_path) {
                pool.log_event(
                    "INFO",
                    "MOUNT",
                    &format!(
                        "Mounted '{}' on {} (read_only={}, auto_sync={})",
                        view.volume_name, view.mount_point, view.read_only, view.auto_sync
                    ),
                );
            }
            let uac_hint = if crate::system::is_elevated_non_system() {
                " NOTE: Because NIFS is running in an elevated Administrator terminal (Windows UAC split-token), this drive letter is visible to Admin terminals but hidden from standard File Explorer. Run `nifs web` in a normal (non-admin) terminal OR use `nifs service` (LocalSystem) for Explorer visibility!"
            } else {
                ""
            };
            Ok(format!(
                "Mounted '{}' on {} (read_only={}, auto_sync={}).{}",
                view.volume_name, view.mount_point, view.read_only, view.auto_sync, uac_hint
            ))
        }
        "/api/mounts/unmount" => {
            let req: UnmountReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            if let Err(err) = mounts.unmount(&req.mount_point) {
                eprintln!("[nifs] Unmount '{}' failed: {}", req.mount_point, err);
                if let Ok(pool) = NifsPool::open(db_path) {
                    pool.log_event(
                        "ERROR",
                        "MOUNT",
                        &format!("Unmount '{}' failed: {}", req.mount_point, err),
                    );
                }
                return Err(err);
            }
            if let Ok(pool) = NifsPool::open(db_path) {
                pool.log_event("INFO", "MOUNT", &format!("Unmounted {}", req.mount_point));
            }
            Ok(format!("Unmounted {}", req.mount_point))
        }
        "/api/mounts/custom-config" => {
            let req: UpdateCustomMountConfigReq =
                serde_json::from_str(body).map_err(|e| e.to_string())?;
            let msg = mounts.update_custom_map(&req.mount_point, &req.config_text)?;
            if let Ok(pool) = NifsPool::open(db_path) {
                pool.log_event("INFO", "MOUNT", &msg);
            }
            Ok(msg)
        }
        "/api/mounts/placement" => {
            let req: SetPlacementReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let policy = nifs_vfs::PlacementPolicy::from_str(&req.policy);
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let mut cfg = pool.config().clone();
            cfg.default_placement = policy.as_str().to_string();
            pool.db().save_config(&cfg).map_err(|e| e.to_string())?;
            mounts.set_placement_all(policy);
            pool.log_event(
                "INFO",
                "MOUNT",
                &format!("Write allocation switched live to {}", policy.as_str()),
            );
            Ok(format!(
                "Write allocation switched live to {} (new files immediately use this policy; no unmount needed)",
                policy.as_str()
            ))
        }
        "/api/maintenance/config" => {
            let req: MaintenanceConfigReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let mut cfg = pool.config().clone();
            cfg.surface_scan_interval_days = req.surface_scan_interval_days.clamp(1, 365);
            cfg.max_concurrent_surface_scans = req.max_concurrent_surface_scans.clamp(1, 32);
            cfg.smart_check_interval_hours = req.smart_check_interval_hours.clamp(1, 168);
            cfg.daily_scrub_pct = req.daily_scrub_pct.clamp(0.1, 100.0);
            cfg.disk_idle_minutes = req.disk_idle_minutes.min(240);
            cfg.idle_spindown_minutes = req.idle_spindown_minutes.min(1440);
            pool.db().save_config(&cfg).map_err(|e| e.to_string())?;
            let spindown_label = if cfg.idle_spindown_minutes == 0 {
                "off".to_string()
            } else {
                format!("{}m", cfg.idle_spindown_minutes)
            };
            let msg = format!(
                "Maintenance schedule saved (surface every {}d, max {} concurrent, SMART every {}h, daily scrub {:.1}%, idle wait {}m, HDD spin-down {})",
                cfg.surface_scan_interval_days,
                cfg.max_concurrent_surface_scans,
                cfg.smart_check_interval_hours,
                cfg.daily_scrub_pct,
                cfg.disk_idle_minutes,
                spindown_label
            );
            pool.log_event("INFO", "POOL", &msg);
            Ok(msg)
        }
        "/api/db-backups/config" => {
            let req: DbBackupConfigReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let mut cfg = pool.config().clone();
            let count = req.copy_count.min(16);
            cfg.db_backups.copy_count = Some(count);
            cfg.db_backups.paths = req
                .paths
                .into_iter()
                .take(16)
                .map(|s| s.trim().to_string())
                .collect();
            cfg.db_backups.include_block_hashes = req.include_block_hashes;
            pool.db().save_config(&cfg).map_err(|e| e.to_string())?;
            let configured_non_empty = cfg
                .db_backups
                .paths
                .iter()
                .take(count)
                .filter(|s| !s.is_empty())
                .count();
            let msg = if count == 0 {
                "Database backup copies disabled (0 copies configured).".to_string()
            } else {
                format!(
                    "Database backup settings saved ({} copy(ies), {} path(s) set, mode={}).",
                    count,
                    configured_non_empty,
                    if cfg.db_backups.include_block_hashes {
                        "full"
                    } else {
                        "compact recovery"
                    }
                )
            };
            pool.log_event("INFO", "BACKUP", &msg);
            Ok(msg)
        }
        "/api/db-backups/run" => {
            if syncs.is_running() {
                return Err(
                    "Cannot run manual DB backup while a parity sync is in progress — backups run automatically when sync completes.".to_string(),
                );
            }
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let target = pool.config().effective_db_backup_copies();
            if target == 0 {
                return Err(
                    "Database backups are set to 0 copies. Increase Backup Copies to 1 or more first.".to_string(),
                );
            }
            let (ok_cnt, errs, bytes) = pool
                .db()
                .run_configured_backups()
                .map_err(|e| e.to_string())?;
            if ok_cnt == 0 && errs.is_empty() {
                return Err(
                    "No backup destination directories are configured yet. Pick at least one folder and click Save first.".to_string(),
                );
            }
            let mib = (bytes as f64) / (1024.0 * 1024.0);
            if errs.is_empty() {
                let msg = format!(
                    "Database backup complete: {} copy(ies) written ({:.1} MiB each).",
                    ok_cnt, mib
                );
                pool.log_event("INFO", "BACKUP", &msg);
                Ok(msg)
            } else {
                let msg = format!(
                    "Database backup partially completed ({} succeeded, {} failed): {}",
                    ok_cnt,
                    errs.len(),
                    errs.join("; ")
                );
                pool.log_event("WARN", "BACKUP", &msg);
                Err(msg)
            }
        }
        "/api/db-backups/restore" => {
            if syncs.is_running()
                || scrubs.progress().map(|s| s.running).unwrap_or(false)
                || recovers.progress().map(|r| r.running).unwrap_or(false)
            {
                return Err(
                    "Cannot restore database while a sync, scrub, or recovery job is running.".to_string(),
                );
            }
            let req: DbBackupRestoreReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let path_str = req.backup_path.trim();
            if path_str.is_empty() {
                return Err("Please select a backup .db file to restore.".to_string());
            }
            let mut db = nifs_core::MetadataDb::open(db_path).map_err(|e| e.to_string())?;
            let summary = db
                .restore_from_backup_file(std::path::Path::new(path_str))
                .map_err(|e| e.to_string())?;
            let _ = db.append_log("WARN", "BACKUP", &summary, 500);
            Ok(format!(
                "{summary} If any virtual drives are currently mounted, unmount and remount them (or restart the NIFS service) to reload."
            ))
        }
        "/api/auto-sync/config" => {
            let req: AutoSyncConfigReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let scheme = match req.scheme.trim().to_ascii_uppercase().as_str() {
                "INACTIVITY" => "INACTIVITY".to_string(),
                "DAILY" => "DAILY".to_string(),
                "INTERVAL" => "INTERVAL".to_string(),
                "THRESHOLD_OR_DAILY" => "THRESHOLD_OR_DAILY".to_string(),
                "MANUAL" => "MANUAL".to_string(),
                other => return Err(format!("unknown auto-sync scheme: {other}")),
            };
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let mut cfg = pool.config().clone();
            cfg.auto_sync.scheme = scheme.clone();
            cfg.auto_sync.inactivity_minutes = req.inactivity_minutes.min(1440);
            cfg.auto_sync.daily_hour = req.daily_hour.min(23);
            cfg.auto_sync.daily_minute = req.daily_minute.min(59);
            let ih = req.interval_hours.min(720);
            let mut im = req.interval_minutes.min(59);
            if ih == 0 && im == 0 {
                im = 5;
            }
            cfg.auto_sync.interval_hours = ih;
            cfg.auto_sync.interval_minutes = im;
            cfg.auto_sync.threshold_gib = req.threshold_gib.clamp(1, 100_000);
            pool.db().save_config(&cfg).map_err(|e| e.to_string())?;
            let msg = match scheme.as_str() {
                "INACTIVITY" => format!(
                    "Auto-sync set to On Inactivity ({} min write-idle).",
                    cfg.auto_sync.inactivity_minutes
                ),
                "DAILY" => format!(
                    "Auto-sync set to Daily at {:02}:{:02} local time (skipped if no writes).",
                    cfg.auto_sync.daily_hour, cfg.auto_sync.daily_minute
                ),
                "INTERVAL" => format!(
                    "Auto-sync set to Time Increment (every {}h {}m after last sync completes; skipped if no writes).",
                    cfg.auto_sync.interval_hours, cfg.auto_sync.interval_minutes
                ),
                "THRESHOLD_OR_DAILY" => format!(
                    "Auto-sync set to Every {} GiB Written or Daily at {:02}:{:02} local time (skipped if no writes).",
                    cfg.auto_sync.threshold_gib, cfg.auto_sync.daily_hour, cfg.auto_sync.daily_minute
                ),
                _ => "Auto-sync disabled (Manual Sync Only).".to_string(),
            };
            pool.log_event("INFO", "SYNC", &msg);
            Ok(msg)
        }
        "/api/fs/mkdir" => {
            let req: FsMkdirReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let p = req.path.trim();
            if p.is_empty() {
                return Err("Folder path cannot be empty.".to_string());
            }
            std::fs::create_dir_all(p).map_err(|e| format!("Failed to create folder '{p}': {e}"))?;
            Ok(format!("Created folder '{p}'"))
        }
        "/api/logs/config" => {
            let req: LogConfigReq = serde_json::from_str(body).map_err(|e| e.to_string())?;
            let cap = req.max_entries.clamp(10, 50_000);
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            let mut cfg = pool.config().clone();
            cfg.log_max_entries = cap;
            pool.db().save_config(&cfg).map_err(|e| e.to_string())?;
            pool.db().trim_logs(cap).map_err(|e| e.to_string())?;
            Ok(format!("Log rollover limit updated to {cap} entries"))
        }
        "/api/logs/clear" => {
            let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
            pool.db().clear_logs().map_err(|e| e.to_string())?;
            Ok("Event log cleared".to_string())
        }
        _ => Err(format!("unknown endpoint: {path}")),
    })();

    match res {
        Ok(msg) => (
            200,
            serde_json::to_string(&ActionResult {
                ok: true,
                message: msg,
            })
            .unwrap(),
        ),
        Err(msg) => (
            400,
            serde_json::to_string(&ActionResult {
                ok: false,
                message: msg,
            })
            .unwrap(),
        ),
    }
}
