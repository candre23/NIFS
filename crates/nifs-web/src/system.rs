use serde::Serialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use nifs_core::{
    evaluate_smart_with_history, surface_scan_disk_with_idle_pause, DiskHealthRecord,
    DiskRecord, DiskState, ScanAction, ScannerPolicy, NifsPool,
};
use nifs_vfs::{
    query_fs_space, BackgroundWorker, DirtyJournal, PlacementPolicy, PoolVfs, VolumeConfig,
};

#[derive(Debug, Clone, Serialize)]
pub struct DiscoveredDisk {
    pub name: String,
    pub mount_path: String,
    pub label: String,
    pub file_system: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub device_path: Option<String>,
    pub has_pool_part: bool,
    pub is_system_drive: bool,
    pub already_in_pool: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ActiveMountView {
    pub mount_point: String,
    pub volume_name: String,
    pub read_only: bool,
    pub auto_sync: bool,
    #[serde(default)]
    pub managed_by_service: bool,
    #[serde(default)]
    pub is_custom_volume: bool,
    #[serde(default)]
    pub custom_config_text: Option<String>,
}

struct ActiveMountEntry {
    view: ActiveMountView,
    vfs: Arc<PoolVfs>,
    #[cfg(windows)]
    mount: Option<nifs_vfs::WinFspMount>,
    #[cfg(target_os = "linux")]
    mount: Option<nifs_vfs::FuseMount>,
    worker: Option<BackgroundWorker>,
}

/// Manages live mounted drive letters (via WinFsp on Windows) directly from the Web UI.
#[derive(Default)]
pub struct MountManager {
    mounts: Mutex<HashMap<String, ActiveMountEntry>>,
}

impl MountManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn list(&self) -> Vec<ActiveMountView> {
        self.mounts
            .lock()
            .map(|g| {
                g.values()
                    .map(|e| {
                        let mut v = e.view.clone();
                        if let Some(map) = e.vfs.custom_map_snapshot() {
                            v.is_custom_volume = true;
                            v.custom_config_text = Some(map.to_text());
                        }
                        v
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Hot-reloads a mounted custom volume's plain-text config live without unmounting!
    pub fn update_custom_map(&self, mount_point: &str, config_text: &str) -> Result<String, String> {
        let mp_norm = normalize_mount_point(mount_point);
        let new_map = nifs_vfs::CustomVolumeMap::parse(config_text)
            .map_err(|e| format!("Invalid custom volume config: {e}"))?;
        let inc_cnt = new_map.includes.len();
        let ex_cnt = new_map.excludes.len();
        let mut guard = self.mounts.lock().map_err(|_| "mount lock poisoned".to_string())?;
        let Some(entry) = guard.get_mut(&mp_norm) else {
            return Err(format!("'{mp_norm}' is not currently mounted"));
        };
        if !entry.view.is_custom_volume && entry.vfs.custom_map_snapshot().is_none() {
            return Err(format!("'{mp_norm}' is not a custom volume mount"));
        }
        let clean_text = new_map.to_text();
        entry.vfs.set_custom_map(new_map);
        entry.view.is_custom_volume = true;
        entry.view.custom_config_text = Some(clean_text);
        Ok(format!(
            "Hot-reloaded custom volume on {} ({} included folder(s), {} exclude rule(s)) — no unmount needed.",
            mp_norm, inc_cnt, ex_cnt
        ))
    }

    /// Returns the plain-text `.nifsmap` config for an active custom volume mount, if any.
    pub fn get_custom_map_text(&self, mount_point: &str) -> Option<String> {
        let mp_norm = normalize_mount_point(mount_point);
        self.mounts
            .lock()
            .ok()
            .and_then(|g| g.get(&mp_norm).and_then(|e| e.vfs.custom_map_snapshot().map(|m| m.to_text())))
    }

    /// Registers an externally owned mount (such as the `NIFS` Windows Service's `Z:` mount
    /// or `nifs mount`) so the Web UI sees it, live write-placement switches apply immediately,
    /// live write deltas appear in O(1), and idle-aware background scans/scrubs track its I/O!
    pub fn register_external_mount(
        &self,
        mount_point: &str,
        volume_name: &str,
        read_only: bool,
        auto_sync: bool,
        vfs: Arc<PoolVfs>,
    ) {
        let mp_norm = normalize_mount_point(mount_point);
        let custom_text = vfs.custom_map_snapshot().map(|m| m.to_text());
        let view = ActiveMountView {
            mount_point: mp_norm.clone(),
            volume_name: volume_name.to_string(),
            read_only,
            auto_sync,
            managed_by_service: true,
            is_custom_volume: custom_text.is_some(),
            custom_config_text: custom_text,
        };
        if let Ok(mut guard) = self.mounts.lock() {
            guard.insert(
                mp_norm,
                ActiveMountEntry {
                    view,
                    vfs,
                    #[cfg(windows)]
                    mount: None,
                    #[cfg(target_os = "linux")]
                    mount: None,
                    worker: None,
                },
            );
        }
    }

    /// Hot-switches placement policy on all currently mounted volumes live (safe mid-copy!).
    pub fn set_placement_all(&self, policy: PlacementPolicy) {
        if let Ok(guard) = self.mounts.lock() {
            for entry in guard.values() {
                entry.vfs.set_placement(policy);
            }
        }
    }

    /// O(1) snapshot of live unsynced per-disk bytes & file counts across all active mounts.
    pub fn snapshot_live_deltas(&self) -> HashMap<i64, nifs_vfs::LiveDiskDelta> {
        let mut combined: HashMap<i64, nifs_vfs::LiveDiskDelta> = HashMap::new();
        if let Ok(guard) = self.mounts.lock() {
            for entry in guard.values() {
                for (did, d) in entry.vfs.journal().snapshot_live_deltas() {
                    let e = combined.entry(did).or_default();
                    e.created_files += d.created_files;
                    e.bytes_written = e.bytes_written.saturating_add(d.bytes_written);
                }
            }
        }
        combined
    }

    pub fn clear_live_deltas(&self) {
        if let Ok(guard) = self.mounts.lock() {
            for entry in guard.values() {
                entry.vfs.journal().clear_live_deltas();
            }
        }
    }

    /// Returns how many seconds `disk_id` has been read+write idle across all active mounts
    /// (or `u64::MAX` if no VFS I/O has occurred on it).
    pub fn disk_idle_secs(&self, disk_id: i64) -> u64 {
        let mut min_idle = u64::MAX;
        if let Ok(guard) = self.mounts.lock() {
            for entry in guard.values() {
                min_idle = min_idle.min(entry.vfs.journal().disk_idle_secs(disk_id));
            }
        }
        min_idle
    }

    /// Returns `(total_write_generation, latest_write_instant)` across all active VFS mounts.
    /// Reads never bump write generation or `last_write_at`.
    pub fn write_activity_snapshot(&self) -> (u64, Option<Instant>) {
        let mut total_gen = 0u64;
        let mut latest: Option<Instant> = None;
        if let Ok(guard) = self.mounts.lock() {
            for entry in guard.values() {
                let j = entry.vfs.journal();
                total_gen = total_gen.saturating_add(j.generation());
                if let Some(lw) = j.last_write_at() {
                    latest = Some(match latest {
                        Some(prev) => prev.max(lw),
                        None => lw,
                    });
                }
            }
        }
        (total_gen, latest)
    }

    #[cfg(windows)]
    pub fn mount(
        &self,
        db_path: &Path,
        mount_point: &str,
        volume_name: Option<&str>,
        custom_config_path: Option<&str>,
        read_only: bool,
        auto_sync: bool,
    ) -> Result<ActiveMountView, String> {
        let mp_norm = normalize_mount_point(mount_point);
        if mp_norm.is_empty() {
            return Err("Specify a Windows drive letter (e.g. Z:) or an empty folder path (e.g. C:\\mounts\\nifs).".into());
        }
        // If mounting into a directory path on Windows (not a drive letter like "Z:"), ensure
        // the directory is either non-existent (WinFsp creates it) or completely empty!
        let is_drive_letter = mp_norm.len() == 2 && mp_norm.ends_with(':');
        if !is_drive_letter {
            let p = Path::new(&mp_norm);
            if p.exists() {
                if !p.is_dir() {
                    return Err(format!("Mount target '{mp_norm}' exists and is not a folder."));
                }
                if std::fs::read_dir(p)
                    .map_err(|e| format!("Cannot read mount folder '{mp_norm}': {e}"))?
                    .next()
                    .is_some()
                {
                    return Err(format!(
                        "Mount folder '{mp_norm}' is not empty. WinFsp requires an empty folder (or a new folder path)."
                    ));
                }
                // WinFsp expects the directory mount point to NOT exist before mount() (it creates the reparse point itself)
                let _ = std::fs::remove_dir(p);
            } else if let Some(parent) = p.parent() {
                if !parent.exists() {
                    std::fs::create_dir_all(parent)
                        .map_err(|e| format!("Cannot create parent folder '{}': {e}", parent.display()))?;
                }
            }
        }
        {
            let guard = self.mounts.lock().map_err(|_| "mount lock poisoned".to_string())?;
            if guard.contains_key(&mp_norm) {
                return Err(format!("'{mp_norm}' is already mounted by NIFS"));
            }
        }

        let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
        let mut vcfg = if let Some(cfg_path) = custom_config_path.filter(|s| !s.trim().is_empty()) {
            let p = Path::new(cfg_path.trim());
            let map = nifs_vfs::CustomVolumeMap::from_file(p)
                .map_err(|e| format!("Failed to load custom volume config '{}': {e}", p.display()))?;
            let label = p
                .file_stem()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| "custom".to_string());
            let mut vc = VolumeConfig::whole_pool(format!("custom:{label}"), read_only);
            vc.placement = PlacementPolicy::from_str(&pool.config().default_placement);
            vc.custom_map = Some(map);
            vc
        } else {
            match volume_name {
                Some(n) if !n.is_empty() && n != "default" && n != "__custom__" => {
                    let rec = pool
                        .db()
                        .get_volume_by_name(n)
                        .map_err(|e| e.to_string())?
                        .ok_or_else(|| format!("unknown volume: {n}"))?;
                    VolumeConfig::from_record(&rec)
                }
                _ => {
                    let mut vc = VolumeConfig::whole_pool("default", false);
                    vc.placement = PlacementPolicy::from_str(&pool.config().default_placement);
                    vc
                }
            }
        };
        if read_only {
            vcfg.read_only = true;
        }

        let disks = pool.db().list_disks().map_err(|e| e.to_string())?;
        if disks.is_empty() {
            return Err("Add at least one disk to the pool before mounting a drive letter.".into());
        }

        let mut existing_parity: HashMap<i64, u64> = HashMap::new();
        for d in &disks {
            if let Ok(chunks) = pool.db().list_chunks_for_disk(d.disk_id) {
                let pbytes: u64 = chunks
                    .iter()
                    .filter(|c| c.kind == nifs_core::ChunkKind::Parity)
                    .map(|c| c.used_bytes)
                    .sum();
                existing_parity.insert(d.disk_id, pbytes);
            }
        }

        let journal = Arc::new(DirtyJournal::new());
        let vfs = Arc::new(
            PoolVfs::new(
                vcfg.clone(),
                disks,
                pool.config().excludes.clone(),
                Arc::clone(&journal),
            )
            .with_parity_reserve(
                pool.config().data_shards,
                pool.config().parity_shards,
                pool.config().chunk_size,
                existing_parity,
            ),
        );

        let mount =
            nifs_vfs::WinFspMount::mount(Arc::clone(&vfs), &mp_norm).map_err(|e| e.to_string())?;

        // Auto-sync is handled centrally by `spawn_auto_sync_scheduler` via `SyncJobManager`
        // (supporting On Inactivity, Daily, and Time Increment schemes with live UI progress,
        // HeavyIoGuard poller pausing, post-sync DB backups, and failure alerts).
        let _ = auto_sync;
        let worker: Option<BackgroundWorker> = None;

        let custom_text = vfs.custom_map_snapshot().map(|m| m.to_text());
        let view = ActiveMountView {
            mount_point: mp_norm.clone(),
            volume_name: vcfg.name,
            read_only: vcfg.read_only,
            auto_sync: worker.is_some(),
            managed_by_service: false,
            is_custom_volume: custom_text.is_some(),
            custom_config_text: custom_text,
        };

        let mut guard = self.mounts.lock().map_err(|_| "mount lock poisoned".to_string())?;
        guard.insert(
            mp_norm,
            ActiveMountEntry {
                view: view.clone(),
                vfs,
                mount: Some(mount),
                worker,
            },
        );
        Ok(view)
    }

    #[cfg(target_os = "linux")]
    pub fn mount(
        &self,
        db_path: &Path,
        mount_point: &str,
        volume_name: Option<&str>,
        custom_config_path: Option<&str>,
        read_only: bool,
        auto_sync: bool,
    ) -> Result<ActiveMountView, String> {
        let mp_norm = normalize_mount_point(mount_point);
        if mp_norm.is_empty() || !mp_norm.starts_with('/') {
            return Err("On Linux, please specify an absolute mount directory (e.g. /mnt/nifs).".into());
        }
        {
            let guard = self.mounts.lock().map_err(|_| "mount lock poisoned".to_string())?;
            if guard.contains_key(&mp_norm) {
                return Err(format!("'{mp_norm}' is already mounted"));
            }
        }

        let pool = NifsPool::open(db_path).map_err(|e| e.to_string())?;
        let mut vcfg = if let Some(cfg_path) = custom_config_path.filter(|s| !s.trim().is_empty()) {
            let p = Path::new(cfg_path.trim());
            let map = nifs_vfs::CustomVolumeMap::from_file(p)
                .map_err(|e| format!("Failed to load custom volume config '{}': {e}", p.display()))?;
            let label = p
                .file_stem()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| "custom".to_string());
            let mut vc = VolumeConfig::whole_pool(format!("custom:{label}"), read_only);
            vc.placement = PlacementPolicy::from_str(&pool.config().default_placement);
            vc.custom_map = Some(map);
            vc
        } else {
            match volume_name {
                Some(vname) if !vname.is_empty() && vname != "default" && vname != "__custom__" => {
                    let rec = pool
                        .db()
                        .get_volume_by_name(vname)
                        .map_err(|e| e.to_string())?
                        .ok_or_else(|| format!("unknown volume: {vname}"))?;
                    VolumeConfig::from_record(&rec)
                }
                _ => {
                    let mut v = VolumeConfig::whole_pool("default", false);
                    v.placement = PlacementPolicy::from_str(&pool.config().default_placement);
                    v
                }
            }
        };
        if read_only {
            vcfg.read_only = true;
        }

        let journal = Arc::new(DirtyJournal::new());
        let disks = pool.db().list_disks().map_err(|e| e.to_string())?;
        let mut existing_parity = HashMap::new();
        for d in &disks {
            if let Ok(chunks) = pool.db().list_chunks_for_disk(d.disk_id) {
                let p_bytes: u64 = chunks
                    .iter()
                    .filter(|c| c.kind == nifs_core::ChunkKind::Parity)
                    .map(|c| c.used_bytes)
                    .sum();
                existing_parity.insert(d.disk_id, p_bytes);
            }
        }
        let vfs = Arc::new(
            PoolVfs::new(
                vcfg.clone(),
                disks,
                pool.config().excludes.clone(),
                Arc::clone(&journal),
            )
            .with_parity_reserve(
                pool.config().data_shards,
                pool.config().parity_shards,
                pool.config().chunk_size,
                existing_parity,
            ),
        );

        let mount = nifs_vfs::FuseMount::mount(Arc::clone(&vfs), &mp_norm).map_err(|e| e.to_string())?;

        // Auto-sync is handled centrally by `spawn_auto_sync_scheduler` via `SyncJobManager`
        // (supporting On Inactivity, Daily, and Time Increment schemes with live UI progress,
        // HeavyIoGuard poller pausing, post-sync DB backups, and failure alerts).
        let _ = auto_sync;
        let worker: Option<BackgroundWorker> = None;

        let custom_text = vfs.custom_map_snapshot().map(|m| m.to_text());
        let view = ActiveMountView {
            mount_point: mp_norm.clone(),
            volume_name: vcfg.name,
            read_only: vcfg.read_only,
            auto_sync: worker.is_some(),
            managed_by_service: false,
            is_custom_volume: custom_text.is_some(),
            custom_config_text: custom_text,
        };

        let mut guard = self.mounts.lock().map_err(|_| "mount lock poisoned".to_string())?;
        guard.insert(
            mp_norm,
            ActiveMountEntry {
                view: view.clone(),
                vfs,
                mount: Some(mount),
                worker,
            },
        );
        Ok(view)
    }

    #[cfg(not(any(windows, target_os = "linux")))]
    pub fn mount(
        &self,
        _db_path: &Path,
        _mount_point: &str,
        _volume_name: Option<&str>,
        _custom_config_path: Option<&str>,
        _read_only: bool,
        _auto_sync: bool,
    ) -> Result<ActiveMountView, String> {
        Err("Live web-UI mounting is currently supported on Windows (WinFsp) and Linux (FUSE3).".into())
    }

    pub fn unmount(&self, mount_point: &str) -> Result<(), String> {
        let mp_norm = normalize_mount_point(mount_point);
        let entry = {
            let mut guard = self.mounts.lock().map_err(|_| "mount lock poisoned".to_string())?;
            if let Some(existing) = guard.get(&mp_norm) {
                if existing.view.managed_by_service {
                    let hint = if cfg!(windows) {
                        "Stop-Service NIFS"
                    } else {
                        "sudo systemctl stop nifs"
                    };
                    return Err(format!(
                        "'{mp_norm}' is managed by the NIFS system service — use `{hint}` to unmount it"
                    ));
                }
            }
            guard.remove(&mp_norm)
        };
        let Some(mut e) = entry else {
            return Err(format!("'{mp_norm}' is not currently mounted"));
        };
        #[cfg(any(windows, target_os = "linux"))]
        if let Some(mut m) = e.mount.take() {
            m.unmount();
        }
        if let Some(ref mut w) = e.worker {
            w.stop_and_join();
        }
        Ok(())
    }

    pub fn unmount_all(&self) {
        if let Ok(mut guard) = self.mounts.lock() {
            for (_, mut e) in guard.drain() {
                #[cfg(any(windows, target_os = "linux"))]
                if let Some(mut m) = e.mount.take() {
                    m.unmount();
                }
                if let Some(ref mut w) = e.worker {
                    w.stop_and_join();
                }
            }
        }
    }
}

impl Drop for MountManager {
    fn drop(&mut self) {
        self.unmount_all();
    }
}

fn normalize_mount_point(mp: &str) -> String {
    let trimmed = mp.trim();
    if trimmed.starts_with('/') {
        let s = trimmed.trim_end_matches('/');
        if s.is_empty() { "/".to_string() } else { s.to_string() }
    } else {
        let s = trimmed.trim_end_matches('\\');
        if s.len() == 1 && s.chars().next().unwrap().is_ascii_alphabetic() {
            format!("{}:", s.to_ascii_uppercase())
        } else if s.len() == 2 && s.ends_with(':') {
            s.to_ascii_uppercase()
        } else {
            s.to_string()
        }
    }
}

/// Detects if the current Windows process is running in an elevated Administrator interactive
/// session (not LocalSystem). Windows UAC hides per-session WinFsp drive letters mounted by an
/// elevated interactive user from standard (non-elevated) File Explorer.
pub fn is_elevated_non_system() -> bool {
    #[cfg(windows)]
    {
        let ps = r#"
            $id = [Security.Principal.WindowsIdentity]::GetCurrent()
            $pr = New-Object Security.Principal.WindowsPrincipal($id)
            $isAdmin = $pr.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
            $isSys = $id.IsSystem
            if ($isAdmin -and -not $isSys) { 'YES' } else { 'NO' }
        "#;
        if let Ok(out) = std::process::Command::new("powershell")
            .args(["-NoProfile", "-NonInteractive", "-Command", ps])
            .output()
        {
            return String::from_utf8_lossy(&out.stdout).trim() == "YES";
        }
    }
    false
}

/// Global lightweight standby-safe disk temperature cache (device_path_lower -> temp_c).
static LIVE_TEMPS: std::sync::OnceLock<Arc<Mutex<HashMap<String, i64>>>> = std::sync::OnceLock::new();

fn live_temp_map() -> &'static Arc<Mutex<HashMap<String, i64>>> {
    LIVE_TEMPS.get_or_init(|| Arc::new(Mutex::new(HashMap::new())))
}

/// Returns the latest cached live temperature (°C) for `device_path`, if available.
pub fn get_live_disk_temp(device_path: &str) -> Option<i64> {
    let key = device_path.trim().to_ascii_lowercase();
    live_temp_map().lock().ok().and_then(|m| m.get(&key).copied())
}

/// Global counter of active heavy array-wide I/O jobs (parity sync, scrub, disk recovery).
/// While > 0, background `TempPoller` and `SMARTPoller` pause completely so non-queued
/// ATA/SCSI pass-through IOCTLs are NEVER sent to SATA drives on a SAS HBA during sustained
/// parity writes (preventing NCQ queue-drain timeouts and `{Drive Not Ready}` bus drops!).
static ACTIVE_HEAVY_IO_JOBS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

struct HeavyIoGuard;

impl HeavyIoGuard {
    fn enter() -> Self {
        ACTIVE_HEAVY_IO_JOBS.fetch_add(1, Ordering::SeqCst);
        Self
    }
}

impl Drop for HeavyIoGuard {
    fn drop(&mut self) {
        ACTIVE_HEAVY_IO_JOBS.fetch_sub(1, Ordering::SeqCst);
    }
}

fn is_heavy_io_active() -> bool {
    ACTIVE_HEAVY_IO_JOBS.load(Ordering::SeqCst) > 0
}

/// Starts a single lightweight background thread (idempotent) that refreshes live disk
/// temperatures every 5 minutes when the array is NOT running a parity sync/scrub/recovery:
/// - Windows: single bulk CIM query of `MSFT_StorageReliabilityCounter` (driver-cached temps)
/// - Linux: instant `/sys/class/hwmon/hwmon*/temp1_input` (`drivetemp` kernel module)
pub fn ensure_temp_poller_started() {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        let map = Arc::clone(live_temp_map());
        thread::spawn(move || loop {
            if !is_heavy_io_active() {
                let fresh = poll_all_awake_disk_temps();
                if !fresh.is_empty() {
                    if let Ok(mut guard) = map.lock() {
                        for (k, v) in fresh {
                            guard.insert(k, v);
                        }
                    }
                }
            }
            thread::sleep(Duration::from_secs(300));
        });
    });
}

/// Starts a single staggered, standby-safe background SMART health poller (idempotent):
/// - Waits 15s after startup for device paths to settle, then polls active disks staggered
///   3 seconds apart (38 disks finish in ~2 minutes without spiking all drives at once).
/// - Pauses automatically whenever a parity sync, scrub, or recovery is active (preventing
///   ATA/SCSI pass-through IOCTLs from draining SAS/SATA NCQ queues mid-write).
/// - Uses `smartctl -n standby` so sleeping HDDs are NEVER woken up.
/// - Repeats every 4 hours when idle.
pub fn ensure_smart_poller_started(db_path: PathBuf) {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        thread::spawn(move || {
            thread::sleep(Duration::from_secs(15));
            loop {
                if !is_heavy_io_active() {
                    run_staggered_smart_pass(&db_path);
                }
                thread::sleep(Duration::from_secs(4 * 3600));
            }
        });
    });
}

fn run_staggered_smart_pass(db_path: &Path) {
    let Ok(pool) = NifsPool::open(db_path) else {
        return;
    };
    let Ok(disks) = pool.db().list_disks() else {
        return;
    };
    let policy = ScannerPolicy::default();
    for disk in disks {
        // Immediately yield if a parity sync/scrub/recovery started mid-pass!
        if is_heavy_io_active() {
            return;
        }
        if disk.state == nifs_core::DiskState::Offline || disk.state == nifs_core::DiskState::Retired {
            continue;
        }
        let health_rec = pool.db().get_disk_health(disk.disk_id).ok().flatten();
        let dev_path = health_rec
            .as_ref()
            .and_then(|h| h.device_path.clone())
            .filter(|s| !s.trim().is_empty());

        let mut recorded = false;
        let mut in_standby = false;
        if let Some(ref dev) = dev_path {
            match nifs_core::poll_smartctl_if_awake(dev) {
                Ok(Some(sr)) => {
                    if sr.health != nifs_core::SmartHealth::Unavailable {
                        recorded = true;
                        let _ = evaluate_smart_with_history(pool.db(), &disk, &sr, &policy);
                    }
                }
                Ok(None) => {
                    in_standby = true;
                }
                Err(_) => {}
            }
        }
        if !recorded && !in_standby {
            // Fast single-disk CIM fallback on Windows (only records if telemetry is available)
            let det = query_disk_details(&disk, health_rec.as_ref());
            if det.smart_health != "UNKNOWN" {
                let now_ts = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|t| t.as_secs() as i64)
                    .unwrap_or(0);
                let _ = pool.db().upsert_smart_health(
                    disk.disk_id,
                    &det.smart_health,
                    det.temperature_c,
                    det.power_on_hours,
                    det.reallocated_sectors,
                    det.pending_sectors,
                    det.offline_uncorrectable,
                    now_ts,
                );
            }
        }
        // Stagger 3s between disks so 38 drives finish in ~2 min without hammering the HBA
        thread::sleep(Duration::from_secs(3));
    }
}

fn poll_all_awake_disk_temps() -> HashMap<String, i64> {
    let mut out = HashMap::new();
    #[cfg(windows)]
    {
        let ps = r#"
            Get-CimInstance -Namespace root\Microsoft\Windows\Storage -ClassName MSFT_StorageReliabilityCounter -ErrorAction SilentlyContinue |
            Where-Object { $null -ne $_.Temperature -and $_.Temperature -gt 0 -and $_.Temperature -lt 100 } |
            ForEach-Object { [PSCustomObject]@{ Id = "$($_.DeviceId)"; T = [int64]$_.Temperature } } |
            ConvertTo-Json -Compress
        "#;
        if let Ok(res) = std::process::Command::new("powershell")
            .args(["-NoProfile", "-NonInteractive", "-Command", ps])
            .output()
        {
            let raw = String::from_utf8_lossy(&res.stdout);
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(raw.trim()) {
                let items = match val {
                    serde_json::Value::Array(a) => a,
                    obj @ serde_json::Value::Object(_) => vec![obj],
                    _ => Vec::new(),
                };
                for item in items {
                    if let (Some(id), Some(t)) = (
                        item.get("Id").and_then(|x| x.as_str()),
                        item.get("T").and_then(|x| x.as_i64()),
                    ) {
                        if t > 0 && t < 100 {
                            out.insert(format!(r"\\.\physicaldrive{}", id.trim()), t);
                        }
                    }
                }
            }
        }
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(hwmons) = std::fs::read_dir("/sys/class/hwmon") {
            for entry in hwmons.flatten() {
                let hp = entry.path();
                let name = std::fs::read_to_string(hp.join("name")).unwrap_or_default();
                if !name.trim().eq_ignore_ascii_case("drivetemp") {
                    continue;
                }
                let Ok(raw_temp) = std::fs::read_to_string(hp.join("temp1_input")) else {
                    continue;
                };
                let Ok(millic) = raw_temp.trim().parse::<i64>() else {
                    continue;
                };
                let temp_c = millic / 1000;
                if temp_c <= 0 || temp_c >= 100 {
                    continue;
                }
                if let Ok(blocks) = std::fs::read_dir(hp.join("device/block")) {
                    for b in blocks.flatten() {
                        let dev_name = b.file_name().to_string_lossy().to_ascii_lowercase();
                        out.insert(format!("/dev/{dev_name}"), temp_c);
                    }
                }
            }
        }
    }
    out
}

/// Lists unused Windows drive letters (D:..Z:) suitable for mounting a NIFS volume.
pub fn available_drive_letters() -> Vec<String> {
    #[cfg(windows)]
    {
        let mut out = Vec::new();
        for ch in ('D'..='Z').rev() {
            let root = format!("{ch}:\\");
            if !Path::new(&root).exists() {
                out.push(format!("{ch}:"));
            }
        }
        out
    }
    #[cfg(not(windows))]
    {
        Vec::new()
    }
}

/// Discovers mounted physical volumes (both drive letters AND NTFS directory mount points
/// such as `C:\array\Disk1\`) on the host OS so users can pick them in the Web UI.
pub fn discover_system_disks(existing_mount_paths: &[String]) -> Vec<DiscoveredDisk> {
    let existing_lower: Vec<String> = existing_mount_paths
        .iter()
        .map(|s| s.trim_end_matches('\\').to_ascii_lowercase())
        .collect();

    #[cfg(windows)]
    {
        discover_windows_volumes(&existing_lower)
    }
    #[cfg(target_os = "linux")]
    {
        discover_linux_volumes(&existing_lower)
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = existing_lower;
        Vec::new()
    }
}

#[cfg(target_os = "linux")]
fn discover_linux_volumes(existing_lower: &[String]) -> Vec<DiscoveredDisk> {
    use std::process::Command;

    let Ok(output) = Command::new("lsblk")
        .args(["-J", "-b", "-o", "NAME,PKNAME,MOUNTPOINT,LABEL,FSTYPE,SIZE,FSAVAIL"])
        .output()
    else {
        return Vec::new();
    };
    let raw = String::from_utf8_lossy(&output.stdout);
    let Ok(root) = serde_json::from_str::<serde_json::Value>(raw.trim()) else {
        return Vec::new();
    };

    let mut out = Vec::new();
    fn visit(node: &serde_json::Value, parent_dev: Option<&str>, existing_lower: &[String], out: &mut Vec<DiscoveredDisk>) {
        let name = node.get("name").and_then(|x| x.as_str()).unwrap_or("");
        let pkname = node.get("pkname").and_then(|x| x.as_str());
        let this_dev = if !name.is_empty() {
            Some(format!("/dev/{}", pkname.unwrap_or(name)))
        } else {
            parent_dev.map(str::to_string)
        };
        let fstype = node.get("fstype").and_then(|x| x.as_str()).unwrap_or("");
        let mp = node.get("mountpoint").and_then(|x| x.as_str()).unwrap_or("");

        let skip_fs = matches!(fstype, "" | "squashfs" | "tmpfs" | "devtmpfs" | "swap" | "vfat");
        let skip_mp = mp.is_empty()
            || mp.starts_with("/boot")
            || mp.starts_with("/snap")
            || mp.starts_with("/sys")
            || mp.starts_with("/proc")
            || mp.starts_with("/dev")
            || mp.starts_with("/run");

        if !skip_fs && !skip_mp {
            let label = node.get("label").and_then(|x| x.as_str()).unwrap_or("").to_string();
            let cap = node.get("size").and_then(|x| x.as_u64()).unwrap_or(0);
            let free = node
                .get("fsavail")
                .and_then(|x| x.as_u64())
                .or_else(|| query_fs_space(Path::new(mp)).ok().map(|s| s.available_bytes))
                .unwrap_or(0);
            let is_system = mp == "/";
            let already = existing_lower
                .iter()
                .any(|e| e == &mp.trim_end_matches('/').to_ascii_lowercase());
            let friendly = if !label.is_empty() {
                label.clone()
            } else {
                Path::new(mp)
                    .file_name()
                    .map(|s| s.to_string_lossy().to_string())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| name.to_string())
            };
            out.push(DiscoveredDisk {
                name: friendly,
                mount_path: mp.to_string(),
                label,
                file_system: fstype.to_string(),
                total_bytes: cap,
                free_bytes: free,
                device_path: this_dev.clone(),
                has_pool_part: false,
                is_system_drive: is_system,
                already_in_pool: already,
            });
        }

        if let Some(children) = node.get("children").and_then(|x| x.as_array()) {
            for ch in children {
                visit(ch, this_dev.as_deref(), existing_lower, out);
            }
        }
    }

    if let Some(arr) = root.get("blockdevices").and_then(|x| x.as_array()) {
        for dev in arr {
            visit(dev, None, existing_lower, &mut out);
        }
    }
    out
}

#[cfg(windows)]
fn discover_windows_volumes(existing_lower: &[String]) -> Vec<DiscoveredDisk> {
    use std::process::Command;

    let ps_script = r#"
        $devMap = @{}
        Get-Partition -ErrorAction SilentlyContinue | Where-Object { $_.AccessPaths } | ForEach-Object {
            $dn = $_.DiskNumber
            foreach ($ap in $_.AccessPaths) {
                if ($ap -and ($ap -notlike '\\?\*')) {
                    $key = $ap.TrimEnd('\').ToLowerInvariant()
                    $devMap[$key] = "\\.\PhysicalDrive$dn"
                }
            }
        }
        $vols = Get-CimInstance Win32_Volume | Where-Object {
            $_.Name -and $_.Capacity -gt 0 -and $_.DriveType -in @(2,3) -and ($_.Name -notlike '\\?\*')
        } | Sort-Object Name | ForEach-Object {
            $k = $_.Name.TrimEnd('\').ToLowerInvariant()
            [PSCustomObject]@{
                Name       = $_.Name
                Label      = if ($_.Label) { $_.Label } else { '' }
                FileSystem = if ($_.FileSystem) { $_.FileSystem } else { '' }
                Capacity   = [int64]$_.Capacity
                FreeSpace  = [int64]$_.FreeSpace
                DevicePath = if ($devMap.ContainsKey($k)) { $devMap[$k] } else { $null }
            }
        }
        $vols | ConvertTo-Json -Compress
    "#;

    let Ok(output) = Command::new("powershell")
        .args(["-NoProfile", "-NonInteractive", "-Command", ps_script])
        .output()
    else {
        return Vec::new();
    };

    let raw = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if raw.is_empty() {
        return Vec::new();
    }

    let parsed: Vec<serde_json::Value> = match serde_json::from_str::<serde_json::Value>(&raw) {
        Ok(serde_json::Value::Array(arr)) => arr,
        Ok(obj @ serde_json::Value::Object(_)) => vec![obj],
        _ => return Vec::new(),
    };

    let mut out = Vec::new();
    for v in parsed {
        let mount_raw = v.get("Name").and_then(|x| x.as_str()).unwrap_or("").to_string();
        if mount_raw.is_empty() {
            continue;
        }
        let mount_clean = if mount_raw.len() == 3 && mount_raw.ends_with(":\\") {
            mount_raw.clone()
        } else {
            mount_raw.trim_end_matches('\\').to_string()
        };
        let label = v.get("Label").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let fs = v.get("FileSystem").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let cap = v.get("Capacity").and_then(|x| x.as_u64()).unwrap_or(0);
        let free = v.get("FreeSpace").and_then(|x| x.as_u64()).unwrap_or(0);
        let device_path = v
            .get("DevicePath")
            .and_then(|x| x.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let is_system = mount_clean.eq_ignore_ascii_case("C:\\")
            || mount_clean.eq_ignore_ascii_case("C:");
        let already = existing_lower
            .iter()
            .any(|e| e == &mount_clean.trim_end_matches('\\').to_ascii_lowercase());

        // Check top-level for PoolPart.* (fast, non-recursive)
        let has_pool_part = std::fs::read_dir(&mount_raw)
            .ok()
            .map(|rd| {
                rd.flatten()
                    .any(|e| e.file_name().to_string_lossy().starts_with("PoolPart."))
            })
            .unwrap_or(false);

        let suggested_name = if !label.is_empty() {
            label.clone()
        } else if mount_clean.len() <= 3 {
            format!("Disk_{}", mount_clean.chars().next().unwrap_or('X'))
        } else {
            Path::new(&mount_clean)
                .file_name()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| mount_clean.clone())
        };

        out.push(DiscoveredDisk {
            name: suggested_name,
            mount_path: mount_clean,
            label,
            file_system: fs,
            total_bytes: cap,
            free_bytes: free,
            device_path,
            has_pool_part,
            is_system_drive: is_system,
            already_in_pool: already,
        });
    }
    out
}

/// Resolves the physical OS device path (e.g. `\\.\PhysicalDrive1`) for a given mount path
/// or folder path on Windows by matching the longest partition AccessPath prefix.
pub fn resolve_device_path_for_mount(mount_path: &Path) -> Option<String> {
    let target = mount_path
        .to_string_lossy()
        .trim_end_matches('\\')
        .to_ascii_lowercase();
    let vols = discover_system_disks(&[]);
    vols.into_iter()
        .filter_map(|d| {
            let mp = d.mount_path.trim_end_matches('\\').to_ascii_lowercase();
            let dev = d.device_path?;
            if target == mp || target.starts_with(&format!("{mp}\\")) {
                Some((mp.len(), dev))
            } else {
                None
            }
        })
        .max_by_key(|(len, _)| *len)
        .map(|(_, dev)| dev)
}

/// Re-resolves the live OS physical device path (`\\.\PhysicalDriveN` on Windows) for every
/// mounted pool disk in a single OS query and updates `disk_health.device_path` whenever
/// Windows renumbers drives after a reboot or USB hot-plug.
pub fn refresh_all_disk_device_paths(db_path: &Path) -> usize {
    if !db_path.exists() {
        return 0;
    }
    let Ok(pool) = NifsPool::open(db_path) else {
        return 0;
    };
    let Ok(disks) = pool.db().list_disks() else {
        return 0;
    };
    let discovered = discover_system_disks(&[]);
    let mut updated = 0usize;

    for disk in disks {
        if disk.state == DiskState::Retired || !disk.mount_path.exists() {
            continue;
        }
        let target = disk
            .mount_path
            .to_string_lossy()
            .trim_end_matches('\\')
            .to_lowercase();
        let live_dev = discovered
            .iter()
            .filter_map(|d| {
                let mp = d.mount_path.trim_end_matches('\\').to_lowercase();
                let dev = d.device_path.as_ref()?;
                if target == mp || target.starts_with(&format!("{mp}\\")) {
                    Some((mp.len(), dev.clone()))
                } else {
                    None
                }
            })
            .max_by_key(|(len, _)| *len)
            .map(|(_, dev)| dev);

        let Some(live_dev) = live_dev else {
            continue;
        };
        let old_dev = pool
            .db()
            .get_disk_health(disk.disk_id)
            .ok()
            .flatten()
            .and_then(|h| h.device_path);
        if old_dev.as_deref() != Some(live_dev.as_str()) {
            if pool.set_disk_device(&disk.name, &live_dev).is_ok() {
                pool.log_event(
                    "INFO",
                    "DISK",
                    &format!(
                        "Updated physical device path for '{}': {} -> {}",
                        disk.name,
                        old_dev.as_deref().unwrap_or("(none)"),
                        live_dev
                    ),
                );
                updated += 1;
            }
        }
    }
    updated
}

/// Rich StableBit-Scanner-style hardware & SMART details for a single physical disk.
#[derive(Debug, Clone, Serialize)]
pub struct DiskDetailsView {
    pub name: String,
    pub mount_path: String,
    pub device_path: Option<String>,
    pub size_bytes: u64,
    pub model: Option<String>,
    pub serial_number: Option<String>,
    pub firmware_version: Option<String>,
    pub media_type: Option<String>,
    pub bus_type: Option<String>,
    pub partition_style: Option<String>,
    pub physical_sector_size: Option<u64>,
    pub logical_sector_size: Option<u64>,
    pub rotation_rate: Option<u64>,
    pub health_status: Option<String>,
    pub smart_health: String,
    pub smart_passed: Option<bool>,
    pub temperature_c: Option<i64>,
    pub power_on_hours: Option<u64>,
    pub wear_pct: Option<u64>,
    pub reallocated_sectors: u64,
    pub pending_sectors: u64,
    pub offline_uncorrectable: u64,
    pub reported_uncorrectable: u64,
    pub nvme_media_errors: u64,
    pub surface_bad_sectors: u64,
    pub last_surface_scan_at: Option<i64>,
    pub smart_reasons: Vec<String>,
    pub smart_attributes: Vec<nifs_core::SmartAttribute>,
}

pub fn query_disk_details(disk: &DiskRecord, health: Option<&DiskHealthRecord>) -> DiskDetailsView {
    // Use cached device_path directly when already populated (avoids spawning a full PowerShell
    // volume-lookup subprocess on every Details click); only resolve if not yet known.
    let dev_path = health
        .and_then(|h| h.device_path.clone())
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            if disk.mount_path.exists() {
                resolve_device_path_for_mount(&disk.mount_path)
            } else {
                None
            }
        });

    let live_temp = dev_path.as_deref().and_then(get_live_disk_temp);

    let mut view = DiskDetailsView {
        name: disk.name.clone(),
        mount_path: disk.mount_path.display().to_string(),
        device_path: dev_path.clone(),
        size_bytes: query_fs_space(&disk.mount_path)
            .map(|s| s.total_bytes)
            .unwrap_or(disk.capacity_bytes),
        model: None,
        serial_number: None,
        firmware_version: None,
        media_type: None,
        bus_type: None,
        partition_style: None,
        physical_sector_size: None,
        logical_sector_size: None,
        rotation_rate: None,
        health_status: None,
        smart_health: health
            .map(|h| h.smart_health.clone())
            .unwrap_or_else(|| "UNKNOWN".to_string()),
        smart_passed: None,
        temperature_c: live_temp.or_else(|| health.and_then(|h| h.temperature_c)),
        power_on_hours: health.and_then(|h| h.power_on_hours),
        wear_pct: None,
        reallocated_sectors: health.map(|h| h.reallocated_sectors).unwrap_or(0),
        pending_sectors: health.map(|h| h.pending_sectors).unwrap_or(0),
        offline_uncorrectable: health.map(|h| h.offline_uncorrectable).unwrap_or(0),
        reported_uncorrectable: 0,
        nvme_media_errors: 0,
        surface_bad_sectors: health.map(|h| h.surface_bad_sectors).unwrap_or(0),
        last_surface_scan_at: health.and_then(|h| h.last_surface_scan_at),
        smart_reasons: Vec::new(),
        smart_attributes: Vec::new(),
    };

    // 1. Fast single-disk Windows CIM query (filters by DeviceId instead of enumerating all 36+ disks!)
    #[cfg(windows)]
    if let Some(ref dp) = dev_path {
        if let Some(num_str) = dp.to_ascii_lowercase().strip_prefix(r"\\.\physicaldrive") {
            if let Ok(disk_num) = num_str.parse::<u32>() {
                let ps = format!(
                    r#"
                    $d = Get-CimInstance -Namespace root\Microsoft\Windows\Storage -ClassName MSFT_Disk -Filter "Number={disk_num}" -ErrorAction SilentlyContinue | Select-Object -First 1
                    $p = Get-CimInstance -Namespace root\Microsoft\Windows\Storage -ClassName MSFT_PhysicalDisk -Filter "DeviceId='{disk_num}'" -ErrorAction SilentlyContinue | Select-Object -First 1
                    $rc = Get-CimInstance -Namespace root\Microsoft\Windows\Storage -ClassName MSFT_StorageReliabilityCounter -Filter "DeviceId='{disk_num}'" -ErrorAction SilentlyContinue | Select-Object -First 1
                    [PSCustomObject]@{{
                        Model         = if ($p -and $p.Model) {{ $p.Model }} elseif ($d) {{ $d.Model }} else {{ $null }}
                        Serial        = if ($p -and $p.SerialNumber) {{ $p.SerialNumber.Trim() }} elseif ($d -and $d.SerialNumber) {{ $d.SerialNumber.Trim() }} else {{ $null }}
                        Firmware      = if ($p) {{ $p.FirmwareVersion }} else {{ $null }}
                        MediaType     = if ($p) {{ "$($p.MediaType)" }} else {{ $null }}
                        BusType       = if ($p) {{ "$($p.BusType)" }} elseif ($d) {{ "$($d.BusType)" }} else {{ $null }}
                        PartitionStyle= if ($d) {{ "$($d.PartitionStyle)" }} else {{ $null }}
                        PhysSector    = if ($d) {{ [int64]$d.PhysicalSectorSize }} else {{ $null }}
                        LogSector     = if ($d) {{ [int64]$d.LogicalSectorSize }} else {{ $null }}
                        Size          = if ($d) {{ [int64]$d.Size }} else {{ $null }}
                        Spindle       = if ($p -and $p.SpindleSpeed) {{ [int64]$p.SpindleSpeed }} else {{ $null }}
                        Health        = if ($p) {{ "$($p.HealthStatus)" }} elseif ($d) {{ "$($d.HealthStatus)" }} else {{ $null }}
                        Temp          = if ($rc -and $null -ne $rc.Temperature) {{ [int64]$rc.Temperature }} else {{ $null }}
                        Poh           = if ($rc -and $null -ne $rc.PowerOnHours) {{ [int64]$rc.PowerOnHours }} else {{ $null }}
                        Wear          = if ($rc -and $null -ne $rc.Wear) {{ [int64]$rc.Wear }} else {{ $null }}
                        ReadErrUnc    = if ($rc -and $null -ne $rc.ReadErrorsUncorrected) {{ [int64]$rc.ReadErrorsUncorrected }} else {{ $null }}
                    }} | ConvertTo-Json -Compress
                    "#
                );
                if let Ok(out) = std::process::Command::new("powershell")
                    .args(["-NoProfile", "-NonInteractive", "-Command", &ps])
                    .output()
                {
                    let raw = String::from_utf8_lossy(&out.stdout);
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(raw.trim()) {
                        view.model = v.get("Model").and_then(|x| x.as_str()).map(str::to_string);
                        view.serial_number = v.get("Serial").and_then(|x| x.as_str()).map(str::to_string);
                        view.firmware_version = v.get("Firmware").and_then(|x| x.as_str()).map(str::to_string);
                        view.media_type = v.get("MediaType").and_then(|x| x.as_str()).map(str::to_string);
                        view.bus_type = v.get("BusType").and_then(|x| x.as_str()).map(str::to_string);
                        view.partition_style = v.get("PartitionStyle").and_then(|x| x.as_str()).map(str::to_string);
                        view.physical_sector_size = v.get("PhysSector").and_then(|x| x.as_u64());
                        view.logical_sector_size = v.get("LogSector").and_then(|x| x.as_u64());
                        if let Some(sz) = v.get("Size").and_then(|x| x.as_u64()) {
                            if sz > 0 {
                                view.size_bytes = sz;
                            }
                        }
                        view.rotation_rate = v.get("Spindle").and_then(|x| x.as_u64());
                        view.health_status = v.get("Health").and_then(|x| x.as_str()).map(str::to_string);

                        // Apply native Windows StorageReliabilityCounter telemetry if available (requires Admin/Service)
                        let got_rc = v.get("Temp").and_then(|x| x.as_i64()).is_some()
                            || v.get("Poh").and_then(|x| x.as_u64()).is_some()
                            || v.get("Wear").and_then(|x| x.as_u64()).is_some();
                        if let Some(t) = v.get("Temp").and_then(|x| x.as_i64()) {
                            if t > 0 {
                                view.temperature_c = Some(t);
                            }
                        }
                        if let Some(poh) = v.get("Poh").and_then(|x| x.as_u64()) {
                            view.power_on_hours = Some(poh);
                        }
                        if let Some(w) = v.get("Wear").and_then(|x| x.as_u64()) {
                            view.wear_pct = Some(w);
                        }
                        if let Some(ru) = v.get("ReadErrUnc").and_then(|x| x.as_u64()) {
                            view.reported_uncorrectable = ru;
                        }
                        if got_rc && view.smart_health == "UNKNOWN" {
                            view.smart_health = match view.health_status.as_deref() {
                                Some("Healthy") => "HEALTHY".to_string(),
                                Some("Warning") => "WARNING".to_string(),
                                Some("Unhealthy") => "CRITICAL".to_string(),
                                _ => "HEALTHY".to_string(),
                            };
                            view.smart_passed = Some(view.smart_health != "CRITICAL");
                        }
                    }
                }
            }
        }
    }

    // 2. Enrich with live smartctl --json if smartmontools is installed (standby-safe: never wakes sleeping HDDs)
    let mut smartctl_ok = false;
    if let Some(ref dp) = dev_path {
        match nifs_core::poll_smartctl_if_awake(dp) {
            Ok(Some(sr)) => {
                if sr.health != nifs_core::SmartHealth::Unavailable {
                    smartctl_ok = true;
                }
                if sr.model.is_some() {
                    view.model = sr.model;
                }
                if sr.serial.is_some() {
                    view.serial_number = sr.serial;
                }
                if sr.firmware_version.is_some() {
                    view.firmware_version = sr.firmware_version;
                }
                if sr.rotation_rate.is_some() {
                    view.rotation_rate = sr.rotation_rate;
                }
                if smartctl_ok {
                    view.smart_health = sr.health.as_str().to_string();
                    view.smart_passed = sr.smart_passed;
                    view.temperature_c = sr.temperature_c.or(view.temperature_c);
                    view.power_on_hours = sr.power_on_hours.or(view.power_on_hours);
                    view.wear_pct = sr.wear_pct.or(view.wear_pct);
                    view.reallocated_sectors = sr.reallocated_sectors;
                    view.pending_sectors = sr.pending_sectors;
                    view.offline_uncorrectable = sr.offline_uncorrectable;
                    view.reported_uncorrectable = sr.reported_uncorrectable;
                    view.nvme_media_errors = sr.nvme_media_errors;
                    view.smart_reasons = sr.reasons;
                    view.smart_attributes = sr.attributes;
                }
            }
            Ok(None) => {
                view.smart_reasons.push(
                    "Drive is currently in STANDBY (spun down) — showing cached health without waking it."
                        .to_string(),
                );
            }
            Err(_) => {}
        }
    }

    if !smartctl_ok && view.smart_health == "UNKNOWN" {
        view.smart_reasons.push(
            "Run NIFS as Administrator / Windows Service (or install smartmontools) to read live SMART counters."
                .to_string(),
        );
    }

    view
}

/// Returns true if the physical disk is detected as an SSD (so routine 30-day surface scans
/// can be skipped by default; SSDs rely on SMART/Wear monitoring + BLAKE3 data scrubbing).
fn is_ssd_disk(dev_path: Option<&str>) -> bool {
    #[cfg(target_os = "linux")]
    if let Some(dp) = dev_path {
        if let Some(base) = dp.strip_prefix("/dev/") {
            let sys_path = format!("/sys/block/{base}/queue/rotational");
            if let Ok(raw) = std::fs::read_to_string(&sys_path) {
                if raw.trim() == "0" {
                    return true;
                }
            }
        }
    }
    #[cfg(windows)]
    if let Some(dp) = dev_path {
        if let Some(num_str) = dp.to_ascii_lowercase().strip_prefix(r"\\.\physicaldrive") {
            if let Ok(disk_num) = num_str.parse::<u32>() {
                let ps = format!(
                    "(Get-PhysicalDisk -ErrorAction SilentlyContinue | Where-Object {{ $_.DeviceId -eq '{disk_num}' }} | Select-Object -First 1).MediaType"
                );
                if let Ok(out) = std::process::Command::new("powershell")
                    .args(["-NoProfile", "-NonInteractive", "-Command", &ps])
                    .output()
                {
                    let s = String::from_utf8_lossy(&out.stdout).trim().to_ascii_uppercase();
                    return s == "SSD";
                }
            }
        }
    }
    let _ = dev_path;
    false
}

/// Live progress snapshot for an active background surface/SMART scan job.
#[derive(Debug, Clone, Serialize)]
pub struct ScanProgressView {
    pub running: bool,
    pub cancelled: bool,
    pub current_disk: String,
    pub disk_index: usize,
    pub total_disks: usize,
    pub bytes_scanned: u64,
    pub total_bytes_est: u64,
    pub percent: f64,
    pub bytes_per_sec: u64,
    pub current_bytes_per_sec: u64,
    pub eta_secs: Option<u64>,
    pub bad_sectors_found: u64,
    pub status_message: String,
}

#[derive(Default)]
pub struct ScanJobManager {
    state: Arc<Mutex<Option<ScanProgressView>>>,
    cancel_flag: Arc<AtomicBool>,
}

impl ScanJobManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn progress(&self) -> Option<ScanProgressView> {
        self.state.lock().ok().and_then(|g| g.clone())
    }

    pub fn cancel(&self) -> bool {
        if let Ok(mut g) = self.state.lock() {
            if let Some(ref mut st) = *g {
                if st.running {
                    self.cancel_flag.store(true, Ordering::SeqCst);
                    st.cancelled = true;
                    st.status_message = "Cancelling scan...".to_string();
                    return true;
                }
            }
        }
        false
    }

    pub fn start(
        &self,
        db_path: PathBuf,
        mounts: Arc<MountManager>,
        force_surface: bool,
        auto_evacuate: bool,
    ) -> Result<String, String> {
        {
            let guard = self.state.lock().map_err(|_| "scan lock poisoned".to_string())?;
            if let Some(ref st) = *guard {
                if st.running {
                    return Err("A scan is already in progress.".to_string());
                }
            }
        }

        self.cancel_flag.store(false, Ordering::SeqCst);
        let cancel_bg = Arc::clone(&self.cancel_flag);
        let state_bg = Arc::clone(&self.state);

        let pool = NifsPool::open(&db_path).map_err(|e| e.to_string())?;
        let active_disks: Vec<DiskRecord> = pool
            .db()
            .list_disks()
            .map_err(|e| e.to_string())?
            .into_iter()
            .filter(|d| d.state == DiskState::Active)
            .collect();
        let total_disks = active_disks.len();
        if total_disks == 0 {
            return Err("No ACTIVE disks in pool to scan.".to_string());
        }

        {
            let mut g = self.state.lock().map_err(|_| "scan lock poisoned".to_string())?;
            *g = Some(ScanProgressView {
                running: true,
                cancelled: false,
                current_disk: active_disks[0].name.clone(),
                disk_index: 1,
                total_disks,
                bytes_scanned: 0,
                total_bytes_est: 0,
                percent: 0.0,
                bytes_per_sec: 0,
                current_bytes_per_sec: 0,
                eta_secs: None,
                bad_sectors_found: 0,
                status_message: format!("Starting scan on {} active disk(s)...", total_disks),
            });
        }

        thread::spawn(move || {
            // Re-resolve live \\.\PhysicalDriveN mappings before SMART & surface scans so
            // reboot/hot-plug renumbering never scans or polls the wrong physical drive.
            let _ = refresh_all_disk_device_paths(&db_path);
            let Ok(pool) = NifsPool::open(&db_path) else {
                if let Ok(mut g) = state_bg.lock() {
                    *g = None;
                }
                return;
            };
            let policy = ScannerPolicy {
                surface_scan_interval_secs: (pool.config().surface_scan_interval_days as i64) * 86_400,
                auto_evacuate_on_critical: auto_evacuate,
                ..Default::default()
            };
            let idle_threshold_secs = (pool.config().disk_idle_minutes as u64) * 60;
            pool.log_event(
                "INFO",
                "SCAN",
                &format!(
                    "Background disk health scanner started across {} active disk(s) (interval={}d, idle_wait={}m, max_concurrent={}).",
                    total_disks,
                    pool.config().surface_scan_interval_days,
                    pool.config().disk_idle_minutes,
                    pool.config().max_concurrent_surface_scans
                ),
            );

            let now_unix = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);

            for (idx, disk) in active_disks.iter().enumerate() {
                if cancel_bg.load(Ordering::Relaxed) {
                    break;
                }

                let health_rec = pool.db().get_disk_health(disk.disk_id).ok().flatten();
                let dev_path = health_rec.as_ref().and_then(|h| h.device_path.clone());
                let last_scan = health_rec.as_ref().and_then(|h| h.last_surface_scan_at).unwrap_or(0);
                let scan_due = force_surface || (now_unix - last_scan >= policy.surface_scan_interval_secs);

                // Estimate bytes to scan on this disk (used bytes for file-surface, or capacity for raw)
                let est_bytes = query_fs_space(&disk.mount_path)
                    .map(|sp| sp.used_bytes().max(1))
                    .unwrap_or_else(|_| disk.capacity_bytes.max(1));

                let disk_start = Instant::now();
                if let Ok(mut g) = state_bg.lock() {
                    if let Some(ref mut st) = *g {
                        st.current_disk = disk.name.clone();
                        st.disk_index = idx + 1;
                        st.bytes_scanned = 0;
                        st.total_bytes_est = est_bytes;
                        st.percent = 0.0;
                        st.eta_secs = None;
                        st.status_message = format!("Checking SMART & scanning '{}'...", disk.name);
                    }
                }

                // 1. Spin-down-friendly SMART poll (-n standby skips sleeping HDDs without waking them)
                let mut should_evac = false;
                let mut smart_recorded = false;
                let mut drive_in_standby = false;
                if let Some(ref dev) = dev_path {
                    match nifs_core::poll_smartctl_if_awake(dev) {
                        Ok(Some(sr)) => {
                            if sr.health != nifs_core::SmartHealth::Unavailable {
                                smart_recorded = true;
                                if let Ok((action, _)) =
                                    evaluate_smart_with_history(pool.db(), disk, &sr, &policy)
                                {
                                    if action == ScanAction::EvacuateImmediately {
                                        should_evac = true;
                                    }
                                }
                            }
                        }
                        Ok(None) => {
                            // Drive is asleep in STANDBY — do NOT wake it!
                            drive_in_standby = true;
                        }
                        Err(_) => {}
                    }
                }
                if !smart_recorded && !drive_in_standby {
                    let det = query_disk_details(disk, health_rec.as_ref());
                    if det.smart_health != "UNKNOWN" {
                        let _ = pool.db().upsert_smart_health(
                            disk.disk_id,
                            &det.smart_health,
                            det.temperature_c,
                            det.power_on_hours,
                            det.reallocated_sectors,
                            det.pending_sectors,
                            det.offline_uncorrectable,
                            now_unix,
                        );
                        if det.smart_health == "CRITICAL" {
                            should_evac = true;
                        }
                    }
                }

                // 2. Cancellable, idle-aware surface scan (pauses automatically if disk becomes busy;
                //    skips routine surface scan on SSDs unless forced)
                let ssd = is_ssd_disk(dev_path.as_deref());
                if ssd && !force_surface {
                    let _ = pool.db().record_surface_scan(disk.disk_id, 0, now_unix);
                } else if scan_due && !cancel_bg.load(Ordering::Relaxed) {
                    let mut last_ui_update = Instant::now();
                    let mut scan_rate = RollingRateMeter::new();
                    let disk_id = disk.disk_id;
                    let mounts_ref = Arc::clone(&mounts);
                    let res = surface_scan_disk_with_idle_pause(
                        pool.db(),
                        disk,
                        dev_path.as_deref(),
                        None,
                        Some(&cancel_bg),
                        move || {
                            if force_surface || idle_threshold_secs == 0 {
                                false
                            } else {
                                mounts_ref.disk_idle_secs(disk_id) < idle_threshold_secs
                            }
                        },
                        |bytes_read, bad, paused| {
                            if last_ui_update.elapsed() >= Duration::from_millis(250) {
                                let now = Instant::now();
                                last_ui_update = now;
                                let elapsed = disk_start.elapsed().as_secs_f64().max(0.05);
                                let bps = if paused {
                                    0
                                } else {
                                    (bytes_read as f64 / elapsed) as u64
                                };
                                let (cur_bps, window_ready) = if paused {
                                    (0, false)
                                } else {
                                    scan_rate.record(now, bytes_read, bps)
                                };
                                let pct = ((bytes_read as f64 / est_bytes as f64) * 100.0).min(99.9);
                                let rem = est_bytes.saturating_sub(bytes_read);
                                let eta_bps = if window_ready && cur_bps > 0 { cur_bps } else { bps };
                                let eta = if eta_bps > 0 { Some(rem / eta_bps) } else { None };
                                if let Ok(mut g) = state_bg.lock() {
                                    if let Some(ref mut st) = *g {
                                        st.bytes_scanned = bytes_read;
                                        st.percent = pct;
                                        st.bytes_per_sec = bps;
                                        st.current_bytes_per_sec = cur_bps;
                                        st.eta_secs = eta;
                                        st.bad_sectors_found = bad;
                                        st.status_message = if paused {
                                            format!(
                                                "Paused — '{}' is busy (waiting for {}m idle) ({}/{})",
                                                disk.name,
                                                idle_threshold_secs / 60,
                                                idx + 1,
                                                total_disks
                                            )
                                        } else {
                                            format!(
                                                "Scanning '{}' ({}/{})",
                                                disk.name,
                                                idx + 1,
                                                total_disks
                                            )
                                        };
                                    }
                                }
                            }
                        },
                    );
                    if let Ok(sr) = res {
                        if sr.unreadable_blocks >= policy.critical_bad_sectors {
                            should_evac = true;
                        }
                    }
                }

                if should_evac && auto_evacuate && !cancel_bg.load(Ordering::Relaxed) {
                    let _ = pool.drain_disk(&disk.name);
                }
            }

            let was_cancelled = cancel_bg.load(Ordering::Relaxed);
            if was_cancelled {
                pool.log_event("WARN", "SCAN", "Disk health scanner cancelled by user.");
            } else {
                pool.log_event(
                    "INFO",
                    "SCAN",
                    &format!("Disk health scanner completed across {} disk(s).", total_disks),
                );
            }
            if let Ok(mut g) = state_bg.lock() {
                if let Some(ref mut st) = *g {
                    st.running = false;
                    st.cancelled = was_cancelled;
                    st.percent = if was_cancelled { st.percent } else { 100.0 };
                    st.eta_secs = Some(0);
                    st.status_message = if was_cancelled {
                        "Scan cancelled by user.".to_string()
                    } else {
                        format!("Scan complete across {} disk(s).", total_disks)
                    };
                }
            }
        });

        Ok(format!(
            "Scanner started in background across {} active disk(s).",
            total_disks
        ))
    }
}

/// Tracks a rolling ~10-sample (~10 second) moving-window throughput rate so long multi-hour
/// sync/recovery runs always show live, responsive instantaneous throughput alongside the
/// whole-run cumulative average.
struct RollingRateMeter {
    samples: std::collections::VecDeque<(Instant, u64)>,
}

impl RollingRateMeter {
    const MAX_SAMPLES: usize = 11; // 10 intervals (~10 seconds at 1s spacing)

    fn new() -> Self {
        Self {
            samples: std::collections::VecDeque::with_capacity(Self::MAX_SAMPLES + 1),
        }
    }

    fn record(&mut self, now: Instant, bytes_done: u64, fallback_avg: u64) -> (u64, bool) {
        if let Some(&(_, last_b)) = self.samples.back() {
            if bytes_done < last_b {
                self.samples.clear();
            }
        }
        let should_push = match self.samples.back() {
            None => true,
            Some(&(last_t, _)) => now.saturating_duration_since(last_t) >= Duration::from_secs(1),
        };
        if should_push {
            self.samples.push_back((now, bytes_done));
            while self.samples.len() > Self::MAX_SAMPLES {
                self.samples.pop_front();
            }
        }
        if let Some(&(first_t, first_b)) = self.samples.front() {
            let dt = now.saturating_duration_since(first_t).as_secs_f64();
            if dt >= 0.5 && bytes_done >= first_b {
                let cur = ((bytes_done - first_b) as f64 / dt) as u64;
                return (cur, dt >= 5.0);
            }
        }
        (fallback_avg, false)
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct SyncJobProgress {
    pub running: bool,
    pub paused: bool,
    pub pause_until: Option<i64>,
    pub cancelling: bool,
    pub cancelled: bool,
    pub phase: String,
    pub stripes_done: usize,
    pub stripes_total: usize,
    pub bytes_done: u64,
    pub bytes_total: u64,
    pub percent: f64,
    pub bytes_per_sec: u64,
    pub current_bytes_per_sec: u64,
    pub eta_secs: Option<u64>,
    pub status_message: String,
    pub last_error: Option<String>,
}

/// Starts a background thread that evaluates the pool's configured `AutoSyncConfig`
/// (`INACTIVITY`, `DAILY`, `INTERVAL`, or `MANUAL`) every 15 seconds and launches parity syncs
/// through `SyncJobManager` when due (and ONLY when writes have actually occurred).
pub fn spawn_auto_sync_scheduler(
    db_path: PathBuf,
    mounts: Arc<MountManager>,
    syncs: Arc<SyncJobManager>,
    stop: Arc<AtomicBool>,
) {
    thread::spawn(move || {
        let mut evaluator = nifs_core::AutoSyncEvaluator::new();
        let mut synced_gen: u64 = 0;
        let mut in_flight_gen: Option<u64> = None;
        let mut was_running = false;

        while !stop.load(Ordering::Relaxed) {
            for _ in 0..15 {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                thread::sleep(Duration::from_secs(1));
            }

            let now = Instant::now();
            let running = syncs.is_running();

            // Load current auto-sync config from SQLite (zero pool-disk I/O)
            let cfg = match NifsPool::open(&db_path) {
                Ok(p) => p.config().auto_sync.clone(),
                Err(_) => continue,
            };

            // Detect sync completion (auto or manual) so INTERVAL measures from completion time
            if was_running && !running {
                evaluator.notify_sync_completed(&cfg, now);
                if let Some(g) = in_flight_gen.take() {
                    synced_gen = g;
                } else {
                    let (cur_g, _) = mounts.write_activity_snapshot();
                    synced_gen = cur_g;
                }
            }
            was_running = running;
            if running || syncs.is_paused() {
                continue;
            }

            let (cur_gen, last_write_at) = mounts.write_activity_snapshot();
            let has_live_writes = cur_gen > synced_gen;
            let live_bytes_written: u64 = mounts
                .snapshot_live_deltas()
                .values()
                .map(|d| d.bytes_written)
                .fold(0u64, |acc, b| acc.saturating_add(b));

            let local = nifs_core::LocalClock::now_local();
            if evaluator.should_start_sync(
                &cfg,
                has_live_writes,
                live_bytes_written,
                last_write_at,
                running,
                now,
                local,
            ) {
                in_flight_gen = Some(cur_gen);
                if let Ok(pool) = NifsPool::open(&db_path) {
                    pool.log_event(
                        "INFO",
                        "SYNC",
                        &format!("Auto-sync ({}) triggered after new writes.", cfg.scheme),
                    );
                }
                if syncs.start(db_path.clone(), Arc::clone(&mounts)).is_ok() {
                    was_running = true;
                } else {
                    in_flight_gen = None;
                }
            }
        }
    });
}

/// Manages a background cancellable/resumable/pausable parity sync job with live phase,
/// stripe count, throughput, and ETA.
pub struct SyncJobManager {
    state: Arc<Mutex<Option<SyncJobProgress>>>,
    cancel: Arc<AtomicBool>,
    /// `-1` = not paused, `0` = paused until manually resumed, `>0` = paused until Unix timestamp.
    pause_until: Arc<std::sync::atomic::AtomicI64>,
}

impl Default for SyncJobManager {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(None)),
            cancel: Arc::new(AtomicBool::new(false)),
            pause_until: Arc::new(std::sync::atomic::AtomicI64::new(-1)),
        }
    }
}

impl SyncJobManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_paused(&self) -> bool {
        nifs_core::parity::is_pause_active(&self.pause_until)
    }

    /// Returns `None` if not paused, `Some(0)` if paused indefinitely, or `Some(unix_ts)` if timed.
    pub fn pause_until_ts(&self) -> Option<i64> {
        if !self.is_paused() {
            return None;
        }
        let v = self.pause_until.load(Ordering::Relaxed);
        if v < 0 {
            None
        } else {
            Some(v)
        }
    }

    /// Pauses any active sync AND blocks new syncs for `minutes` (`0` = until manually resumed).
    pub fn pause(&self, minutes: u64) -> String {
        let now_ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|t| t.as_secs() as i64)
            .unwrap_or(0);
        let target = if minutes == 0 {
            0
        } else {
            now_ts.saturating_add((minutes as i64) * 60)
        };
        self.pause_until.store(target, Ordering::SeqCst);
        if minutes == 0 {
            "Parity syncs paused until manually resumed.".to_string()
        } else if minutes >= 60 && minutes % 60 == 0 {
            format!("Parity syncs paused for {} hour(s).", minutes / 60)
        } else {
            format!("Parity syncs paused for {} minute(s).", minutes)
        }
    }

    /// Immediately lifts any active pause (resuming a paused sync or re-allowing new syncs).
    pub fn resume(&self) -> String {
        let was_paused = self.is_paused();
        self.pause_until.store(-1, Ordering::SeqCst);
        if was_paused {
            if self.is_running() {
                "Parity sync resumed.".to_string()
            } else {
                "Sync pause lifted — parity syncs re-enabled.".to_string()
            }
        } else {
            "Parity syncs were not paused.".to_string()
        }
    }

    pub fn progress(&self) -> Option<SyncJobProgress> {
        let paused = self.is_paused();
        let pause_until = self.pause_until_ts();
        self.state.lock().ok().and_then(|g| {
            g.clone().map(|mut st| {
                st.paused = paused && st.running;
                st.pause_until = if st.paused { pause_until } else { None };
                st
            })
        })
    }

    pub fn is_running(&self) -> bool {
        self.state
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|s| s.running))
            .unwrap_or(false)
    }

    pub fn cancel(&self) -> bool {
        if self.is_running() {
            self.cancel.store(true, Ordering::SeqCst);
            if let Ok(mut g) = self.state.lock() {
                if let Some(ref mut st) = *g {
                    st.cancelling = true;
                    st.status_message = "Cancelling parity sync — keeping completed stripes and stopping cleanly...".to_string();
                }
            }
            true
        } else {
            false
        }
    }

    pub fn start(&self, db_path: PathBuf, mounts: Arc<MountManager>) -> Result<String, String> {
        if self.is_paused() {
            return Err("Parity syncs are currently paused. Click Resume Sync to re-enable.".to_string());
        }
        {
            let mut guard = self.state.lock().map_err(|_| "lock poisoned".to_string())?;
            if let Some(ref st) = *guard {
                if st.running {
                    return Err("A parity sync is already in progress.".to_string());
                }
            }
            self.cancel.store(false, Ordering::SeqCst);
            *guard = Some(SyncJobProgress {
                running: true,
                phase: "Starting parity sync...".to_string(),
                status_message: "Starting parity sync...".to_string(),
                ..Default::default()
            });
        }

        let state_bg = Arc::clone(&self.state);
        let cancel_bg = Arc::clone(&self.cancel);
        let pause_bg = Arc::clone(&self.pause_until);
        thread::spawn(move || {
            let _heavy_io = HeavyIoGuard::enter();
            let started = Instant::now();
            let mut last_ui_update = Instant::now() - Duration::from_secs(1);
            let mut rate_meter = RollingRateMeter::new();

            let res = (|| -> Result<nifs_core::FullSyncReport, String> {
                let pool = NifsPool::open(&db_path).map_err(|e| e.to_string())?;
                pool.log_event("INFO", "SYNC", "Parity sync started.");
                pool.sync_with_controls(Some(&cancel_bg), Some(&pause_bg), |p| {
                    let is_phase_change = p.bytes_total == 0
                        || p.stripes_done == p.stripes_total
                        || last_ui_update.elapsed() >= Duration::from_millis(200);
                    if !is_phase_change {
                        return;
                    }
                    let now = Instant::now();
                    last_ui_update = now;
                    let elapsed = started.elapsed().as_secs_f64().max(0.05);
                    let bps = if p.bytes_done > 0 {
                        (p.bytes_done as f64 / elapsed) as u64
                    } else {
                        0
                    };
                    let (cur_bps, window_ready) = if p.bytes_done > 0 {
                        rate_meter.record(now, p.bytes_done, bps)
                    } else {
                        (0, false)
                    };
                    let pct = if p.bytes_total > 0 {
                        ((p.bytes_done as f64 / p.bytes_total as f64) * 100.0).min(99.9)
                    } else if p.stripes_total > 0 {
                        ((p.stripes_done as f64 / p.stripes_total as f64) * 100.0).min(99.9)
                    } else {
                        0.0
                    };
                    let eta_bps = if window_ready && cur_bps > 0 { cur_bps } else { bps };
                    let eta = if eta_bps > 0 && p.bytes_total > p.bytes_done {
                        Some((p.bytes_total - p.bytes_done) / eta_bps)
                    } else {
                        None
                    };
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.phase = p.phase.clone();
                            st.stripes_done = p.stripes_done;
                            st.stripes_total = p.stripes_total;
                            st.bytes_done = p.bytes_done;
                            st.bytes_total = p.bytes_total;
                            st.percent = pct;
                            st.bytes_per_sec = bps;
                            st.current_bytes_per_sec = cur_bps;
                            st.eta_secs = eta;
                            if !cancel_bg.load(Ordering::Relaxed) {
                                st.status_message = p.phase;
                            }
                        }
                    }
                })
                .map_err(|e| e.to_string())
            })();

            let was_cancelled = cancel_bg.load(Ordering::Relaxed);
            match res {
                Ok(rep) => {
                    if !was_cancelled {
                        mounts.clear_live_deltas();
                    }
                    let summary = if was_cancelled {
                        format!(
                            "Parity sync cancelled cleanly ({} stripes saved; next sync will resume where it left off).",
                            rep.sync.stripes_synced
                        )
                    } else {
                        let moved_note = if rep.scan.moved_files > 0 {
                            format!(", {} moved", rep.scan.moved_files)
                        } else {
                            String::new()
                        };
                        let def_note = if rep.sync.stripes_deferred > 0 {
                            format!(" | {} stripe(s) deferred (file changed during sync)", rep.sync.stripes_deferred)
                        } else {
                            String::new()
                        };
                        format!(
                            "Sync complete: {} new, {} mod, {} del{} | {} stripes synced, {} blocks encoded{}",
                            rep.scan.new_files,
                            rep.scan.modified_files,
                            rep.scan.deleted_files,
                            moved_note,
                            rep.sync.stripes_synced,
                            rep.sync.blocks_encoded,
                            def_note
                        )
                    };
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        let lvl = if was_cancelled { "WARN" } else { "INFO" };
                        pool.log_event(lvl, "SYNC", &summary);
                        if !was_cancelled && rep.db_backups_written > 0 {
                            let status = pool.config().db_backups.last_backup_status.clone();
                            let msg = if status.is_empty() {
                                format!(
                                    "Database backups updated: {} copy(ies).",
                                    rep.db_backups_written
                                )
                            } else {
                                format!("Database backups: {status}")
                            };
                            pool.log_event("INFO", "BACKUP", &msg);
                        }
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.cancelled = was_cancelled;
                            st.percent = if was_cancelled { st.percent } else { 100.0 };
                            st.eta_secs = Some(0);
                            st.phase = if was_cancelled { "Cancelled" } else { "Complete" }.to_string();
                            st.status_message = summary;
                            st.last_error = None;
                        }
                    }
                }
                Err(e) => {
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        let now_ts = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|t| t.as_secs() as i64)
                            .unwrap_or(0);
                        let _ = pool.db().add_alert(
                            None,
                            "CRITICAL",
                            &format!("Parity sync failed: {e}"),
                            now_ts,
                        );
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.cancelled = was_cancelled;
                            st.eta_secs = None;
                            st.phase = "Failed".to_string();
                            st.status_message = format!("Sync failed: {e}");
                            st.last_error = Some(e);
                        }
                    }
                }
            }
        });

        Ok("Parity sync started in background — tracking live progress...".to_string())
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct RecoverJobProgress {
    pub running: bool,
    pub cancelling: bool,
    pub cancelled: bool,
    pub disk_name: String,
    pub mode: String,
    pub phase: String,
    pub chunks_done: usize,
    pub chunks_total: usize,
    pub bytes_done: u64,
    pub bytes_total: u64,
    pub files_restored: usize,
    pub percent: f64,
    pub bytes_per_sec: u64,
    pub current_bytes_per_sec: u64,
    pub eta_secs: Option<u64>,
    pub status_message: String,
    pub last_error: Option<String>,
}

/// Manages a background cancellable disk recovery job (either into the pool or to an external folder).
#[derive(Default)]
pub struct RecoverJobManager {
    state: Arc<Mutex<Option<RecoverJobProgress>>>,
    cancel: Arc<AtomicBool>,
}

impl RecoverJobManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn progress(&self) -> Option<RecoverJobProgress> {
        self.state.lock().ok().and_then(|g| g.clone())
    }

    pub fn cancel(&self) -> bool {
        let is_running = self
            .state
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|s| s.running))
            .unwrap_or(false);
        if is_running {
            self.cancel.store(true, Ordering::SeqCst);
            if let Ok(mut g) = self.state.lock() {
                if let Some(ref mut st) = *g {
                    st.cancelling = true;
                    st.status_message = format!(
                        "Cancelling recovery of '{}' — stopping cleanly after current operation...",
                        st.disk_name
                    );
                }
            }
            true
        } else {
            false
        }
    }

    pub fn start(
        &self,
        db_path: PathBuf,
        disk_name: String,
        into_pool: bool,
        dest_dir: Option<PathBuf>,
    ) -> Result<String, String> {
        let mode_label = if into_pool {
            "into pool".to_string()
        } else {
            format!(
                "to {}",
                dest_dir
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_default()
            )
        };

        {
            let mut guard = self.state.lock().map_err(|_| "lock poisoned".to_string())?;
            if let Some(ref st) = *guard {
                if st.running {
                    return Err("A disk recovery is already in progress.".to_string());
                }
            }
            self.cancel.store(false, Ordering::SeqCst);
            *guard = Some(RecoverJobProgress {
                running: true,
                disk_name: disk_name.clone(),
                mode: mode_label.clone(),
                phase: format!("Starting recovery of '{}' ({})...", disk_name, mode_label),
                status_message: format!("Recovering '{}' ({})...", disk_name, mode_label),
                ..Default::default()
            });
        }

        let state_bg = Arc::clone(&self.state);
        let cancel_bg = Arc::clone(&self.cancel);
        let dname = disk_name.clone();
        let mode_bg = mode_label.clone();

        thread::spawn(move || {
            let _heavy_io = HeavyIoGuard::enter();
            let started = Instant::now();
            let mut last_ui_update = Instant::now() - Duration::from_secs(1);
            let mut rate_meter = RollingRateMeter::new();

            let res = (|| -> Result<nifs_core::parity::RecoveryReport, String> {
                let pool = NifsPool::open(&db_path).map_err(|e| e.to_string())?;
                pool.log_event(
                    "INFO",
                    "RECOVER",
                    &format!("Disk recovery started for '{}' ({}).", dname, mode_bg),
                );
                let destination = if into_pool {
                    nifs_core::RecoveryDestination::IntoPool
                } else {
                    let dir = dest_dir
                        .ok_or_else(|| "destination directory is required for external recovery".to_string())?;
                    nifs_core::RecoveryDestination::ExternalDir {
                        dest_dir: dir,
                        reconstruct_parity: false,
                    }
                };
                pool.recover_disk_with_progress(
                    &dname,
                    destination,
                    Some(&cancel_bg),
                    |p| {
                        let is_boundary = p.chunks_done == p.chunks_total
                            || last_ui_update.elapsed() >= Duration::from_millis(200);
                        if !is_boundary {
                            return;
                        }
                        let now = Instant::now();
                        last_ui_update = now;
                        let elapsed = started.elapsed().as_secs_f64().max(0.05);
                        let bps = if p.bytes_done > 0 {
                            (p.bytes_done as f64 / elapsed) as u64
                        } else {
                            0
                        };
                        let (cur_bps, window_ready) = if p.bytes_done > 0 {
                            rate_meter.record(now, p.bytes_done, bps)
                        } else {
                            (0, false)
                        };
                        let pct = if p.bytes_total > 0 {
                            ((p.bytes_done as f64 / p.bytes_total as f64) * 100.0).min(99.9)
                        } else if p.chunks_total > 0 {
                            ((p.chunks_done as f64 / p.chunks_total as f64) * 100.0).min(99.9)
                        } else {
                            0.0
                        };
                        let eta_bps = if window_ready && cur_bps > 0 { cur_bps } else { bps };
                        let eta = if eta_bps > 0 && p.bytes_total > p.bytes_done {
                            Some((p.bytes_total - p.bytes_done) / eta_bps)
                        } else {
                            None
                        };
                        if let Ok(mut g) = state_bg.lock() {
                            if let Some(ref mut st) = *g {
                                st.phase = p.phase.clone();
                                st.chunks_done = p.chunks_done;
                                st.chunks_total = p.chunks_total;
                                st.bytes_done = p.bytes_done;
                                st.bytes_total = p.bytes_total;
                                st.files_restored = p.files_restored;
                                st.percent = pct;
                                st.bytes_per_sec = bps;
                                st.current_bytes_per_sec = cur_bps;
                                st.eta_secs = eta;
                                if !cancel_bg.load(Ordering::Relaxed) {
                                    st.status_message = format!("Recovering '{}': {}", dname, p.phase);
                                }
                            }
                        }
                    },
                )
                .map_err(|e| e.to_string())
            })();

            let was_cancelled = cancel_bg.load(Ordering::Relaxed);
            match res {
                Ok(rep) => {
                    let mut retired_note = String::new();
                    if into_pool && !was_cancelled && rep.stripes_unrecoverable == 0 {
                        if let Ok(pool) = NifsPool::open(&db_path) {
                            if pool.retire_recovered_disk(&dname).is_ok() {
                                retired_note = format!(
                                    " Old disk '{}' automatically retired (reconnecting it will not create duplicates); run Sync Now to re-protect recovered files.",
                                    dname
                                );
                            }
                        }
                    }
                    let summary = if was_cancelled {
                        format!(
                            "Recovery of '{}' cancelled ({} files restored so far).",
                            dname, rep.files_restored
                        )
                    } else if into_pool {
                        format!(
                            "Recovered '{}' directly into pool: {} files restored ({} unrecoverable stripes).{}",
                            dname, rep.files_restored, rep.stripes_unrecoverable, retired_note
                        )
                    } else {
                        format!(
                            "Recovered '{}' ({}): {} files restored ({} unrecoverable stripes).",
                            dname, mode_bg, rep.files_restored, rep.stripes_unrecoverable
                        )
                    };
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        let lvl = if was_cancelled { "WARN" } else { "INFO" };
                        pool.log_event(lvl, "RECOVER", &summary);
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.cancelled = was_cancelled;
                            st.files_restored = rep.files_restored;
                            st.percent = if was_cancelled { st.percent } else { 100.0 };
                            st.eta_secs = Some(0);
                            st.phase = if was_cancelled { "Cancelled" } else { "Complete" }.to_string();
                            st.status_message = summary;
                            st.last_error = None;
                        }
                    }
                }
                Err(e) => {
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        let now_ts = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|t| t.as_secs() as i64)
                            .unwrap_or(0);
                        let _ = pool.db().add_alert(
                            None,
                            "CRITICAL",
                            &format!("Recovery of '{}' failed: {e}", dname),
                            now_ts,
                        );
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.cancelled = was_cancelled;
                            st.eta_secs = None;
                            st.phase = "Failed".to_string();
                            st.status_message = format!("Recovery failed: {e}");
                            st.last_error = Some(e);
                        }
                    }
                }
            }
        });

        Ok(format!(
            "Recovery of '{}' ({}) started in background — tracking live progress...",
            disk_name, mode_label
        ))
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ScrubJobProgress {
    pub running: bool,
    pub cancelling: bool,
    pub cancelled: bool,
    pub paused_for_busy: bool,
    pub stripes_done: usize,
    pub stripes_total: usize,
    pub blocks_verified: u64,
    pub corrupt_found: u64,
    pub blocks_healed: u64,
    pub skipped_busy_stripes: usize,
    pub percent: f64,
    pub status_message: String,
    pub last_error: Option<String>,
}

/// Manages a background, cancellable, per-disk idle-aware BLAKE3 rolling scrub job.
#[derive(Default)]
pub struct ScrubJobManager {
    state: Arc<Mutex<Option<ScrubJobProgress>>>,
    cancel: Arc<AtomicBool>,
}

impl ScrubJobManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn progress(&self) -> Option<ScrubJobProgress> {
        self.state.lock().ok().and_then(|g| g.clone())
    }

    pub fn cancel(&self) -> bool {
        let is_running = self
            .state
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|s| s.running))
            .unwrap_or(false);
        if is_running {
            self.cancel.store(true, Ordering::SeqCst);
            if let Ok(mut g) = self.state.lock() {
                if let Some(ref mut st) = *g {
                    st.cancelling = true;
                    st.status_message = "Cancelling scrub — stopping after current stripe...".to_string();
                }
            }
            true
        } else {
            false
        }
    }

    pub fn start(
        &self,
        db_path: PathBuf,
        mounts: Arc<MountManager>,
        percent: Option<f64>,
        auto_heal: bool,
    ) -> Result<String, String> {
        {
            let mut guard = self.state.lock().map_err(|_| "lock poisoned".to_string())?;
            if let Some(ref st) = *guard {
                if st.running {
                    return Err("A BLAKE3 scrub is already in progress.".to_string());
                }
            }
            self.cancel.store(false, Ordering::SeqCst);
            *guard = Some(ScrubJobProgress {
                running: true,
                status_message: "Starting background BLAKE3 scrub...".to_string(),
                ..Default::default()
            });
        }

        let state_bg = Arc::clone(&self.state);
        let cancel_bg = Arc::clone(&self.cancel);
        thread::spawn(move || {
            let _heavy_io = HeavyIoGuard::enter();
            let res = (|| -> Result<(nifs_core::parity::ScrubReport, usize), String> {
                let pool = NifsPool::open(&db_path).map_err(|e| e.to_string())?;
                let total_clean = pool
                    .db()
                    .list_clean_stripes_for_scrub()
                    .map_err(|e| e.to_string())?
                    .len();
                let target_pct = percent.unwrap_or(pool.config().daily_scrub_pct);
                let limit = if total_clean == 0 {
                    0
                } else {
                    ((total_clean as f64) * (target_pct / 100.0))
                        .ceil()
                        .clamp(1.0, total_clean as f64) as usize
                };
                let idle_secs = (pool.config().disk_idle_minutes as u64) * 60;
                pool.log_event(
                    "INFO",
                    "SCRUB",
                    &format!(
                        "Background scrub started (target={:.1}% = {}/{} clean stripes, heal={}, idle_wait={}m).",
                        target_pct, limit, total_clean, auto_heal, pool.config().disk_idle_minutes
                    ),
                );
                let mut last_skipped = 0usize;
                let rep = nifs_core::parity::scrub_partial_with_progress(
                    pool.db(),
                    Some(limit),
                    auto_heal,
                    Some(&cancel_bg),
                    |did| idle_secs > 0 && mounts.disk_idle_secs(did) < idle_secs,
                    |p| {
                        last_skipped = p.skipped_busy_stripes;
                        let pct = if p.stripes_total > 0 {
                            ((p.stripes_done as f64 / p.stripes_total as f64) * 100.0).min(99.9)
                        } else {
                            100.0
                        };
                        if let Ok(mut g) = state_bg.lock() {
                            if let Some(ref mut st) = *g {
                                st.stripes_done = p.stripes_done;
                                st.stripes_total = p.stripes_total;
                                st.blocks_verified = p.blocks_verified;
                                st.corrupt_found = p.corrupt_found;
                                st.blocks_healed = p.blocks_healed;
                                st.paused_for_busy = p.paused_for_busy;
                                st.skipped_busy_stripes = p.skipped_busy_stripes;
                                st.percent = pct;
                                if !cancel_bg.load(Ordering::Relaxed) {
                                    st.status_message = if p.paused_for_busy {
                                        format!(
                                            "Scrub paused — disk busy (verified {}/{} stripes)",
                                            p.stripes_done, p.stripes_total
                                        )
                                    } else {
                                        format!(
                                            "Scrubbing stripe {}/{} ({} blocks verified)",
                                            p.stripes_done, p.stripes_total, p.blocks_verified
                                        )
                                    };
                                }
                            }
                        }
                    },
                )
                .map_err(|e| e.to_string())?;
                Ok((rep, last_skipped))
            })();

            let was_cancelled = cancel_bg.load(Ordering::Relaxed);
            match res {
                Ok((rep, skipped)) => {
                    let busy_note = if skipped > 0 {
                        format!(" ({skipped} stripe(s) deferred due to busy disks)")
                    } else {
                        String::new()
                    };
                    let summary = if was_cancelled {
                        format!(
                            "Scrub cancelled cleanly: {} stripes, {} blocks verified.",
                            rep.stripes_scrubbed, rep.blocks_verified
                        )
                    } else {
                        format!(
                            "Scrub complete: {} stripes, {} blocks verified, {} corrupt, {} healed, {} unrecoverable{}",
                            rep.stripes_scrubbed,
                            rep.blocks_verified,
                            rep.corrupt_blocks_found,
                            rep.blocks_healed,
                            rep.unrecoverable_blocks,
                            busy_note
                        )
                    };
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        if rep.unrecoverable_blocks > 0 {
                            let now_ts = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|t| t.as_secs() as i64)
                                .unwrap_or(0);
                            let _ = pool.db().add_alert(None, "CRITICAL", &summary, now_ts);
                        } else {
                            let lvl = if was_cancelled || rep.corrupt_blocks_found > 0 || skipped > 0 {
                                "WARN"
                            } else {
                                "INFO"
                            };
                            pool.log_event(lvl, "SCRUB", &summary);
                        }
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.cancelled = was_cancelled;
                            st.paused_for_busy = false;
                            st.percent = if was_cancelled { st.percent } else { 100.0 };
                            st.status_message = summary;
                            st.last_error = None;
                        }
                    }
                }
                Err(e) => {
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        let now_ts = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|t| t.as_secs() as i64)
                            .unwrap_or(0);
                        let _ = pool.db().add_alert(
                            None,
                            "CRITICAL",
                            &format!("BLAKE3 scrub failed: {e}"),
                            now_ts,
                        );
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.paused_for_busy = false;
                            st.status_message = format!("Scrub failed: {e}");
                            st.last_error = Some(e);
                        }
                    }
                }
            }
        });

        Ok("Background BLAKE3 scrub started — tracking live progress...".to_string())
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct DedupeJobProgress {
    pub running: bool,
    pub cancelling: bool,
    pub cancelled: bool,
    pub dry_run: bool,
    pub groups_done: usize,
    pub groups_total: usize,
    pub files_removed: usize,
    pub bytes_reclaimed: u64,
    pub conflicts_found: usize,
    pub conflict_paths: Vec<String>,
    pub percent: f64,
    pub status_message: String,
    pub last_error: Option<String>,
}

/// Manages a background, cancellable, BLAKE3-verified duplicate file cleaner.
#[derive(Default)]
pub struct DedupeJobManager {
    state: Arc<Mutex<Option<DedupeJobProgress>>>,
    cancel: Arc<AtomicBool>,
}

impl DedupeJobManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn progress(&self) -> Option<DedupeJobProgress> {
        self.state.lock().ok().and_then(|g| g.clone())
    }

    pub fn cancel(&self) -> bool {
        let is_running = self
            .state
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|s| s.running))
            .unwrap_or(false);
        if is_running {
            self.cancel.store(true, Ordering::SeqCst);
            if let Ok(mut g) = self.state.lock() {
                if let Some(ref mut st) = *g {
                    st.cancelling = true;
                    st.status_message = "Cancelling deduplication...".to_string();
                }
            }
            true
        } else {
            false
        }
    }

    pub fn start(
        &self,
        db_path: PathBuf,
        policy: nifs_core::DedupeKeepPolicy,
        dry_run: bool,
    ) -> Result<String, String> {
        {
            let mut guard = self.state.lock().map_err(|_| "lock poisoned".to_string())?;
            if let Some(ref st) = *guard {
                if st.running {
                    return Err("A deduplication job is already in progress.".to_string());
                }
            }
            self.cancel.store(false, Ordering::SeqCst);
            *guard = Some(DedupeJobProgress {
                running: true,
                dry_run,
                status_message: if dry_run {
                    "Starting BLAKE3 duplicate verification (dry run)...".to_string()
                } else {
                    "Starting BLAKE3-verified deduplication...".to_string()
                },
                ..Default::default()
            });
        }

        let state_bg = Arc::clone(&self.state);
        let cancel_bg = Arc::clone(&self.cancel);
        thread::spawn(move || {
            let res = (|| -> Result<nifs_core::DedupeReport, String> {
                let pool = NifsPool::open(&db_path).map_err(|e| e.to_string())?;
                pool.log_event(
                    "INFO",
                    "DEDUPE",
                    &format!("Duplicate scan started (dry_run={dry_run}, policy={policy:?})."),
                );
                pool.deduplicate_with_progress(&policy, dry_run, Some(&cancel_bg), |p| {
                    let pct = if p.groups_total > 0 {
                        ((p.groups_done as f64 / p.groups_total as f64) * 100.0).min(99.9)
                    } else {
                        100.0
                    };
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.groups_done = p.groups_done;
                            st.groups_total = p.groups_total;
                            st.files_removed = p.files_removed;
                            st.bytes_reclaimed = p.bytes_reclaimed;
                            st.conflicts_found = p.conflicts_found;
                            st.percent = pct;
                            if !cancel_bg.load(Ordering::Relaxed) {
                                st.status_message = if dry_run {
                                    format!(
                                        "Verifying duplicates ({}/{}) — {} exact, {} conflicts",
                                        p.groups_done, p.groups_total, p.files_removed, p.conflicts_found
                                    )
                                } else {
                                    format!(
                                        "Deduplicating ({}/{}) — {} removed, {} conflicts",
                                        p.groups_done, p.groups_total, p.files_removed, p.conflicts_found
                                    )
                                };
                            }
                        }
                    }
                })
                .map_err(|e| e.to_string())
            })();

            let was_cancelled = cancel_bg.load(Ordering::Relaxed);
            match res {
                Ok(rep) => {
                    let summary = if was_cancelled {
                        format!(
                            "Deduplication cancelled: {} exact duplicates {} ({} conflicts skipped).",
                            rep.files_removed,
                            if dry_run { "found" } else { "removed" },
                            rep.conflicts_found
                        )
                    } else if dry_run {
                        format!(
                            "Dry run complete: {} exact duplicates found ({:.2} GiB reclaimable), {} content conflicts left untouched.",
                            rep.files_removed,
                            (rep.bytes_reclaimed as f64) / (1024.0 * 1024.0 * 1024.0),
                            rep.conflicts_found
                        )
                    } else {
                        format!(
                            "Deduplication complete: {} exact duplicate files removed ({:.2} GiB reclaimed), {} content conflicts left untouched. Run Sync Now to update parity.",
                            rep.files_removed,
                            (rep.bytes_reclaimed as f64) / (1024.0 * 1024.0 * 1024.0),
                            rep.conflicts_found
                        )
                    };
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        let lvl = if was_cancelled || rep.conflicts_found > 0 {
                            "WARN"
                        } else {
                            "INFO"
                        };
                        pool.log_event(lvl, "DEDUPE", &summary);
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.cancelled = was_cancelled;
                            st.files_removed = rep.files_removed;
                            st.bytes_reclaimed = rep.bytes_reclaimed;
                            st.conflicts_found = rep.conflicts_found;
                            st.conflict_paths = rep.conflict_paths;
                            st.percent = if was_cancelled { st.percent } else { 100.0 };
                            st.status_message = summary;
                            st.last_error = None;
                        }
                    }
                }
                Err(e) => {
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        pool.log_event("ERROR", "DEDUPE", &format!("Deduplication failed: {e}"));
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.status_message = format!("Deduplication failed: {e}");
                            st.last_error = Some(e);
                        }
                    }
                }
            }
        });

        Ok(if dry_run {
            "Duplicate verification (dry run) started in background...".to_string()
        } else {
            "BLAKE3-verified deduplication started in background...".to_string()
        })
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct RebalanceJobProgress {
    pub running: bool,
    pub cancelling: bool,
    pub cancelled: bool,
    pub moves_done: usize,
    pub max_moves: usize,
    pub parity_chunks_moved: usize,
    pub data_chunks_moved: usize,
    pub bytes_moved: u64,
    pub percent: f64,
    pub status_message: String,
    pub last_error: Option<String>,
}

/// Manages a background, cancellable, zero-recalc pool rebalance job.
#[derive(Default)]
pub struct RebalanceJobManager {
    state: Arc<Mutex<Option<RebalanceJobProgress>>>,
    cancel: Arc<AtomicBool>,
}

impl RebalanceJobManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn progress(&self) -> Option<RebalanceJobProgress> {
        self.state.lock().ok().and_then(|g| g.clone())
    }

    pub fn cancel(&self) -> bool {
        let is_running = self
            .state
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|s| s.running))
            .unwrap_or(false);
        if is_running {
            self.cancel.store(true, Ordering::SeqCst);
            if let Ok(mut g) = self.state.lock() {
                if let Some(ref mut st) = *g {
                    st.cancelling = true;
                    st.status_message = "Cancelling rebalance — stopping after current chunk move...".to_string();
                }
            }
            true
        } else {
            false
        }
    }

    pub fn start(
        &self,
        db_path: PathBuf,
        max_moves: usize,
        target_spread_pct: f64,
    ) -> Result<String, String> {
        {
            let mut guard = self.state.lock().map_err(|_| "lock poisoned".to_string())?;
            if let Some(ref st) = *guard {
                if st.running {
                    return Err("A pool rebalance is already in progress.".to_string());
                }
            }
            self.cancel.store(false, Ordering::SeqCst);
            *guard = Some(RebalanceJobProgress {
                running: true,
                max_moves,
                status_message: "Starting zero-recalc pool rebalance...".to_string(),
                ..Default::default()
            });
        }

        let state_bg = Arc::clone(&self.state);
        let cancel_bg = Arc::clone(&self.cancel);
        thread::spawn(move || {
            let res = (|| -> Result<nifs_core::RebalanceReport, String> {
                let pool = NifsPool::open(&db_path).map_err(|e| e.to_string())?;
                pool.log_event(
                    "INFO",
                    "REBALANCE",
                    &format!(
                        "Pool rebalance started (max_moves={}, target_spread={:.1}%).",
                        max_moves, target_spread_pct
                    ),
                );
                pool.rebalance_with_progress(max_moves, target_spread_pct, Some(&cancel_bg), |p| {
                    let pct = if p.max_moves > 0 {
                        ((p.moves_done as f64 / p.max_moves as f64) * 100.0).min(99.9)
                    } else {
                        100.0
                    };
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.moves_done = p.moves_done;
                            st.max_moves = p.max_moves;
                            st.parity_chunks_moved = p.parity_chunks_moved;
                            st.data_chunks_moved = p.data_chunks_moved;
                            st.bytes_moved = p.bytes_moved;
                            st.percent = pct;
                            if !cancel_bg.load(Ordering::Relaxed) {
                                st.status_message = p.status;
                            }
                        }
                    }
                })
                .map_err(|e| e.to_string())
            })();

            let was_cancelled = cancel_bg.load(Ordering::Relaxed);
            match res {
                Ok(rep) => {
                    let summary = if was_cancelled {
                        format!(
                            "Rebalance cancelled: {} move(s) completed ({} .poolpar, {} data chunks, zero parity recalc).",
                            rep.moves_performed, rep.parity_chunks_moved, rep.data_chunks_moved
                        )
                    } else {
                        format!(
                            "Rebalance complete: {} move(s) ({} .poolpar, {} data chunks, zero parity recalc).",
                            rep.moves_performed, rep.parity_chunks_moved, rep.data_chunks_moved
                        )
                    };
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        pool.log_event(if was_cancelled { "WARN" } else { "INFO" }, "REBALANCE", &summary);
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.cancelled = was_cancelled;
                            st.moves_done = rep.moves_performed;
                            st.parity_chunks_moved = rep.parity_chunks_moved;
                            st.data_chunks_moved = rep.data_chunks_moved;
                            st.bytes_moved = rep.bytes_moved;
                            st.percent = if was_cancelled { st.percent } else { 100.0 };
                            st.status_message = summary;
                            st.last_error = None;
                        }
                    }
                }
                Err(e) => {
                    if let Ok(pool) = NifsPool::open(&db_path) {
                        pool.log_event("ERROR", "REBALANCE", &format!("Rebalance failed: {e}"));
                    }
                    if let Ok(mut g) = state_bg.lock() {
                        if let Some(ref mut st) = *g {
                            st.running = false;
                            st.cancelling = false;
                            st.status_message = format!("Rebalance failed: {e}");
                            st.last_error = Some(e);
                        }
                    }
                }
            }
        });

        Ok("Pool rebalance started in background — tracking live progress...".to_string())
    }
}
