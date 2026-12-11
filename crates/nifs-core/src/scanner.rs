use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use walkdir::WalkDir;

use crate::db::{DiskRecord, DiskState, MetadataDb};
use crate::error::Result;
use crate::rebalance::{drain_disk, DrainReport};
use crate::smart::{SmartHealth, SmartReport};

/// Policy governing StableBit-Scanner-style surface scanning, SMART trend evaluation,
/// and automatic pre-emptive disk evacuation.
#[derive(Debug, Clone)]
pub struct ScannerPolicy {
    /// Target interval between full surface scans of each disk (default: 30 days).
    pub surface_scan_interval_secs: i64,
    /// Reallocated sector growth since the previous SMART poll that triggers CRITICAL evacuation.
    pub critical_reallocated_delta: u64,
    /// Pending sector growth since the previous SMART poll that triggers CRITICAL evacuation.
    pub critical_pending_delta: u64,
    /// Number of unreadable sectors/blocks during surface scan that triggers CRITICAL evacuation.
    pub critical_bad_sectors: u64,
    /// Whether CRITICAL health automatically triggers `drain_disk` without waiting for user input.
    pub auto_evacuate_on_critical: bool,
}

impl Default for ScannerPolicy {
    fn default() -> Self {
        Self {
            surface_scan_interval_secs: 30 * 24 * 3600, // 30 days
            critical_reallocated_delta: 8,
            critical_pending_delta: 2,
            critical_bad_sectors: 1,
            auto_evacuate_on_critical: true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanAction {
    Healthy,
    WarnOnly,
    EvacuateImmediately,
}

#[derive(Debug, Clone)]
pub struct SurfaceScanResult {
    pub disk_name: String,
    pub bytes_read: u64,
    pub unreadable_blocks: u64,
    pub mode: &'static str,
}

#[derive(Debug, Clone)]
pub struct DiskInspectionReport {
    pub disk_name: String,
    pub smart_health: SmartHealth,
    pub surface_scan: Option<SurfaceScanResult>,
    pub action: ScanAction,
    pub reasons: Vec<String>,
    pub drain_report: Option<DrainReport>,
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Evaluates SMART health *including trend deltas* compared to the previous recorded snapshot.
/// Minor/static issues yield `WarnOnly`; serious or actively worsening issues yield `EvacuateImmediately`.
pub fn evaluate_smart_with_history(
    db: &MetadataDb,
    disk: &DiskRecord,
    rep: &SmartReport,
    policy: &ScannerPolicy,
) -> Result<(ScanAction, Vec<String>)> {
    let prev = db.get_disk_health(disk.disk_id)?;
    let mut reasons = rep.reasons.clone();
    let mut action = match rep.health {
        SmartHealth::Critical => ScanAction::EvacuateImmediately,
        SmartHealth::Warning => ScanAction::WarnOnly,
        SmartHealth::Healthy | SmartHealth::Unavailable => ScanAction::Healthy,
    };

    if let Some(p) = prev {
        let realloc_delta = rep.reallocated_sectors.saturating_sub(p.reallocated_sectors);
        let pending_delta = rep.pending_sectors.saturating_sub(p.pending_sectors);

        if realloc_delta >= policy.critical_reallocated_delta {
            action = ScanAction::EvacuateImmediately;
            reasons.push(format!(
                "Reallocated sectors actively growing (+{realloc_delta} since last check)"
            ));
        } else if realloc_delta > 0 && action == ScanAction::Healthy {
            action = ScanAction::WarnOnly;
            reasons.push(format!("Reallocated sectors increased by +{realloc_delta}"));
        }

        if pending_delta >= policy.critical_pending_delta {
            action = ScanAction::EvacuateImmediately;
            reasons.push(format!(
                "Current pending sectors actively growing (+{pending_delta} since last check)"
            ));
        } else if pending_delta > 0 && action == ScanAction::Healthy {
            action = ScanAction::WarnOnly;
            reasons.push(format!("Pending sectors increased by +{pending_delta}"));
        }
    }

    let ts = unix_now();
    db.upsert_smart_health(
        disk.disk_id,
        rep.health.as_str(),
        rep.temperature_c,
        rep.power_on_hours,
        rep.reallocated_sectors,
        rep.pending_sectors,
        rep.offline_uncorrectable,
        ts,
    )?;

    match action {
        ScanAction::WarnOnly => {
            let msg = format!("SMART WARNING on '{}': {}", disk.name, reasons.join("; "));
            if !db.has_alert_with_exact_message(Some(disk.disk_id), "WARNING", &msg)? {
                db.add_alert(Some(disk.disk_id), "WARNING", &msg, ts)?;
            }
        }
        ScanAction::EvacuateImmediately => {
            let msg = format!("SMART CRITICAL on '{}': {}", disk.name, reasons.join("; "));
            if !db.has_alert_with_exact_message(Some(disk.disk_id), "CRITICAL", &msg)? {
                db.add_alert(Some(disk.disk_id), "CRITICAL", &msg, ts)?;
            }
        }
        ScanAction::Healthy => {}
    }

    Ok((action, reasons))
}

/// Performs a surface scan on a disk:
/// - If `raw_device_path` is provided and readable (e.g. `\\.\PhysicalDrive4` under LocalSystem
///   or `/dev/sdd` under root), sequentially reads raw sectors across the entire platter.
/// - Otherwise falls back to a full file-surface read scan across every file and `.poolpar`
///   on the disk (works without admin elevation and in simulated test environments).
pub fn surface_scan_disk(
    db: &MetadataDb,
    disk: &DiskRecord,
    raw_device_path: Option<&str>,
    max_bytes: Option<u64>,
) -> Result<SurfaceScanResult> {
    surface_scan_disk_with_progress(db, disk, raw_device_path, max_bytes, None, |_, _| {})
}

/// Cancellable surface scan with live progress callback `on_progress(bytes_read, unreadable_blocks)`.
pub fn surface_scan_disk_with_progress<F>(
    db: &MetadataDb,
    disk: &DiskRecord,
    raw_device_path: Option<&str>,
    max_bytes: Option<u64>,
    cancel: Option<&AtomicBool>,
    mut on_progress: F,
) -> Result<SurfaceScanResult>
where
    F: FnMut(u64, u64),
{
    surface_scan_disk_with_idle_pause(
        db,
        disk,
        raw_device_path,
        max_bytes,
        cancel,
        || false,
        |b, bad, _paused| on_progress(b, bad),
    )
}

/// Directive returned by the scanner's pause/yield predicate during a resumable surface scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanPauseAction {
    /// Continue scanning normally.
    Continue,
    /// Pool-wide pause (e.g., parity sync or scrub is active): save checkpoint and wait in place
    /// until the pool-wide activity finishes, then resume right where we left off.
    PauseWait,
    /// Single-disk busy (another process is reading/writing this specific disk): save checkpoint
    /// and yield this disk immediately so the worker thread can switch to another idle disk.
    YieldDisk,
}

/// Completion state of a resumable surface scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SurfaceScanOutcome {
    /// Full scan completed (`last_surface_scan_at` recorded, checkpoint reset to 0).
    Completed,
    /// Yielded because this individual disk became busy (checkpoint saved; will resume first when idle).
    YieldedBusy,
    /// Cancelled by the user (checkpoint saved so a future scan can still resume if desired).
    Cancelled,
}

/// Resumable, checkpointed surface scan with distinct pool-wide pause vs. single-disk yield:
/// - Resumes from `resume_offset` (aligned to 1 MiB for raw devices, or deterministic sorted
///   file walk for file-surface fallback).
/// - Periodically persists progress every 256 MiB and immediately on pause/yield/cancel so
///   partially scanned disks NEVER lose their progress.
pub fn surface_scan_disk_resumable<B, F>(
    db: &MetadataDb,
    disk: &DiskRecord,
    raw_device_path: Option<&str>,
    resume_offset: u64,
    initial_bad_sectors: u64,
    max_bytes: Option<u64>,
    cancel: Option<&AtomicBool>,
    pause_action: B,
    mut on_progress: F,
) -> Result<(SurfaceScanResult, SurfaceScanOutcome)>
where
    B: Fn() -> ScanPauseAction,
    F: FnMut(u64, u64, bool),
{
    const BUF_SIZE: usize = 1024 * 1024; // 1 MiB sequential read buffer
    const CHECKPOINT_STEP: u64 = 256 * 1024 * 1024; // Persist progress every 256 MiB
    let mut buf = vec![0u8; BUF_SIZE];
    let aligned_start = (resume_offset / (BUF_SIZE as u64)) * (BUF_SIZE as u64);
    let mut bytes_read = aligned_start;
    let mut last_checkpoint = aligned_start;
    let mut unreadable_blocks = initial_bad_sectors;
    let mut outcome = SurfaceScanOutcome::Completed;

    let mut save_ckpt = |bytes: u64, bad: u64| {
        // Avoid leaving noisy 0.0% "In Progress" checkpoints if a disk yielded seconds after starting
        let persisted = if bytes < 16 * 1024 * 1024 { 0 } else { bytes };
        let _ = db.update_surface_scan_progress(disk.disk_id, persisted, bad);
    };

    let mode = if let Some(dev) = raw_device_path {
        if let Ok(mut f) = File::open(Path::new(dev)) {
            if aligned_start > 0 {
                if f.seek(SeekFrom::Start(aligned_start)).is_err() {
                    bytes_read = 0;
                    last_checkpoint = 0;
                }
            }
            let limit = max_bytes.unwrap_or(u64::MAX);
            while bytes_read < limit {
                if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                    save_ckpt(bytes_read, unreadable_blocks);
                    outcome = SurfaceScanOutcome::Cancelled;
                    break;
                }
                match pause_action() {
                    ScanPauseAction::Continue => {}
                    ScanPauseAction::YieldDisk => {
                        save_ckpt(bytes_read, unreadable_blocks);
                        outcome = SurfaceScanOutcome::YieldedBusy;
                        break;
                    }
                    ScanPauseAction::PauseWait => {
                        save_ckpt(bytes_read, unreadable_blocks);
                        last_checkpoint = bytes_read;
                        loop {
                            on_progress(bytes_read, unreadable_blocks, true);
                            if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                                outcome = SurfaceScanOutcome::Cancelled;
                                break;
                            }
                            match pause_action() {
                                ScanPauseAction::Continue => break,
                                ScanPauseAction::YieldDisk => {
                                    outcome = SurfaceScanOutcome::YieldedBusy;
                                    break;
                                }
                                ScanPauseAction::PauseWait => {
                                    std::thread::sleep(std::time::Duration::from_millis(500));
                                }
                            }
                        }
                        if outcome != SurfaceScanOutcome::Completed {
                            break;
                        }
                    }
                }
                match f.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        bytes_read += n as u64;
                        if bytes_read.saturating_sub(last_checkpoint) >= CHECKPOINT_STEP {
                            save_ckpt(bytes_read, unreadable_blocks);
                            last_checkpoint = bytes_read;
                        }
                        on_progress(bytes_read, unreadable_blocks, false);
                    }
                    Err(e) => {
                        // Windows raw PhysicalDrive reads require sector-aligned lengths; if the
                        // remaining tail of the disk is < 1 MiB (e.g. 3 TB = 2794.52 GiB), a 1 MiB
                        // read at EOF returns ERROR_INVALID_PARAMETER (87) / ERROR_SECTOR_NOT_FOUND (27)
                        // / ERROR_HANDLE_EOF (38) instead of Ok(0). Step down to 4 KiB sector reads
                        // at the tail so we never flag the end of a healthy disk as a bad sector!
                        let near_eof = disk.capacity_bytes > 0
                            && bytes_read.saturating_add(BUF_SIZE as u64) >= disk.capacity_bytes;
                        let is_eof_err = matches!(e.raw_os_error(), Some(27 | 38 | 87));
                        if near_eof || is_eof_err {
                            let mut small = [0u8; 4096];
                            let _ = f.seek(SeekFrom::Start(bytes_read));
                            loop {
                                match f.read(&mut small) {
                                    Ok(0) => break,
                                    Ok(n) => bytes_read += n as u64,
                                    Err(_) => break,
                                }
                            }
                            on_progress(bytes_read, unreadable_blocks, false);
                            break;
                        }
                        // Genuine unreadable sector mid-disk: record it, skip past this 1 MiB
                        // block, and continue scanning the rest of the platter!
                        unreadable_blocks += 1;
                        bytes_read = bytes_read.saturating_add(BUF_SIZE as u64);
                        save_ckpt(bytes_read, unreadable_blocks);
                        last_checkpoint = bytes_read;
                        on_progress(bytes_read, unreadable_blocks, false);
                        if f.seek(SeekFrom::Start(bytes_read)).is_err() {
                            break;
                        }
                    }
                }
            }
            "raw-device"
        } else {
            outcome = scan_files_surface_resumable(
                &disk.mount_path,
                &mut buf,
                aligned_start,
                &mut bytes_read,
                &mut last_checkpoint,
                &mut unreadable_blocks,
                cancel,
                &pause_action,
                &mut save_ckpt,
                &mut on_progress,
            );
            "file-surface"
        }
    } else {
        outcome = scan_files_surface_resumable(
            &disk.mount_path,
            &mut buf,
            aligned_start,
            &mut bytes_read,
            &mut last_checkpoint,
            &mut unreadable_blocks,
            cancel,
            &pause_action,
            &mut save_ckpt,
            &mut on_progress,
        );
        "file-surface"
    };

    if outcome == SurfaceScanOutcome::Completed {
        let ts = unix_now();
        db.record_surface_scan(disk.disk_id, unreadable_blocks, ts)?;
    }

    Ok((
        SurfaceScanResult {
            disk_name: disk.name.clone(),
            bytes_read,
            unreadable_blocks,
            mode,
        },
        outcome,
    ))
}

#[allow(clippy::too_many_arguments)]
fn scan_files_surface_resumable<B, S, F>(
    root: &Path,
    buf: &mut [u8],
    resume_offset: u64,
    bytes_read: &mut u64,
    last_checkpoint: &mut u64,
    unreadable_blocks: &mut u64,
    cancel: Option<&AtomicBool>,
    pause_action: &B,
    save_ckpt: &mut S,
    on_progress: &mut F,
) -> SurfaceScanOutcome
where
    B: Fn() -> ScanPauseAction,
    S: FnMut(u64, u64),
    F: FnMut(u64, u64, bool),
{
    const CHECKPOINT_STEP: u64 = 256 * 1024 * 1024;
    let mut skipped = 0u64;
    *bytes_read = 0;

    for entry in WalkDir::new(root).sort_by_file_name().into_iter().flatten() {
        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            save_ckpt(*bytes_read, *unreadable_blocks);
            return SurfaceScanOutcome::Cancelled;
        }
        if !entry.file_type().is_file() {
            continue;
        }
        let file_len = entry.metadata().map(|m| m.len()).unwrap_or(0);
        if skipped + file_len <= resume_offset {
            skipped += file_len;
            *bytes_read = skipped;
            continue;
        }
        let seek_into = resume_offset.saturating_sub(skipped);
        skipped += seek_into;
        *bytes_read = skipped;

        let Ok(mut f) = File::open(entry.path()) else {
            *unreadable_blocks += 1;
            on_progress(*bytes_read, *unreadable_blocks, false);
            continue;
        };
        if seek_into > 0 {
            let _ = f.seek(SeekFrom::Start(seek_into));
        }
        loop {
            if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                save_ckpt(*bytes_read, *unreadable_blocks);
                return SurfaceScanOutcome::Cancelled;
            }
            match pause_action() {
                ScanPauseAction::Continue => {}
                ScanPauseAction::YieldDisk => {
                    save_ckpt(*bytes_read, *unreadable_blocks);
                    return SurfaceScanOutcome::YieldedBusy;
                }
                ScanPauseAction::PauseWait => {
                    save_ckpt(*bytes_read, *unreadable_blocks);
                    *last_checkpoint = *bytes_read;
                    loop {
                        on_progress(*bytes_read, *unreadable_blocks, true);
                        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                            return SurfaceScanOutcome::Cancelled;
                        }
                        match pause_action() {
                            ScanPauseAction::Continue => break,
                            ScanPauseAction::YieldDisk => return SurfaceScanOutcome::YieldedBusy,
                            ScanPauseAction::PauseWait => {
                                std::thread::sleep(std::time::Duration::from_millis(500));
                            }
                        }
                    }
                }
            }
            match f.read(buf) {
                Ok(0) => break,
                Ok(n) => {
                    *bytes_read += n as u64;
                    skipped = *bytes_read;
                    if bytes_read.saturating_sub(*last_checkpoint) >= CHECKPOINT_STEP {
                        save_ckpt(*bytes_read, *unreadable_blocks);
                        *last_checkpoint = *bytes_read;
                    }
                    on_progress(*bytes_read, *unreadable_blocks, false);
                }
                Err(_) => {
                    *unreadable_blocks += 1;
                    save_ckpt(*bytes_read, *unreadable_blocks);
                    on_progress(*bytes_read, *unreadable_blocks, false);
                    break;
                }
            }
        }
    }
    SurfaceScanOutcome::Completed
}

/// Like [`surface_scan_disk_with_progress`], pausing cleanly whenever `is_busy()` returns `true`
/// (e.g., when another process reads or writes the disk) and resuming once the disk is idle again.
pub fn surface_scan_disk_with_idle_pause<B, F>(
    db: &MetadataDb,
    disk: &DiskRecord,
    raw_device_path: Option<&str>,
    max_bytes: Option<u64>,
    cancel: Option<&AtomicBool>,
    is_busy: B,
    mut on_progress: F,
) -> Result<SurfaceScanResult>
where
    B: Fn() -> bool,
    F: FnMut(u64, u64, bool),
{
    let mut buf = vec![0u8; 1024 * 1024]; // 1 MiB sequential read buffer
    let mut bytes_read = 0u64;
    let mut unreadable_blocks = 0u64;
    let mut cancelled = false;

    let mode = if let Some(dev) = raw_device_path {
        if let Ok(mut f) = File::open(Path::new(dev)) {
            let limit = max_bytes.unwrap_or(u64::MAX);
            while bytes_read < limit {
                if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                    cancelled = true;
                    break;
                }
                while is_busy() {
                    on_progress(bytes_read, unreadable_blocks, true);
                    if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                        cancelled = true;
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(250));
                }
                if cancelled {
                    break;
                }
                match f.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        bytes_read += n as u64;
                        on_progress(bytes_read, unreadable_blocks, false);
                    }
                    Err(_) => {
                        unreadable_blocks += 1;
                        on_progress(bytes_read, unreadable_blocks, false);
                        break;
                    }
                }
            }
            "raw-device"
        } else {
            cancelled = scan_files_surface(
                &disk.mount_path,
                &mut buf,
                &mut bytes_read,
                &mut unreadable_blocks,
                cancel,
                &is_busy,
                &mut on_progress,
            );
            "file-surface"
        }
    } else {
        cancelled = scan_files_surface(
            &disk.mount_path,
            &mut buf,
            &mut bytes_read,
            &mut unreadable_blocks,
            cancel,
            &is_busy,
            &mut on_progress,
        );
        "file-surface"
    };

    if !cancelled {
        let ts = unix_now();
        db.record_surface_scan(disk.disk_id, unreadable_blocks, ts)?;
    }

    Ok(SurfaceScanResult {
        disk_name: disk.name.clone(),
        bytes_read,
        unreadable_blocks,
        mode,
    })
}

fn scan_files_surface<B, F>(
    root: &Path,
    buf: &mut [u8],
    bytes_read: &mut u64,
    unreadable_blocks: &mut u64,
    cancel: Option<&AtomicBool>,
    is_busy: &B,
    on_progress: &mut F,
) -> bool
where
    B: Fn() -> bool,
    F: FnMut(u64, u64, bool),
{
    for entry in WalkDir::new(root).into_iter().flatten() {
        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            return true;
        }
        if !entry.file_type().is_file() {
            continue;
        }
        let Ok(mut f) = File::open(entry.path()) else {
            *unreadable_blocks += 1;
            on_progress(*bytes_read, *unreadable_blocks, false);
            continue;
        };
        loop {
            if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                return true;
            }
            while is_busy() {
                on_progress(*bytes_read, *unreadable_blocks, true);
                if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                    return true;
                }
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
            match f.read(buf) {
                Ok(0) => break,
                Ok(n) => {
                    *bytes_read += n as u64;
                    on_progress(*bytes_read, *unreadable_blocks, false);
                }
                Err(_) => {
                    *unreadable_blocks += 1;
                    on_progress(*bytes_read, *unreadable_blocks, false);
                    break;
                }
            }
        }
    }
    false
}

/// Runs a complete StableBit-Scanner-style check on a single disk:
/// 1. Polls SMART (if a `device_path` is configured) and evaluates trend deltas
/// 2. Runs a surface scan if due (>= 30 days since last scan) or `force_surface_scan` is true
/// 3. If `EvacuateImmediately` and `policy.auto_evacuate_on_critical` is enabled,
///    immediately evacuates the disk via `drain_disk` (zero parity recalc, reconstructing
///    any unreadable chunks from parity)!
pub fn inspect_disk(
    db: &MetadataDb,
    disk: &DiskRecord,
    policy: &ScannerPolicy,
    force_surface_scan: bool,
    injected_smart: Option<&SmartReport>,
    injected_bad_sectors: Option<u64>,
) -> Result<DiskInspectionReport> {
    let health_rec = db.get_disk_health(disk.disk_id)?;
    let device_path = health_rec.as_ref().and_then(|h| h.device_path.clone());
    let now = unix_now();

    let mut action = ScanAction::Healthy;
    let mut smart_health = SmartHealth::Unavailable;
    let mut reasons = Vec::new();

    // 1. SMART check (live via smartctl if device_path set, or injected for tests)
    let smart_opt = if let Some(s) = injected_smart {
        Some(s.clone())
    } else if let Some(ref dev) = device_path {
        crate::smart::poll_smartctl_if_awake(dev).ok().flatten()
    } else {
        None
    };

    if let Some(smart_rep) = smart_opt {
        smart_health = smart_rep.health;
        let (smart_action, smart_reasons) =
            evaluate_smart_with_history(db, disk, &smart_rep, policy)?;
        action = smart_action;
        reasons.extend(smart_reasons);
    }

    // 2. Surface scan if overdue (>= 30 days) or explicitly requested
    let last_scan = health_rec.and_then(|h| h.last_surface_scan_at).unwrap_or(0);
    let scan_due = force_surface_scan || (now - last_scan >= policy.surface_scan_interval_secs);

    let surface_scan = if scan_due {
        let mut res = surface_scan_disk(db, disk, device_path.as_deref(), None)?;
        if let Some(extra_bad) = injected_bad_sectors {
            res.unreadable_blocks += extra_bad;
            db.record_surface_scan(disk.disk_id, res.unreadable_blocks, now)?;
        }
        if res.unreadable_blocks >= policy.critical_bad_sectors {
            action = ScanAction::EvacuateImmediately;
            let msg = format!(
                "Surface scan found {} unreadable block(s) on '{}'",
                res.unreadable_blocks, disk.name
            );
            reasons.push(msg.clone());
            db.add_alert(Some(disk.disk_id), "CRITICAL", &msg, now)?;
        }
        Some(res)
    } else {
        None
    };

    // 3. Immediate pre-emptive evacuation on CRITICAL health (no waiting for user intervention!)
    let drain_report = if action == ScanAction::EvacuateImmediately
        && policy.auto_evacuate_on_critical
        && disk.state == DiskState::Active
    {
        let rep = drain_disk(db, &disk.name)?;
        let msg = format!(
            "Auto-evacuated '{}' due to CRITICAL disk health: {} data, {} .poolpar chunks moved ({} reconstructed from parity)",
            disk.name, rep.data_chunks_moved, rep.parity_chunks_moved, rep.chunks_reconstructed_from_parity
        );
        db.add_alert(Some(disk.disk_id), "INFO", &msg, unix_now())?;
        Some(rep)
    } else {
        None
    };

    Ok(DiskInspectionReport {
        disk_name: disk.name.clone(),
        smart_health,
        surface_scan,
        action,
        reasons,
        drain_report,
    })
}

/// Scans the next overdue ACTIVE disk (rolling 30-day cycle) plus SMART checks across all active disks.
pub fn run_scanner_cycle(
    db: &MetadataDb,
    policy: &ScannerPolicy,
    force_all_surface_scans: bool,
) -> Result<Vec<DiskInspectionReport>> {
    let mut reports = Vec::new();
    let disks = db.list_disks()?;
    for disk in disks {
        if disk.state != DiskState::Active {
            continue;
        }
        let rep = inspect_disk(db, &disk, policy, force_all_surface_scans, None, None)?;
        reports.push(rep);
    }
    Ok(reports)
}
