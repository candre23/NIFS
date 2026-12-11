use std::collections::HashMap;
use std::path::Path;
use std::time::UNIX_EPOCH;
use walkdir::WalkDir;

use crate::config::PoolConfig;
use crate::db::{DiskRecord, DiskState, FileState, MetadataDb};
use crate::error::Result;

#[derive(Debug, Default, Clone)]
pub struct ScanReport {
    pub new_files: usize,
    pub modified_files: usize,
    pub deleted_files: usize,
    pub moved_files: usize,
    pub unchanged_files: usize,
}

/// Scans all ACTIVE/DRAINING disks in-place, updating the `files` table with
/// NEW, MODIFIED, and DELETED states without modifying any user files on disk.
pub fn scan_pool(db: &MetadataDb, cfg: &PoolConfig) -> Result<ScanReport> {
    scan_pool_with_progress(db, cfg, None, |_, _, _, _| {})
}

/// Like [`scan_pool`], scanning disks in parallel (up to 12 concurrent disk walks while
/// keeping SQLite writes single-threaded on the caller thread), supporting cooperative
/// cancellation, and emitting `(disks_done, disks_total, current_disk_name, files_checked_so_far)`.
pub fn scan_pool_with_progress<F>(
    db: &MetadataDb,
    cfg: &PoolConfig,
    cancel: Option<&std::sync::atomic::AtomicBool>,
    mut on_progress: F,
) -> Result<ScanReport>
where
    F: FnMut(usize, usize, &str, usize),
{
    let mut report = ScanReport::default();
    let active_disks: Vec<DiskRecord> = db
        .list_disks()?
        .into_iter()
        .filter(|d| d.state != DiskState::Offline && d.state != DiskState::Retired)
        .collect();
    let total = active_disks.len();
    if total == 0 {
        return Ok(report);
    }

    on_progress(0, total, "starting parallel scan...", 0);

    let concurrency = total.min(4);
    let next_idx = std::sync::atomic::AtomicUsize::new(0);
    let (tx, rx) = std::sync::mpsc::channel::<(usize, Result<Vec<(String, u64, i64)>>)>();

    let mut total_checked = 0usize;
    let mut done_count = 0usize;
    let mut first_err: Option<crate::error::NifsError> = None;

    std::thread::scope(|s| {
        for _ in 0..concurrency {
            let tx_w = tx.clone();
            let disks_ref = &active_disks;
            let next_ref = &next_idx;
            let excludes = &cfg.excludes;
            s.spawn(move || loop {
                if cancel.map_or(false, |c| c.load(std::sync::atomic::Ordering::Relaxed)) {
                    break;
                }
                let i = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if i >= disks_ref.len() {
                    break;
                }
                let res = walk_disk_files(&disks_ref[i], excludes, cancel);
                let _ = tx_w.send((i, res));
            });
        }
        drop(tx);

        for (i, walk_res) in rx {
            if cancel.map_or(false, |c| c.load(std::sync::atomic::Ordering::Relaxed)) {
                break;
            }
            let disk = &active_disks[i];
            match walk_res {
                Ok(walked) => {
                    match apply_walked_files_to_db(db, disk, walked) {
                        Ok(disk_report) => {
                            total_checked += disk_report.new_files
                                + disk_report.modified_files
                                + disk_report.moved_files
                                + disk_report.unchanged_files;
                            report.new_files += disk_report.new_files;
                            report.modified_files += disk_report.modified_files;
                            report.deleted_files += disk_report.deleted_files;
                            report.moved_files += disk_report.moved_files;
                            report.unchanged_files += disk_report.unchanged_files;
                            done_count += 1;
                            on_progress(done_count, total, &disk.name, total_checked);
                        }
                        Err(e) => {
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                            break;
                        }
                    }
                }
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                    break;
                }
            }
        }
    });

    if let Some(e) = first_err {
        return Err(e);
    }

    Ok(report)
}

fn walk_disk_files(
    disk: &DiskRecord,
    excludes: &[String],
    cancel: Option<&std::sync::atomic::AtomicBool>,
) -> Result<Vec<(String, u64, i64)>> {
    let data_root = disk.data_root_abs();
    // Gently wait for spun-down HDDs to spin up (up to 21s: 3s, 6s, 12s) before walking
    const BACKOFF_SECS: [u64; 3] = [3, 6, 12];
    for (attempt, &wait) in BACKOFF_SECS.iter().enumerate() {
        match std::fs::read_dir(&data_root) {
            Ok(_) => break,
            Err(e) if matches!(e.raw_os_error(), Some(11 | 16 | 21 | 170 | 1117 | 1167)) => {
                if cancel.map_or(false, |c| c.load(std::sync::atomic::Ordering::Relaxed)) {
                    return Ok(Vec::new());
                }
                eprintln!(
                    "[nifs] Waiting {}s for disk '{}' to spin up ({}/{})...",
                    wait,
                    disk.name,
                    attempt + 1,
                    BACKOFF_SECS.len()
                );
                std::thread::sleep(std::time::Duration::from_secs(wait));
            }
            Err(_) => break,
        }
    }
    if !data_root.exists() {
        return Ok(Vec::new());
    }

    for walk_attempt in 0..2 {
        let walker = WalkDir::new(&data_root).into_iter().filter_entry(|entry| {
            if entry.depth() == 0 {
                return true;
            }
            let name = entry.file_name().to_string_lossy();
            !is_excluded(&name, excludes)
        });

        let mut out = Vec::new();
        let mut counter = 0usize;
        let mut transient_not_ready = false;
        for entry in walker {
            counter += 1;
            if counter % 500 == 0
                && cancel.map_or(false, |c| c.load(std::sync::atomic::Ordering::Relaxed))
            {
                break;
            }
            let entry = match entry {
                Ok(e) => e,
                Err(err) => {
                    if let Some(io_e) = err.io_error() {
                        let code = io_e.raw_os_error().unwrap_or(0);
                        // Transient ERROR_NOT_READY (21) can happen if a drive is still finishing
                        // spin-up from standby; wait briefly and retry the walk once before failing.
                        if code == 21 && walk_attempt == 0 {
                            eprintln!(
                                "[nifs] Disk '{}' returned ERROR_NOT_READY during directory scan — waiting 5s for spin-up and retrying...",
                                disk.name
                            );
                            std::thread::sleep(std::time::Duration::from_secs(5));
                            transient_not_ready = true;
                            break;
                        }
                        if matches!(code, 5 | 19 | 21 | 23 | 31 | 1117 | 1167) {
                            let p = err
                                .path()
                                .map(|p| p.display().to_string())
                                .unwrap_or_else(|| data_root.display().to_string());
                            return Err(crate::error::NifsError::Disk(format!(
                                "Disk '{}' ({}) failed during directory scan on '{}': {}",
                                disk.name,
                                disk.mount_path.display(),
                                p,
                                io_e
                            )));
                        }
                    }
                    continue;
                }
            };
            if !entry.file_type().is_file() {
                continue;
            }
            let rel = match entry.path().strip_prefix(&data_root) {
                Ok(p) => normalize_rel_path(p),
                Err(_) => continue,
            };
            let meta = entry.metadata().map_err(|e| {
                crate::error::NifsError::Disk(format!(
                    "Disk '{}' ({}) failed reading metadata for '{}': {}",
                    disk.name,
                    disk.mount_path.display(),
                    entry.path().display(),
                    e
                ))
            })?;
            let size = meta.len();
            let mtime_ns = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_nanos() as i64)
                .unwrap_or(0);
            out.push((rel, size, mtime_ns));
        }
        if !transient_not_ready {
            return Ok(out);
        }
    }
    Ok(Vec::new())
}

fn apply_walked_files_to_db(
    db: &MetadataDb,
    disk: &DiskRecord,
    walked: Vec<(String, u64, i64)>,
) -> Result<ScanReport> {
    let mut report = ScanReport::default();
    let existing_list = db.list_files_for_disk(disk.disk_id)?;
    let mut existing: HashMap<String, (i64, u64, i64, FileState)> = existing_list
        .into_iter()
        .map(|f| (f.rel_path, (f.file_id, f.size_bytes, f.mtime_ns, f.state)))
        .collect();

    db.conn().execute_batch("BEGIN IMMEDIATE")?;
    let res: Result<()> = (|| {
        let mut unmatched_new: Vec<(String, u64, i64)> = Vec::new();
        for (rel, size, mtime_ns) in walked {
            if let Some((_file_id, old_size, old_mtime, old_state)) = existing.remove(&rel) {
                if old_size == size && old_mtime == mtime_ns {
                    match old_state {
                        FileState::Clean => report.unchanged_files += 1,
                        FileState::New => report.new_files += 1,
                        FileState::Modified => report.modified_files += 1,
                        FileState::Deleted => {
                            db.upsert_file(disk.disk_id, &rel, size, mtime_ns, FileState::New)?;
                            report.new_files += 1;
                        }
                    }
                } else {
                    db.upsert_file(disk.disk_id, &rel, size, mtime_ns, FileState::Modified)?;
                    report.modified_files += 1;
                }
            } else {
                unmatched_new.push((rel, size, mtime_ns));
            }
        }

        // Zero-recalc same-disk move/rename detection:
        // Parity depends only on (disk_id, chunk_id, chunk_offset, bytes) — never on folder path.
        // Stage A: Folder moves — match CLEAN missing files with identical (basename, size, mtime_ns).
        let mut still_unmatched: Vec<(String, u64, i64)> = Vec::new();
        if !unmatched_new.is_empty() && !existing.is_empty() {
            let mut by_name_size_mtime: HashMap<(String, u64, i64), Vec<(String, i64)>> =
                HashMap::new();
            for (old_rel, &(fid, sz, mt, st)) in &existing {
                if st == FileState::Clean && sz > 0 {
                    by_name_size_mtime
                        .entry((basename_lower(old_rel), sz, mt))
                        .or_default()
                        .push((old_rel.clone(), fid));
                }
            }
            for (rel, size, mtime_ns) in unmatched_new {
                if size > 0 {
                    if let Some(cands) =
                        by_name_size_mtime.get_mut(&(basename_lower(&rel), size, mtime_ns))
                    {
                        if let Some((old_rel, fid)) = cands.pop() {
                            existing.remove(&old_rel);
                            db.rename_file_path(fid, &rel)?;
                            report.moved_files += 1;
                            continue;
                        }
                    }
                }
                still_unmatched.push((rel, size, mtime_ns));
            }
        } else {
            still_unmatched = unmatched_new;
        }

        // Stage B: File renames — match CLEAN missing files with unique (size, mtime_ns) on this disk.
        if !still_unmatched.is_empty() && !existing.is_empty() {
            let mut new_counts: HashMap<(u64, i64), usize> = HashMap::new();
            for &(_, sz, mt) in &still_unmatched {
                if sz > 0 && mt != 0 {
                    *new_counts.entry((sz, mt)).or_insert(0) += 1;
                }
            }
            let mut by_size_mtime: HashMap<(u64, i64), Vec<(String, i64)>> = HashMap::new();
            for (old_rel, &(fid, sz, mt, st)) in &existing {
                if st == FileState::Clean && sz > 0 && mt != 0 {
                    by_size_mtime
                        .entry((sz, mt))
                        .or_default()
                        .push((old_rel.clone(), fid));
                }
            }
            for (rel, size, mtime_ns) in still_unmatched {
                let is_unique_match = size > 0
                    && mtime_ns != 0
                    && new_counts.get(&(size, mtime_ns)) == Some(&1)
                    && by_size_mtime
                        .get(&(size, mtime_ns))
                        .map(|v| v.len() == 1)
                        .unwrap_or(false);
                if is_unique_match {
                    if let Some(mut cands) = by_size_mtime.remove(&(size, mtime_ns)) {
                        if let Some((old_rel, fid)) = cands.pop() {
                            existing.remove(&old_rel);
                            db.rename_file_path(fid, &rel)?;
                            report.moved_files += 1;
                            continue;
                        }
                    }
                }
                db.upsert_file(disk.disk_id, &rel, size, mtime_ns, FileState::New)?;
                report.new_files += 1;
            }
        } else {
            for (rel, size, mtime_ns) in still_unmatched {
                db.upsert_file(disk.disk_id, &rel, size, mtime_ns, FileState::New)?;
                report.new_files += 1;
            }
        }

        for (_rel, (file_id, _size, _mtime, old_state)) in existing {
            if old_state != FileState::Deleted {
                db.set_file_state(file_id, FileState::Deleted)?;
                report.deleted_files += 1;
            }
        }
        Ok(())
    })();

    match res {
        Ok(()) => db.conn().execute_batch("COMMIT")?,
        Err(e) => {
            let _ = db.conn().execute_batch("ROLLBACK");
            return Err(e);
        }
    }
    Ok(report)
}

pub fn scan_disk(db: &MetadataDb, cfg: &PoolConfig, disk: &DiskRecord) -> Result<ScanReport> {
    let data_root = disk.data_root_abs();
    if !data_root.exists() {
        return Ok(ScanReport::default());
    }
    let walked = walk_disk_files(disk, &cfg.excludes, None)?;
    apply_walked_files_to_db(db, disk, walked)
}

/// Auto-detects a DrivePool `PoolPart.<guid>` folder inside `mount_path` if present,
/// or an existing `NIFSData` folder. For fresh disks with neither, returns `""`
/// (callers such as the Web UI can explicitly pass `NIFSData` to isolate pooled files
/// from pre-existing non-pooled data on the disk).
pub fn detect_data_root_rel(mount_path: &Path) -> String {
    if let Ok(entries) = std::fs::read_dir(mount_path) {
        let mut has_nifs_data = false;
        for entry in entries.flatten() {
            if let Ok(ft) = entry.file_type() {
                if ft.is_dir() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if name.starts_with("PoolPart.") {
                        return name;
                    }
                    if name == crate::config::DEFAULT_DATA_ROOT_NAME {
                        has_nifs_data = true;
                    }
                }
            }
        }
        if has_nifs_data {
            return crate::config::DEFAULT_DATA_ROOT_NAME.to_string();
        }
    }
    String::new()
}

fn is_excluded(name: &str, excludes: &[String]) -> bool {
    let lower = name.to_ascii_lowercase();
    for ex in excludes {
        let ex_l = ex.to_ascii_lowercase();
        if lower == ex_l || lower.starts_with(&ex_l) {
            return true;
        }
    }
    false
}

/// Uses forward slashes in the DB for cross-platform portability (Windows <-> Linux).
pub fn normalize_rel_path(rel: &Path) -> String {
    rel.to_string_lossy().replace('\\', "/")
}

fn basename_lower(rel: &str) -> String {
    rel.rsplit('/').next().unwrap_or(rel).to_ascii_lowercase()
}
