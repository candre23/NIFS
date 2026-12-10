use std::collections::HashSet;
use std::path::{Path, PathBuf};
use uuid::Uuid;

use crate::allocator::{set_pool_parity, AllocationReport};
use crate::config::{DiskMarker, PoolConfig, META_DIR_NAME};
use crate::db::{ChunkKind, DiskRecord, DiskState, MetadataDb, StripeState};
use crate::error::{Result, NifsError};
use crate::indexer::{detect_data_root_rel, scan_pool, ScanReport};
use crate::parity::{
    recover_disk, scrub_partial, scrub_pool, sync_dirty_stripes, RecoveryReport, ScrubReport,
    SyncReport,
};
use crate::rebalance::{
    drain_disk, move_chunk_group_zero_recalc, DrainReport, RebalanceReport,
};
use crate::scanner::{run_scanner_cycle, DiskInspectionReport, ScannerPolicy};

#[derive(Debug, Clone)]
pub struct PoolStatus {
    pub config: PoolConfig,
    pub disks: Vec<DiskRecord>,
    pub total_stripes: usize,
    pub clean_stripes: usize,
    pub dirty_stripes: usize,
    pub total_data_chunks: usize,
    pub total_parity_chunks: usize,
}

#[derive(Debug, Clone)]
pub enum DedupeKeepPolicy {
    MostFreeSpace,
    NewestMtime,
    PreferDisk(String),
}

#[derive(Debug, Clone, Default)]
pub struct DedupeProgress {
    pub groups_done: usize,
    pub groups_total: usize,
    pub files_removed: usize,
    pub bytes_reclaimed: u64,
    pub conflicts_found: usize,
}

#[derive(Debug, Clone, Default)]
pub struct DedupeReport {
    pub dry_run: bool,
    pub groups_scanned: usize,
    pub files_removed: usize,
    pub bytes_reclaimed: u64,
    pub conflicts_found: usize,
    pub conflict_paths: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct FullSyncReport {
    pub scan: ScanReport,
    pub allocation: AllocationReport,
    pub sync: SyncReport,
    pub db_backups_written: usize,
}

pub struct NifsPool {
    db: MetadataDb,
    config: PoolConfig,
}

impl NifsPool {
    /// Initializes a brand-new NIFS metadata database.
    pub fn init(db_path: &Path, config: PoolConfig) -> Result<Self> {
        config.validate()?;
        let db = MetadataDb::open(db_path)?;
        if db.load_config()?.is_some() {
            return Err(NifsError::Config(format!(
                "pool already initialized at {}",
                db_path.display()
            )));
        }
        db.save_config(&config)?;
        Ok(Self { db, config })
    }

    /// Opens an existing NIFS metadata database.
    pub fn open(db_path: &Path) -> Result<Self> {
        if !db_path.exists() {
            return Err(NifsError::PathNotFound(db_path.to_path_buf()));
        }
        let db = MetadataDb::open(db_path)?;
        let config = db
            .load_config()?
            .ok_or_else(|| NifsError::Config("missing pool config in database".into()))?;
        Ok(Self { db, config })
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    pub fn db(&self) -> &MetadataDb {
        &self.db
    }

    /// Registers a disk in the pool and writes `.nifs-disk.json`.
    /// If `data_root_rel` is `None`, auto-detects `PoolPart.<guid>` (for DrivePool adoption)
    /// or defaults to the disk root `""`.
    pub fn add_disk(
        &self,
        name: &str,
        mount_path: &Path,
        data_root_rel: Option<&str>,
        capacity_bytes: u64,
        max_fill_pct: Option<f64>,
    ) -> Result<DiskRecord> {
        self.add_disk_with_options(name, mount_path, data_root_rel, capacity_bytes, max_fill_pct, false)
    }

    /// Like [`add_disk`], but if `force_adopt` is `true` and the disk carries a `.nifs-disk.json`
    /// from a different pool, clears the previous pool's marker and `.nifs-parity`/`.nifs-meta`
    /// folders (leaving all user files in `NIFSData/` or `PoolPart.*` untouched) and adopts the
    /// disk into this pool.
    pub fn add_disk_with_options(
        &self,
        name: &str,
        mount_path: &Path,
        data_root_rel: Option<&str>,
        capacity_bytes: u64,
        max_fill_pct: Option<f64>,
        force_adopt: bool,
    ) -> Result<DiskRecord> {
        if !mount_path.exists() {
            return Err(NifsError::PathNotFound(mount_path.to_path_buf()));
        }
        let rel = match data_root_rel {
            Some(r) => r.to_string(),
            None => detect_data_root_rel(mount_path),
        };
        if !rel.is_empty() {
            let abs_data_root = mount_path.join(&rel);
            if !abs_data_root.exists() {
                std::fs::create_dir_all(&abs_data_root)?;
            }
        }
        let disk_uuid = match DiskMarker::read_from_disk(mount_path)? {
            Some(m) if m.pool_uuid == self.config.pool_uuid => m.disk_uuid,
            Some(m) if force_adopt => {
                // Remove old pool marker and stale parity/metadata backups; user files stay untouched.
                let _ = std::fs::remove_file(mount_path.join(crate::config::DISK_MARKER_FILENAME));
                let _ = std::fs::remove_dir_all(mount_path.join(crate::config::PARITY_DIR_NAME));
                let _ = std::fs::remove_dir_all(mount_path.join(crate::config::META_DIR_NAME));
                let _ = m;
                let uuid = Uuid::new_v4();
                let marker = DiskMarker {
                    disk_uuid: uuid,
                    pool_uuid: self.config.pool_uuid,
                    data_root_rel: rel.clone(),
                };
                marker.write_to_disk(mount_path)?;
                uuid
            }
            Some(m) => {
                return Err(NifsError::Disk(format!(
                    "FOREIGN_POOL: disk at {} already belongs to a different NIFS pool ({})",
                    mount_path.display(),
                    m.pool_uuid
                )));
            }
            None => {
                let uuid = Uuid::new_v4();
                let marker = DiskMarker {
                    disk_uuid: uuid,
                    pool_uuid: self.config.pool_uuid,
                    data_root_rel: rel.clone(),
                };
                marker.write_to_disk(mount_path)?;
                uuid
            }
        };

        self.db.insert_disk(
            disk_uuid,
            name,
            mount_path,
            &rel,
            capacity_bytes,
            max_fill_pct.unwrap_or(self.config.default_max_fill_pct),
        )
    }

    /// Runs a full snapshot cycle: scan -> allocate -> Reed-Solomon sync -> replicate DB backups.
    pub fn sync(&self) -> Result<FullSyncReport> {
        self.sync_with_progress(None, |_| {})
    }

    /// Like [`sync`], supporting cooperative cancellation (keeping all finished stripes CLEAN so
    /// the next sync resumes where it left off) and emitting live [`crate::parity::SyncProgress`].
    pub fn sync_with_progress<F>(
        &self,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        on_progress: F,
    ) -> Result<FullSyncReport>
    where
        F: FnMut(crate::parity::SyncProgress),
    {
        self.sync_with_controls(cancel, None, on_progress)
    }

    /// Like [`sync_with_progress`], also accepting an optional `pause_until` atomic
    /// (`-1` = active, `0` = paused indefinitely, `>0` = paused until Unix timestamp).
    pub fn sync_with_controls<F>(
        &self,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        pause_until: Option<&std::sync::atomic::AtomicI64>,
        mut on_progress: F,
    ) -> Result<FullSyncReport>
    where
        F: FnMut(crate::parity::SyncProgress),
    {
        on_progress(crate::parity::SyncProgress {
            phase: "Scanning disks for file changes...".to_string(),
            ..Default::default()
        });
        let scan = crate::indexer::scan_pool_with_progress(
            &self.db,
            &self.config,
            cancel,
            |done, total, disk_name, checked| {
                on_progress(crate::parity::SyncProgress {
                    phase: format!(
                        "Scanning disks ({done}/{total}): {disk_name} ({checked} files checked)..."
                    ),
                    stripes_done: done,
                    stripes_total: total,
                    bytes_done: 0,
                    bytes_total: 0,
                });
            },
        )?;
        if cancel.map_or(false, |c| c.load(std::sync::atomic::Ordering::Relaxed)) {
            return Ok(FullSyncReport {
                scan,
                allocation: Default::default(),
                sync: Default::default(),
                db_backups_written: 0,
            });
        }
        on_progress(crate::parity::SyncProgress {
            phase: format!(
                "Allocating {} new / {} modified files into parity stripes...",
                scan.new_files, scan.modified_files
            ),
            ..Default::default()
        });
        let allocation = crate::allocator::allocate_dirty_files_with_progress(
            &self.db,
            &self.config,
            |done, total| {
                if total > 0 {
                    on_progress(crate::parity::SyncProgress {
                        phase: format!(
                            "Allocating files into parity stripes ({done}/{total})..."
                        ),
                        stripes_done: done,
                        stripes_total: total,
                        bytes_done: 0,
                        bytes_total: 0,
                    });
                }
            },
        )?;
        let sync = crate::parity::sync_dirty_stripes_with_controls(
            &self.db,
            &self.config,
            cancel,
            pause_until,
            &mut on_progress,
        )?;
        if cancel.map_or(false, |c| c.load(std::sync::atomic::Ordering::Relaxed)) {
            return Ok(FullSyncReport {
                scan,
                allocation,
                sync,
                db_backups_written: 0,
            });
        }
        // Only write DB backup copies when parity stripes or file paths actually changed
        // (avoids redundant multi-GiB backup writes on no-op or fully-deferred syncs).
        let db_backups_written = if sync.stripes_synced > 0 || scan.moved_files > 0 {
            on_progress(crate::parity::SyncProgress {
                phase: "Updating database backup copies...".to_string(),
                stripes_done: sync.stripes_synced,
                stripes_total: sync.stripes_synced,
                bytes_done: sync.bytes_protected,
                bytes_total: sync.bytes_protected,
            });
            self.replicate_metadata_backups()?
        } else {
            0
        };
        Ok(FullSyncReport {
            scan,
            allocation,
            sync,
            db_backups_written,
        })
    }

    /// Changes global pool parity redundancy (`new_p >= 1`, up or down).
    /// Increasing `P` computes new `.poolpar` chunks; decreasing `P` removes excess `.poolpar`
    /// files with zero parity recalculation.
    pub fn set_parity(&mut self, new_p: usize) -> Result<FullSyncReport> {
        let allocation = set_pool_parity(&self.db, &mut self.config, new_p)?;
        let sync = sync_dirty_stripes(&self.db, &self.config)?;
        let db_backups_written = self.replicate_metadata_backups()?;
        Ok(FullSyncReport {
            scan: ScanReport::default(),
            allocation,
            sync,
            db_backups_written,
        })
    }

    /// Backwards-compatible alias for `set_parity`.
    pub fn expand_parity(&mut self, new_p: usize) -> Result<FullSyncReport> {
        self.set_parity(new_p)
    }

    /// Deletes all `.poolpar` parity files across every pool disk and clears all stripe,
    /// chunk, extent, and block-hash metadata so the next Sync rebuilds parity cleanly from
    /// scratch. Never touches user files, disk registrations, or pool configuration.
    /// Returns `(stripes_cleared, parity_files_deleted)`.
    pub fn reset_parity(&self) -> Result<(usize, usize)> {
        let disks = self.db.list_disks()?;
        let mut files_deleted = 0usize;
        for d in &disks {
            let par_dir = d.mount_path.join(crate::config::PARITY_DIR_NAME);
            if par_dir.is_dir() {
                if let Ok(entries) = std::fs::read_dir(&par_dir) {
                    for entry in entries.flatten() {
                        let p = entry.path();
                        if p.is_file() {
                            if std::fs::remove_file(&p).is_ok() {
                                files_deleted += 1;
                            }
                        }
                    }
                }
                let _ = std::fs::remove_dir_all(&par_dir);
            }
        }
        let (stripes_cleared, _parity_chunks) = self.db.reset_all_parity_metadata()?;
        let _ = self.replicate_metadata_backups();
        self.log_event(
            "WARN",
            "SYNC",
            &format!(
                "Parity reset: deleted {} .poolpar files and cleared {} stripes. User files and pool config untouched; run Sync Now to rebuild parity.",
                files_deleted, stripes_cleared
            ),
        );
        Ok((stripes_cleared, files_deleted))
    }

    /// Verifies all blocks against BLAKE3 hashes and optionally auto-heals corrupt blocks.
    pub fn scrub(&self, auto_heal: bool) -> Result<ScrubReport> {
        scrub_pool(&self.db, auto_heal)
    }

    /// Rolling scrub: verifies a subset of CLEAN stripes (by count or percentage, oldest first).
    pub fn scrub_rolling(
        &self,
        max_stripes: Option<usize>,
        percent: Option<f64>,
        auto_heal: bool,
    ) -> Result<ScrubReport> {
        let limit = match (max_stripes, percent) {
            (Some(n), _) => Some(n),
            (None, Some(pct)) => {
                let total = self.db.list_clean_stripes_for_scrub()?.len();
                let count = ((total as f64) * (pct / 100.0)).ceil() as usize;
                Some(count.max(1).min(total))
            }
            (None, None) => None,
        };
        scrub_partial(&self.db, limit, auto_heal)
    }

    /// Safely evacuates all data & parity chunks from `disk_name` with zero parity recalc
    /// (reconstructing any damaged chunks from parity) and marks the disk RETIRED.
    pub fn drain_disk(&self, disk_name: &str) -> Result<DrainReport> {
        let rep = drain_disk(&self.db, disk_name)?;
        let _ = self.replicate_metadata_backups();
        Ok(rep)
    }

    /// Removes `disk_name` from the pool database and deletes `.nifs-disk.json` WITHOUT
    /// moving or deleting any user files on that disk. Any stripes that had chunks on this disk
    /// are marked DIRTY so the next Sync recalculates parity cleanly.
    pub fn detach_disk(&self, disk_name: &str) -> Result<()> {
        let disk = self
            .db
            .get_disk_by_name(disk_name)?
            .ok_or_else(|| NifsError::Disk(format!("unknown disk: {disk_name}")))?;

        // Mark any stripes referencing this disk DIRTY before removing its chunks
        for ch in self.db.list_chunks_for_disk(disk.disk_id)? {
            self.db.set_stripe_state(ch.stripe_id, StripeState::Dirty)?;
        }

        // Remove chunks, files, and disk record from SQLite (cascades extents & block hashes)
        self.db.conn().execute(
            "DELETE FROM chunks WHERE disk_id = ?1",
            rusqlite::params![disk.disk_id],
        )?;
        self.db.conn().execute(
            "DELETE FROM files WHERE disk_id = ?1",
            rusqlite::params![disk.disk_id],
        )?;
        self.db.conn().execute(
            "DELETE FROM disks WHERE disk_id = ?1",
            rusqlite::params![disk.disk_id],
        )?;

        // Remove only the NIFS marker file — never touch user data!
        let marker = disk.mount_path.join(crate::config::DISK_MARKER_FILENAME);
        let _ = std::fs::remove_file(marker);
        Ok(())
    }

    /// Appends a rolling event log entry respecting `config.log_max_entries`.
    pub fn log_event(&self, level: &str, category: &str, message: &str) {
        let _ = self
            .db
            .append_log(level, category, message, self.config.log_max_entries);
    }

    /// Retires a failed/missing disk after its files have been reconstructed directly into the
    /// remaining healthy pool disks:
    /// - Marks affected stripes DIRTY and clears the old disk's chunks/files from SQLite
    /// - Sets the disk's state to `RETIRED` (so if the old drive is ever plugged back in,
    ///   it is kept excluded from the VFS and will NEVER create duplicate ghost files!)
    /// - Re-scans active disks so the newly recovered files are immediately indexed for Sync.
    pub fn retire_recovered_disk(&self, disk_name: &str) -> Result<()> {
        let disk = self
            .db
            .get_disk_by_name(disk_name)?
            .ok_or_else(|| NifsError::Disk(format!("unknown disk: {disk_name}")))?;

        for ch in self.db.list_chunks_for_disk(disk.disk_id)? {
            self.db.set_stripe_state(ch.stripe_id, StripeState::Dirty)?;
        }
        self.db.conn().execute(
            "DELETE FROM chunks WHERE disk_id = ?1",
            rusqlite::params![disk.disk_id],
        )?;
        self.db.conn().execute(
            "DELETE FROM files WHERE disk_id = ?1",
            rusqlite::params![disk.disk_id],
        )?;
        self.db.set_disk_state(disk.disk_id, DiskState::Retired)?;
        // Index newly recovered files on the remaining active disks
        let _ = scan_pool(&self.db, &self.config);
        let _ = self.replicate_metadata_backups();
        Ok(())
    }

    /// Rebalances chunks across all ACTIVE disks with zero parity recalculation.
    pub fn rebalance(&self, max_moves: usize, target_spread_pct: f64) -> Result<RebalanceReport> {
        self.rebalance_with_progress(max_moves, target_spread_pct, None, |_| {})
    }

    /// Like [`rebalance`], supporting cooperative cancellation and live [`crate::rebalance::RebalanceProgress`].
    pub fn rebalance_with_progress<F>(
        &self,
        max_moves: usize,
        target_spread_pct: f64,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        on_progress: F,
    ) -> Result<RebalanceReport>
    where
        F: FnMut(crate::rebalance::RebalanceProgress),
    {
        let rep = crate::rebalance::rebalance_pool_with_progress(
            &self.db,
            max_moves,
            target_spread_pct,
            cancel,
            on_progress,
        )?;
        if rep.moves_performed > 0 {
            let _ = self.replicate_metadata_backups();
        }
        Ok(rep)
    }

    /// Associates a physical OS device path (e.g. `\\.\PhysicalDrive4` or `/dev/sdd`) with a disk
    /// for SMART polling and raw surface scanning.
    pub fn set_disk_device(&self, disk_name: &str, device_path: &str) -> Result<()> {
        let disk = self
            .db
            .get_disk_by_name(disk_name)?
            .ok_or_else(|| NifsError::Disk(format!("unknown disk: {disk_name}")))?;
        self.db.set_disk_device_path(disk.disk_id, device_path)
    }

    /// Runs a StableBit-Scanner-style health cycle (SMART polling + 30-day rolling surface scan
    /// + immediate auto-evacuation on CRITICAL health).
    pub fn run_scanner(
        &self,
        policy: &ScannerPolicy,
        force_surface_scan: bool,
    ) -> Result<Vec<DiskInspectionReport>> {
        let reports = run_scanner_cycle(&self.db, policy, force_surface_scan)?;
        if reports.iter().any(|r| r.drain_report.is_some()) {
            let _ = self.replicate_metadata_backups();
        }
        Ok(reports)
    }

    /// Marks a disk OFFLINE (e.g. for simulated or real failure).
    pub fn mark_disk_offline(&self, disk_name: &str) -> Result<i64> {
        let disk = self
            .db
            .get_disk_by_name(disk_name)?
            .ok_or_else(|| NifsError::Disk(format!("unknown disk: {disk_name}")))?;
        self.db.set_disk_state(disk.disk_id, DiskState::Offline)?;
        Ok(disk.disk_id)
    }

    /// Recovers all data files and `.poolpar` chunks of a failed disk into `dest_dir`.
    pub fn recover_disk_by_name(
        &self,
        disk_name: &str,
        extra_offline_names: &[&str],
        dest_dir: &Path,
    ) -> Result<RecoveryReport> {
        let target = self
            .db
            .get_disk_by_name(disk_name)?
            .ok_or_else(|| NifsError::Disk(format!("unknown disk: {disk_name}")))?;
        let mut offline_ids = HashSet::new();
        for name in extra_offline_names {
            let d = self
                .db
                .get_disk_by_name(name)?
                .ok_or_else(|| NifsError::Disk(format!("unknown disk: {name}")))?;
            offline_ids.insert(d.disk_id);
        }
        recover_disk(&self.db, target.disk_id, &offline_ids, dest_dir)
    }

    /// Recovers a failed disk into either an external directory (data-only by default) or
    /// directly onto remaining healthy pool disks, with cooperative cancellation and live progress.
    pub fn recover_disk_with_progress<F>(
        &self,
        disk_name: &str,
        destination: crate::parity::RecoveryDestination,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        on_progress: F,
    ) -> Result<RecoveryReport>
    where
        F: FnMut(crate::parity::RecoverProgress),
    {
        let target = self
            .db
            .get_disk_by_name(disk_name)?
            .ok_or_else(|| NifsError::Disk(format!("unknown disk: {disk_name}")))?;
        crate::parity::recover_disk_with_progress(
            &self.db,
            target.disk_id,
            &HashSet::new(),
            destination,
            cancel,
            on_progress,
        )
    }

    /// Moves a single chunk (data or parity) to another disk with zero parity recalculation.
    pub fn move_chunk(&self, chunk_id: i64, target_disk_name: &str) -> Result<()> {
        let target = self
            .db
            .get_disk_by_name(target_disk_name)?
            .ok_or_else(|| NifsError::Disk(format!("unknown disk: {target_disk_name}")))?;
        move_chunk_group_zero_recalc(&self.db, chunk_id, target.disk_id, false)?;
        Ok(())
    }

    /// Scans all duplicate relative paths across multiple pool disks, verifies byte-for-byte
    /// identity via streaming BLAKE3 hashing, and (unless `dry_run` is true) safely removes
    /// exact duplicate copies while NEVER touching conflicting files with differing content.
    pub fn deduplicate_with_progress<F>(
        &self,
        policy: &DedupeKeepPolicy,
        dry_run: bool,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        mut on_progress: F,
    ) -> Result<DedupeReport>
    where
        F: FnMut(DedupeProgress),
    {
        use std::collections::{BTreeMap, HashMap};
        use std::io::Read;

        let mut report = DedupeReport {
            dry_run,
            ..Default::default()
        };

        let disks_by_id: HashMap<i64, DiskRecord> = self
            .db
            .list_disks()?
            .into_iter()
            .map(|d| (d.disk_id, d))
            .collect();

        // Estimate remaining free headroom per disk for MostFreeSpace tie-breaking
        let mut free_est: HashMap<i64, u64> = HashMap::new();
        for (did, d) in &disks_by_id {
            let used = self.db.disk_allocated_bytes(*did).unwrap_or(0);
            let cap = if d.capacity_bytes > 0 {
                d.capacity_bytes
            } else {
                u64::MAX / 2
            };
            free_est.insert(*did, cap.saturating_sub(used));
        }

        let dup_files = self.db.list_duplicate_files()?;
        let mut groups: BTreeMap<String, Vec<crate::db::FileRecord>> = BTreeMap::new();
        for f in dup_files {
            groups.entry(f.rel_path.clone()).or_default().push(f);
        }

        let groups_total = groups.len();
        report.groups_scanned = groups_total;

        let hash_file = |path: &Path| -> std::io::Result<[u8; 32]> {
            let mut f = std::fs::File::open(path)?;
            let mut hasher = blake3::Hasher::new();
            let mut buf = vec![0u8; 256 * 1024];
            loop {
                let n = f.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(*hasher.finalize().as_bytes())
        };

        let mut any_removed = false;

        for (idx, (rel_path, members)) in groups.into_iter().enumerate() {
            if cancel.map_or(false, |c| c.load(std::sync::atomic::Ordering::Relaxed)) {
                break;
            }
            if members.len() < 2 {
                continue;
            }

            // Filter to copies whose physical file currently exists on a mounted disk
            let mut present: Vec<(crate::db::FileRecord, PathBuf, String)> = Vec::new();
            for m in members {
                if let Some(d) = disks_by_id.get(&m.disk_id) {
                    let abs = d.data_root_abs().join(&m.rel_path);
                    if abs.exists() {
                        present.push((m, abs, d.name.clone()));
                    }
                }
            }
            if present.len() < 2 {
                continue;
            }

            // Choose the keeper copy according to policy
            let keep_idx = match policy {
                DedupeKeepPolicy::PreferDisk(target_name) => present
                    .iter()
                    .position(|(_, _, dname)| dname == target_name)
                    .unwrap_or_else(|| {
                        present
                            .iter()
                            .enumerate()
                            .max_by_key(|(_, (m, _, _))| *free_est.get(&m.disk_id).unwrap_or(&0))
                            .map(|(i, _)| i)
                            .unwrap_or(0)
                    }),
                DedupeKeepPolicy::NewestMtime => present
                    .iter()
                    .enumerate()
                    .max_by_key(|(_, (m, _, _))| m.mtime_ns)
                    .map(|(i, _)| i)
                    .unwrap_or(0),
                DedupeKeepPolicy::MostFreeSpace => present
                    .iter()
                    .enumerate()
                    .max_by_key(|(_, (m, _, _))| *free_est.get(&m.disk_id).unwrap_or(&0))
                    .map(|(i, _)| i)
                    .unwrap_or(0),
            };

            let (keep_rec, keep_path, _) = &present[keep_idx];
            let keep_len = std::fs::metadata(keep_path).map(|m| m.len()).unwrap_or(keep_rec.size_bytes);
            let mut keep_hash: Option<[u8; 32]> = None;

            for (i, (cand_rec, cand_path, _)) in present.iter().enumerate() {
                if i == keep_idx {
                    continue;
                }
                if cancel.map_or(false, |c| c.load(std::sync::atomic::Ordering::Relaxed)) {
                    break;
                }
                let cand_len = std::fs::metadata(cand_path).map(|m| m.len()).unwrap_or(cand_rec.size_bytes);
                if cand_len != keep_len {
                    report.conflicts_found += 1;
                    if report.conflict_paths.len() < 50 {
                        report.conflict_paths.push(rel_path.clone());
                    }
                    continue;
                }
                let kh = match keep_hash {
                    Some(h) => h,
                    None => match hash_file(keep_path) {
                        Ok(h) => {
                            keep_hash = Some(h);
                            h
                        }
                        Err(_) => {
                            report.conflicts_found += 1;
                            continue;
                        }
                    },
                };
                let Ok(ch) = hash_file(cand_path) else {
                    report.conflicts_found += 1;
                    continue;
                };
                if ch != kh {
                    report.conflicts_found += 1;
                    if report.conflict_paths.len() < 50 {
                        report.conflict_paths.push(rel_path.clone());
                    }
                    continue;
                }

                // 100% byte-for-byte BLAKE3-verified exact duplicate!
                if !dry_run {
                    if std::fs::remove_file(cand_path).is_ok() {
                        let bs = self.config.block_size.max(1);
                        let affected = self.db.delete_extents_for_file_with_ranges(cand_rec.file_id)?;
                        for (sid, chunk_off, len) in affected {
                            let start_blk = chunk_off / bs;
                            let end_blk = (chunk_off.saturating_add(len)).div_ceil(bs);
                            self.db.mark_stripe_range_dirty(sid, start_blk, end_blk)?;
                        }
                        self.db.delete_file_record(cand_rec.file_id)?;
                        *free_est.entry(cand_rec.disk_id).or_insert(0) += cand_len;
                        any_removed = true;
                        report.files_removed += 1;
                        report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(cand_len);
                    }
                } else {
                    report.files_removed += 1;
                    report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(cand_len);
                }
            }

            if (idx + 1) % 10 == 0 || idx + 1 == groups_total {
                on_progress(DedupeProgress {
                    groups_done: idx + 1,
                    groups_total,
                    files_removed: report.files_removed,
                    bytes_reclaimed: report.bytes_reclaimed,
                    conflicts_found: report.conflicts_found,
                });
            }
        }

        if any_removed {
            let _ = self.replicate_metadata_backups();
        }
        Ok(report)
    }

    pub fn status(&self) -> Result<PoolStatus> {
        let disks = self.db.list_disks()?;
        let stripes = self.db.list_stripes()?;
        let mut clean = 0;
        let mut dirty = 0;
        let mut data_chunks = 0;
        let mut parity_chunks = 0;

        for s in &stripes {
            if s.state == StripeState::Clean {
                clean += 1;
            } else {
                dirty += 1;
            }
            for ch in self.db.list_chunks_for_stripe(s.stripe_id)? {
                match ch.kind {
                    ChunkKind::Data => data_chunks += 1,
                    ChunkKind::Parity => parity_chunks += 1,
                }
            }
        }

        Ok(PoolStatus {
            config: self.config.clone(),
            disks,
            total_stripes: stripes.len(),
            clean_stripes: clean,
            dirty_stripes: dirty,
            total_data_chunks: data_chunks,
            total_parity_chunks: parity_chunks,
        })
    }

    /// Replicates compact recovery SQLite snapshots sequentially (one copy at a time).
    ///
    /// - Honors `db_backups.copy_count == Some(0)` (disabled).
    /// - If the user configured explicit `db_backups.paths`, writes `nifs-backup.db` there.
    /// - Otherwise falls back to writing compact recovery snapshots into `.nifs-meta/metadata-snapshot.db`
    ///   on `P + 1` active pool disks (omitting multi-GB `block_hashes` unless `include_block_hashes` is set).
    fn replicate_metadata_backups(&self) -> Result<usize> {
        let cfg = self
            .db
            .load_config()?
            .unwrap_or_else(|| self.config.clone());
        let desired = cfg.effective_db_backup_copies();
        if desired == 0 {
            return Ok(0);
        }
        let has_custom_paths = cfg
            .db_backups
            .paths
            .iter()
            .take(desired)
            .any(|s| !s.trim().is_empty());
        if has_custom_paths {
            let (ok_cnt, _errs, _bytes) = self.db.run_configured_backups()?;
            return Ok(ok_cnt);
        }

        let include_hashes = cfg.db_backups.include_block_hashes;
        let active: Vec<DiskRecord> = self
            .db
            .list_disks()?
            .into_iter()
            .filter(|d| d.state == DiskState::Active)
            .collect();
        let mut count = 0;
        let mut first_good: Option<PathBuf> = None;
        for disk in active.into_iter().take(desired) {
            let dest: PathBuf = disk
                .mount_path
                .join(META_DIR_NAME)
                .join("metadata-snapshot.db");
            let ok = if let Some(ref src) = first_good {
                (|| -> Result<()> {
                    if let Some(parent) = dest.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    let tmp = PathBuf::from(format!("{}.tmp", dest.to_string_lossy()));
                    let _ = std::fs::remove_file(&tmp);
                    std::fs::copy(src, &tmp)?;
                    if dest.exists() {
                        std::fs::remove_file(&dest)?;
                    }
                    std::fs::rename(&tmp, &dest)?;
                    Ok(())
                })()
                .is_ok()
            } else {
                self.db
                    .export_backup_to_file(&dest, include_hashes)
                    .is_ok()
            };
            if ok {
                count += 1;
                if first_good.is_none() {
                    first_good = Some(dest);
                }
            }
        }
        Ok(count)
    }
}
