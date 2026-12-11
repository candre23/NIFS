use std::collections::{BTreeMap, HashMap};
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::SystemTime;

use nifs_core::{compute_pool_parity_reserves, DiskRecord, DiskReserveInput, DiskState};

use crate::fs_space::{query_fs_space, FsSpace};
use crate::journal::{DirtyJournal, DirtyOp};
use crate::volume::{PlacementPolicy, VolumeConfig};

/// Pluggable live-space provider (defaults to real OS `GetDiskFreeSpaceExW` / `statvfs`;
/// tests can inject custom per-disk free space to simulate shared/non-dedicated disks).
pub type SpaceProvider = Arc<dyn Fn(&DiskRecord) -> io::Result<FsSpace> + Send + Sync>;

#[derive(Debug, Clone)]
pub struct VfsEntry {
    pub name: String,
    pub is_dir: bool,
    pub size_bytes: u64,
    pub modified: Option<SystemTime>,
    pub disk_id: i64,
    pub file_attributes: u32,
}

#[derive(Debug, Clone)]
pub struct VfsStat {
    pub is_dir: bool,
    pub size_bytes: u64,
    pub modified: Option<SystemTime>,
    pub disk_id: i64,
    pub real_path: PathBuf,
    pub file_attributes: u32,
}

#[cfg(windows)]
fn os_file_attributes(meta: &fs::Metadata) -> u32 {
    use std::os::windows::fs::MetadataExt;
    meta.file_attributes()
}

#[cfg(not(windows))]
fn os_file_attributes(_meta: &fs::Metadata) -> u32 {
    0
}

#[derive(Debug, Clone, Copy)]
pub struct VolumeSpace {
    pub total_bytes: u64,
    pub used_bytes: u64,
    pub free_bytes: u64,
}

/// Platform-independent virtual filesystem router for a single NIFS Virtual Volume.
/// Both the Windows WinFsp adapter and Linux/macOS FUSE adapter delegate directly to `PoolVfs`.
pub struct PoolVfs {
    volume: VolumeConfig,
    placement: AtomicU8,
    custom_map: RwLock<Option<crate::volume::CustomVolumeMap>>,
    disks: Vec<DiskRecord>,
    excludes: Vec<String>,
    journal: Arc<DirtyJournal>,
    space_provider: SpaceProvider,
    parity_reserve: Option<(usize, usize, u64, HashMap<i64, u64>)>,
    chunk_batch_size: u64,
    chunk_batch_state: Mutex<Option<(i64, u64)>>,
    rr_counter: AtomicUsize,
}

impl PoolVfs {
    pub fn new(
        volume: VolumeConfig,
        disks: Vec<DiskRecord>,
        excludes: Vec<String>,
        journal: Arc<DirtyJournal>,
    ) -> Self {
        let space_provider: SpaceProvider = Arc::new(|d: &DiskRecord| query_fs_space(&d.mount_path));
        let placement = AtomicU8::new(volume.placement.to_u8());
        let custom_map = RwLock::new(volume.custom_map.clone());
        Self {
            volume,
            placement,
            custom_map,
            disks,
            excludes,
            journal,
            space_provider,
            parity_reserve: None,
            chunk_batch_size: 32 * 1024 * 1024 * 1024,
            chunk_batch_state: Mutex::new(None),
            rr_counter: AtomicUsize::new(0),
        }
    }

    /// Hot-reloads the custom folder mount map live (no unmount/remount required!).
    pub fn set_custom_map(&self, new_map: crate::volume::CustomVolumeMap) {
        if let Ok(mut guard) = self.custom_map.write() {
            *guard = Some(new_map);
        }
    }

    /// Returns a cloned snapshot of the active custom folder mount map, if any.
    pub fn custom_map_snapshot(&self) -> Option<crate::volume::CustomVolumeMap> {
        self.custom_map.read().ok().and_then(|g| g.clone())
    }

    /// Configures per-disk parity space reservation so no write mode (even Round-Robin)
    /// can fill a disk past its required `.poolpar` share, and `stat_volume()` reports
    /// true net usable data free space.
    pub fn with_parity_reserve(
        mut self,
        data_shards: usize,
        parity_shards: usize,
        chunk_size: u64,
        existing_parity_by_disk: HashMap<i64, u64>,
    ) -> Self {
        if chunk_size > 0 {
            self.chunk_batch_size = chunk_size;
        }
        self.parity_reserve = Some((data_shards, parity_shards, chunk_size, existing_parity_by_disk));
        self
    }

    /// Overrides the per-disk write batch size used by `PlacementPolicy::ChunkBatch`
    /// (defaults to the pool's `chunk_size`, e.g. 32 GiB).
    pub fn with_chunk_batch_size(mut self, bytes: u64) -> Self {
        if bytes > 0 {
            self.chunk_batch_size = bytes;
        }
        self
    }

    fn parity_reserve_for_disk(&self, disk: &DiskRecord, total_bytes: u64) -> u64 {
        let Some((k, p, chunk_size, ref existing)) = self.parity_reserve else {
            return 0;
        };
        let inputs: Vec<DiskReserveInput> = self
            .disks
            .iter()
            .map(|d| {
                let cap = if d.disk_id == disk.disk_id {
                    total_bytes
                } else if d.capacity_bytes > 0 {
                    d.capacity_bytes
                } else {
                    crate::fs_space::query_fs_space(&d.mount_path)
                        .map(|s| s.total_bytes)
                        .unwrap_or(0)
                };
                DiskReserveInput {
                    disk_id: d.disk_id,
                    total_bytes: cap,
                    max_fill_pct: d.max_fill_pct,
                    existing_parity_bytes: *existing.get(&d.disk_id).unwrap_or(&0),
                    is_active: d.state == DiskState::Active,
                }
            })
            .collect();
        let reserves = compute_pool_parity_reserves(&inputs, k, p, chunk_size);
        *reserves.get(&disk.disk_id).unwrap_or(&0)
    }

    /// True net free space available for NEW DATA writes on `disk` (respecting both
    /// `max_fill_pct` and the disk's remaining unallocated parity reserve).
    /// Preferred (Tier 1) net data headroom on `disk` below its `max_fill_pct` soft ceiling
    /// and above its parity reserve. Used first by all write placement policies.
    fn effective_data_free_bytes(&self, disk: &DiskRecord, sp: FsSpace) -> u64 {
        let reserve = self.parity_reserve_for_disk(disk, sp.total_bytes);
        let max_usable = if sp.total_bytes > 0 {
            ((sp.total_bytes as f64) * (disk.max_fill_pct / 100.0)) as u64
        } else {
            sp.available_bytes
        };
        let headroom = max_usable.saturating_sub(sp.used_bytes()).min(sp.available_bytes);
        headroom.saturating_sub(reserve)
    }

    /// Total writable (Tier 2 / emergency overflow) free bytes on `disk`: full OS available
    /// space minus its parity reserve. Used by `stat_volume()` (so Windows/Linux report all
    /// genuinely writable space matching the Web UI) and as a Tier 2 fallback in write
    /// placement ONLY when every active disk is already above its `max_fill_pct` soft ceiling.
    fn overflow_data_free_bytes(&self, disk: &DiskRecord, sp: FsSpace) -> u64 {
        let reserve = self.parity_reserve_for_disk(disk, sp.total_bytes);
        sp.available_bytes.saturating_sub(reserve)
    }

    /// Hot-switches the write placement policy live (safe even mid-copy; open files finish
    /// on their current disk and each next newly created file uses the new policy).
    pub fn set_placement(&self, policy: PlacementPolicy) {
        self.placement.store(policy.to_u8(), Ordering::SeqCst);
    }

    pub fn placement(&self) -> PlacementPolicy {
        PlacementPolicy::from_u8(self.placement.load(Ordering::SeqCst))
    }

    pub fn with_space_provider(mut self, provider: SpaceProvider) -> Self {
        self.space_provider = provider;
        self
    }

    pub fn volume(&self) -> &VolumeConfig {
        &self.volume
    }

    pub fn journal(&self) -> &Arc<DirtyJournal> {
        &self.journal
    }

    /// Computes the physical root directory for this volume on a given disk.
    fn volume_root_on_disk(&self, disk: &DiskRecord) -> PathBuf {
        let base = disk.data_root_abs();
        if self.volume.subdir_prefix.is_empty() {
            base
        } else {
            base.join(&self.volume.subdir_prefix)
        }
    }

    /// Normalizes a virtual path (e.g. `"/Movies\\Alien.mkv"` -> `"Movies/Alien.mkv"`).
    /// Rejects path traversal (`..`).
    fn normalize_vpath(vpath: &str) -> io::Result<String> {
        let mut parts = Vec::new();
        let normalized = vpath.replace('\\', "/");
        for seg in normalized.split('/') {
            if seg.is_empty() || seg == "." {
                continue;
            }
            if seg == ".." {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "path traversal ('..') is not allowed",
                ));
            }
            parts.push(seg);
        }
        Ok(parts.join("/"))
    }

    fn is_excluded(&self, name: &str) -> bool {
        let lower = name.to_ascii_lowercase();
        // Never hide Windows `$RECYCLE.BIN` from the mounted VFS even though it is excluded
        // from parity indexing in `PoolConfig::excludes` — otherwise Windows Explorer's
        // Recycle Bin cannot see trashed files on the mounted drive!
        if lower == "$recycle.bin" {
            return false;
        }
        for ex in &self.excludes {
            let ex_l = ex.to_ascii_lowercase();
            if lower == ex_l || lower.starts_with(&ex_l) {
                return true;
            }
        }
        false
    }

    fn readable_disks(&self) -> impl Iterator<Item = &DiskRecord> {
        self.disks.iter().filter(|d| {
            d.state != DiskState::Offline
                && d.state != DiskState::Retired
                && self
                    .volume
                    .allowed_disks
                    .as_ref()
                    .map(|allow| allow.iter().any(|n| n == &d.name))
                    .unwrap_or(true)
        })
    }

    fn writable_disks(&self) -> impl Iterator<Item = &DiskRecord> {
        self.disks.iter().filter(|d| {
            d.state == DiskState::Active
                && self
                    .volume
                    .allowed_disks
                    .as_ref()
                    .map(|allow| allow.iter().any(|n| n == &d.name))
                    .unwrap_or(true)
        })
    }

    fn check_writable(&self) -> io::Result<()> {
        if self.volume.read_only {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("volume '{}' is mounted read-only", self.volume.name),
            ));
        }
        Ok(())
    }

    /// Resolves a virtual path into the underlying relative path under `volume_root_on_disk`.
    /// When a `CustomVolumeMap` is active:
    /// - `""` returns `Ok(None)` (virtual root listing the included aliases)
    /// - `"Alias/sub/file"` translates to `"Source/sub/file"` and rejects excluded folders/trees!
    fn resolve_vpath_rel(&self, vpath: &str) -> io::Result<Option<String>> {
        let norm = Self::normalize_vpath(vpath)?;
        if let Some(ref map) = self.custom_map_snapshot() {
            map.resolve_vpath(&norm)
        } else {
            Ok(Some(norm))
        }
    }

    /// Lists merged, deduplicated entries in `vpath` across all readable member disks.
    pub fn read_dir(&self, vpath: &str) -> io::Result<Vec<VfsEntry>> {
        let active_map = self.custom_map_snapshot();
        let Some(rel) = self.resolve_vpath_rel(vpath)? else {
            // Virtual root of a CustomVolumeMap: emit one directory entry per included alias
            let first_disk_id = self
                .readable_disks()
                .next()
                .map(|d| d.disk_id)
                .unwrap_or(0);
            let mut entries = Vec::new();
            if let Some(ref map) = active_map {
                for (alias, _) in &map.includes {
                    entries.push(VfsEntry {
                        name: alias.clone(),
                        is_dir: true,
                        size_bytes: 0,
                        modified: None,
                        disk_id: first_disk_id,
                        file_attributes: 0,
                    });
                }
            }
            return Ok(entries);
        };
        let mut merged: BTreeMap<String, VfsEntry> = BTreeMap::new();
        let mut found_any_dir = rel.is_empty();

        for disk in self.readable_disks() {
            let dir_path = if rel.is_empty() {
                self.volume_root_on_disk(disk)
            } else {
                self.volume_root_on_disk(disk).join(&rel)
            };
            if !dir_path.is_dir() {
                continue;
            }
            found_any_dir = true;
            for entry in fs::read_dir(&dir_path)? {
                let entry = entry?;
                let name = entry.file_name().to_string_lossy().to_string();
                if self.is_excluded(&name) {
                    continue;
                }
                if let Some(ref map) = active_map {
                    let child_pool_rel = if rel.is_empty() {
                        name.clone()
                    } else {
                        format!("{rel}/{name}")
                    };
                    if map.is_excluded(&child_pool_rel) {
                        continue;
                    }
                }
                let meta = entry.metadata()?;
                let is_dir = meta.is_dir();
                let modified = meta.modified().ok();
                let size_bytes = if is_dir { 0 } else { meta.len() };

                #[cfg(windows)]
                let dedup_key = name.to_lowercase();
                #[cfg(not(windows))]
                let dedup_key = name.clone();

                merged.entry(dedup_key).or_insert(VfsEntry {
                    name,
                    is_dir,
                    size_bytes,
                    modified,
                    disk_id: disk.disk_id,
                    file_attributes: os_file_attributes(&meta),
                });
            }
        }

        if !found_any_dir {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("directory not found: {vpath}"),
            ));
        }

        Ok(merged.into_values().collect())
    }

    /// Resolves metadata for a virtual file or directory path.
    pub fn stat(&self, vpath: &str) -> io::Result<VfsStat> {
        let rel_opt = self.resolve_vpath_rel(vpath)?;
        let is_virtual_root = rel_opt.as_deref().map_or(true, str::is_empty);
        if is_virtual_root {
            let first = self
                .readable_disks()
                .next()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no readable disks"))?;
            let root_p = self.volume_root_on_disk(first);
            return Ok(VfsStat {
                is_dir: true,
                size_bytes: 0,
                modified: None,
                disk_id: first.disk_id,
                real_path: root_p,
                // Never inherit HIDDEN|SYSTEM from DrivePool's `PoolPart.*` folder onto `Z:\`!
                file_attributes: 0,
            });
        }
        let rel = rel_opt.unwrap();

        for disk in self.readable_disks() {
            let p = self.volume_root_on_disk(disk).join(&rel);
            if p.exists() {
                let meta = fs::metadata(&p)?;
                return Ok(VfsStat {
                    is_dir: meta.is_dir(),
                    size_bytes: if meta.is_dir() { 0 } else { meta.len() },
                    modified: meta.modified().ok(),
                    disk_id: disk.disk_id,
                    real_path: p,
                    file_attributes: os_file_attributes(&meta),
                });
            }
        }

        Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("path not found: {vpath}"),
        ))
    }

    /// Reads an entire virtual file from whichever physical disk holds it.
    pub fn read_file(&self, vpath: &str) -> io::Result<Vec<u8>> {
        let st = self.stat(vpath)?;
        if st.is_dir {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "path is a directory"));
        }
        self.journal.record_read(st.disk_id);
        fs::read(&st.real_path)
    }

    /// Computes live volume usage & available space, automatically reflecting non-pool writes
    /// outside `PoolPart` on shared disks and enforcing `volume.quota_bytes` if configured.
    pub fn stat_volume(&self) -> io::Result<VolumeSpace> {
        let mut pool_total = 0u64;
        let mut pool_avail = 0u64;

        for disk in self.readable_disks() {
            if let Ok(sp) = (self.space_provider)(disk) {
                let reserve = self.parity_reserve_for_disk(disk, sp.total_bytes);
                let data_avail = self.overflow_data_free_bytes(disk, sp);
                pool_total = pool_total.saturating_add(sp.total_bytes.saturating_sub(reserve));
                pool_avail = pool_avail.saturating_add(data_avail);
            }
        }

        if let Some(quota) = self.volume.quota_bytes {
            let vol_used = self.compute_volume_used_bytes()?;
            let quota_free = quota.saturating_sub(vol_used);
            let effective_free = quota_free.min(pool_avail);
            let effective_total = quota.min(vol_used.saturating_add(pool_avail));
            Ok(VolumeSpace {
                total_bytes: effective_total,
                used_bytes: vol_used,
                free_bytes: effective_free,
            })
        } else {
            let pool_used = pool_total.saturating_sub(pool_avail);
            Ok(VolumeSpace {
                total_bytes: pool_total,
                used_bytes: pool_used,
                free_bytes: pool_avail,
            })
        }
    }

    fn compute_volume_used_bytes(&self) -> io::Result<u64> {
        let mut total = 0u64;
        for disk in self.readable_disks() {
            let root = self.volume_root_on_disk(disk);
            if !root.exists() {
                continue;
            }
            sum_dir_bytes(&root, &self.excludes, &mut total)?;
        }
        Ok(total)
    }

    /// Selects the best active physical disk for a new file of `needed_bytes` using live OS
    /// free space, honoring `max_fill_pct` as a two-tier soft ceiling:
    /// - **Tier 1 (Preferred):** Active disks with enough headroom *below* `max_fill_pct`
    ///   (minus parity reserve). As long as any disk fits here, disks above `max_fill_pct`
    ///   are never written to.
    /// - **Tier 2 (Emergency Overflow):** Only when *every* active disk is above `max_fill_pct`,
    ///   falls back to disks with real OS free space above their parity reserve so the
    ///   `100% - max_fill_pct` emergency reserve remains usable when actually needed.
    fn pick_disk_for_write(&self, needed_bytes: u64) -> io::Result<&DiskRecord> {
        let min_req = needed_bytes.max(1);
        let mut preferred: Vec<(&DiskRecord, FsSpace, u64)> = Vec::new();
        let mut overflow: Vec<(&DiskRecord, FsSpace, u64)> = Vec::new();
        for disk in self.writable_disks() {
            let Ok(sp) = (self.space_provider)(disk) else {
                continue;
            };
            let tier1 = self.effective_data_free_bytes(disk, sp);
            if tier1 >= min_req {
                preferred.push((disk, sp, tier1));
            } else {
                let tier2 = self.overflow_data_free_bytes(disk, sp);
                if tier2 >= min_req {
                    overflow.push((disk, sp, tier2));
                }
            }
        }

        let eligible = if !preferred.is_empty() {
            preferred
        } else {
            overflow
        };

        if eligible.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "no active disk has sufficient free space above its parity reserve",
            ));
        }

        match self.placement() {
            PlacementPolicy::MostFreeSpace => eligible
                .into_iter()
                .max_by_key(|(_, _, data_free)| *data_free)
                .map(|(d, _, _)| d)
                .ok_or_else(|| io::Error::new(io::ErrorKind::Other, "no disk selected")),
            PlacementPolicy::LowestFillPct => eligible
                .into_iter()
                .min_by(|(_, a, _), (_, b, _)| {
                    a.used_pct()
                        .partial_cmp(&b.used_pct())
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .map(|(d, _, _)| d)
                .ok_or_else(|| io::Error::new(io::ErrorKind::Other, "no disk selected")),
            PlacementPolicy::RoundRobin => {
                let idx = self.rr_counter.fetch_add(1, Ordering::Relaxed) % eligible.len();
                Ok(eligible[idx].0)
            }
            PlacementPolicy::ChunkBatch => {
                let mut guard = self.chunk_batch_state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some((active_id, mut baseline)) = *guard {
                    if let Some((disk, _, _)) = eligible.iter().find(|(d, _, _)| d.disk_id == active_id) {
                        let cur = self.journal.disk_bytes_written(active_id);
                        if cur < baseline {
                            // Live deltas were reset by a completed Sync; re-anchor baseline
                            baseline = cur;
                            *guard = Some((active_id, baseline));
                        }
                        if cur.saturating_sub(baseline) < self.chunk_batch_size {
                            return Ok(*disk);
                        }
                    }
                }
                // Start a fresh chunk batch on the eligible disk with the most free space
                let chosen = eligible
                    .into_iter()
                    .max_by_key(|(_, _, data_free)| *data_free)
                    .map(|(d, _, _)| d)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::Other, "no disk selected"))?;
                let baseline = self.journal.disk_bytes_written(chosen.disk_id);
                *guard = Some((chosen.disk_id, baseline));
                Ok(chosen)
            }
        }
    }

    /// Returns `true` if `disk_id` still has at least `needed_bytes` of net data headroom
    /// (below `max_fill_pct` if any other disk has Tier 1 room, or in Tier 2 emergency
    /// overflow if all disks are already above `max_fill_pct`).
    pub fn disk_has_data_headroom(&self, disk_id: i64, needed_bytes: u64) -> bool {
        let min_req = needed_bytes.max(1);
        let Some(disk) = self.disks.iter().find(|d| d.disk_id == disk_id) else {
            return false;
        };
        let Ok(sp) = (self.space_provider)(disk) else {
            return false;
        };
        if self.effective_data_free_bytes(disk, sp) >= min_req {
            return true;
        }
        // If another writable disk still has Tier 1 headroom, return false so the empty file
        // relocates there instead of spilling this disk past max_fill_pct.
        let any_tier1 = self.writable_disks().any(|d| {
            d.disk_id != disk_id
                && (self.space_provider)(d)
                    .map(|other_sp| self.effective_data_free_bytes(d, other_sp) >= min_req)
                    .unwrap_or(false)
        });
        if any_tier1 {
            return false;
        }
        self.overflow_data_free_bytes(disk, sp) >= min_req
    }

    /// Creates an empty file at `vpath` on a disk that has at least `expected_bytes` of net
    /// data headroom (used by WinFsp `create()` with `allocation_size` hint).
    pub fn create_empty_file_with_hint(
        &self,
        vpath: &str,
        expected_bytes: u64,
    ) -> io::Result<(i64, PathBuf)> {
        self.check_writable()?;
        let Some(rel) = self.resolve_vpath_rel(vpath)? else {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "cannot create files in custom volume root"));
        };
        if rel.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty file path"));
        }

        if let Ok(st) = self.stat(vpath) {
            if st.is_dir {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "path is a directory"));
            }
            let _ = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&st.real_path)?;
            let journal_rel = self.full_rel_path(&rel);
            self.journal
                .record_with_bytes(st.disk_id, journal_rel, DirtyOp::Write, 0);
            return Ok((st.disk_id, st.real_path));
        }

        let disk = self.pick_disk_for_write(expected_bytes)?;
        let target = self.volume_root_on_disk(disk).join(&rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let _ = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&target)?;
        let journal_rel = self.full_rel_path(&rel);
        self.journal
            .record_with_bytes(disk.disk_id, journal_rel, DirtyOp::Create, 0);
        Ok((disk.disk_id, target))
    }

    /// Relocates a newly created 0-byte file to a disk that has at least `expected_bytes` of
    /// net data headroom (used when Windows passes `allocation_size = 0` at `create()` and
    /// then reveals the real file size in `set_file_size()`).
    pub fn relocate_empty_file(
        &self,
        vpath: &str,
        old_real_path: &Path,
        expected_bytes: u64,
    ) -> io::Result<(i64, PathBuf)> {
        self.check_writable()?;
        let Some(rel) = self.resolve_vpath_rel(vpath)? else {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "cannot relocate file in custom volume root"));
        };
        let disk = self.pick_disk_for_write(expected_bytes)?;
        let target = self.volume_root_on_disk(disk).join(&rel);
        if target == old_real_path {
            return Ok((disk.disk_id, target));
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let _ = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&target)?;
        let _ = fs::remove_file(old_real_path);
        let journal_rel = self.full_rel_path(&rel);
        self.journal
            .record_with_bytes(disk.disk_id, journal_rel, DirtyOp::Create, 0);
        Ok((disk.disk_id, target))
    }

    /// Creates or overwrites a whole file at `vpath`, routing new files via `PlacementPolicy`
    /// and enforcing `read_only` + `quota_bytes`.
    pub fn write_file(&self, vpath: &str, data: &[u8]) -> io::Result<i64> {
        self.check_writable()?;
        let Some(rel) = self.resolve_vpath_rel(vpath)? else {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "cannot write files in custom volume root"));
        };
        if rel.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty file path"));
        }

        // Check if file already exists on some disk (in-place overwrite keeps it on the same disk)
        let existing = self.stat(vpath).ok();
        let old_size = existing.as_ref().map(|s| s.size_bytes).unwrap_or(0);
        let growth = (data.len() as u64).saturating_sub(old_size);

        if let Some(quota) = self.volume.quota_bytes {
            let current_used = self.compute_volume_used_bytes()?;
            if current_used.saturating_add(growth) > quota {
                return Err(io::Error::new(
                    io::ErrorKind::Other,
                    format!(
                        "write exceeds volume '{}' quota ({} bytes)",
                        self.volume.name, quota
                    ),
                ));
            }
        }

        let (disk_id, real_path, op) = if let Some(st) = existing {
            if st.is_dir {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "path is a directory"));
            }
            (st.disk_id, st.real_path, DirtyOp::Write)
        } else {
            let disk = self.pick_disk_for_write(data.len() as u64)?;
            let target = self.volume_root_on_disk(disk).join(&rel);
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            (disk.disk_id, target, DirtyOp::Create)
        };

        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&real_path)?;
        f.write_all(data)?;
        f.sync_data()?;

        let journal_rel = self.full_rel_path(&rel);
        self.journal
            .record_with_bytes(disk_id, journal_rel, op, data.len() as u64);
        Ok(disk_id)
    }

    pub fn mkdir(&self, vpath: &str) -> io::Result<()> {
        self.check_writable()?;
        let Some(rel) = self.resolve_vpath_rel(vpath)? else {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "cannot create folders in custom volume root"));
        };
        if rel.is_empty() {
            return Ok(());
        }
        let disk = self.pick_disk_for_write(0)?;
        let target = self.volume_root_on_disk(disk).join(&rel);
        fs::create_dir_all(target)?;
        Ok(())
    }

    /// Returns all underlying disk paths where virtual directory `vpath` currently exists.
    /// Used on Windows to keep directory attributes/ACLs (such as `$RECYCLE.BIN`) consistent
    /// across every pool disk holding a copy of the folder.
    pub fn existing_dir_paths(&self, vpath: &str) -> Vec<PathBuf> {
        let Ok(Some(rel)) = self.resolve_vpath_rel(vpath) else {
            return Vec::new();
        };
        if rel.is_empty() {
            return self
                .readable_disks()
                .map(|d| self.volume_root_on_disk(d))
                .filter(|p| p.is_dir())
                .collect();
        }
        self.readable_disks()
            .map(|d| self.volume_root_on_disk(d).join(&rel))
            .filter(|p| p.is_dir())
            .collect()
    }

    /// Removes an empty virtual directory from ALL underlying pool disks where it exists.
    pub fn remove_dir(&self, vpath: &str) -> io::Result<()> {
        self.check_writable()?;
        let Some(rel) = self.resolve_vpath_rel(vpath)? else {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "cannot remove root"));
        };
        if rel.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot remove root"));
        }
        let mut removed_any = false;
        let mut last_err = None;
        for disk in self.readable_disks() {
            let p = self.volume_root_on_disk(disk).join(&rel);
            if p.is_dir() {
                match fs::remove_dir(&p) {
                    Ok(()) => removed_any = true,
                    Err(e) => last_err = Some(e),
                }
            }
        }
        if let Some(e) = last_err {
            return Err(e);
        }
        if !removed_any {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("directory not found: {vpath}"),
            ));
        }
        Ok(())
    }

    /// Renames a file or directory (allowing replacement/merge). Files stay on their EXACT SAME
    /// physical disk (instant O(1) native rename — zero bytes copied, zero parity invalidation!).
    pub fn rename(&self, from_vpath: &str, to_vpath: &str) -> io::Result<()> {
        self.rename_with_replace(from_vpath, to_vpath, true)
    }

    /// Renames a file or directory, honoring `replace_if_exists`:
    /// - When `replace_if_exists == false` and the destination already exists on ANY pool disk
    ///   (and this is not a case-only rename of the same path), returns `ErrorKind::AlreadyExists`
    ///   BEFORE touching any disk so Windows Explorer triggers its native Merge Folder and
    ///   Replace/Skip duplicate-file dialogs instead of half-moving or silently overwriting.
    /// - When `replace_if_exists == true`, merges directories in-place on each disk via O(1)
    ///   same-disk renames.
    pub fn rename_with_replace(
        &self,
        from_vpath: &str,
        to_vpath: &str,
        replace_if_exists: bool,
    ) -> io::Result<()> {
        self.check_writable()?;
        let Some(from_rel) = self.resolve_vpath_rel(from_vpath)? else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot rename root"));
        };
        let Some(to_rel) = self.resolve_vpath_rel(to_vpath)? else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot rename to root"));
        };
        if from_rel.is_empty() || to_rel.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot rename root"));
        }

        // Pre-check destination collision across ALL pool disks before mutating anything
        // (skip for case-only renames like "show" -> "Show").
        if !replace_if_exists && !from_rel.eq_ignore_ascii_case(&to_rel) {
            for disk in self.readable_disks() {
                let dst = self.volume_root_on_disk(disk).join(&to_rel);
                if dst.exists() {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("destination already exists: {to_vpath}"),
                    ));
                }
            }
        }

        let mut renamed_any = false;
        for disk in self.readable_disks() {
            let src = self.volume_root_on_disk(disk).join(&from_rel);
            if !src.exists() {
                continue;
            }
            let dst = self.volume_root_on_disk(disk).join(&to_rel);
            if let Some(parent) = dst.parent() {
                fs::create_dir_all(parent)?;
            }
            if src.is_dir() && dst.is_dir() {
                merge_dir_same_disk(
                    &src,
                    &dst,
                    disk.disk_id,
                    &self.full_rel_path(&from_rel),
                    &self.full_rel_path(&to_rel),
                    &self.journal,
                )?;
            } else {
                fs::rename(&src, &dst)?;
                self.journal.record(
                    disk.disk_id,
                    self.full_rel_path(&to_rel),
                    DirtyOp::Rename {
                        from: self.full_rel_path(&from_rel),
                    },
                );
            }
            renamed_any = true;
        }

        if !renamed_any {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("source path not found: {from_vpath}"),
            ));
        }
        Ok(())
    }

    pub fn remove_file(&self, vpath: &str) -> io::Result<()> {
        self.check_writable()?;
        let Some(rel) = self.resolve_vpath_rel(vpath)? else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "path is a directory"));
        };
        let st = self.stat(vpath)?;
        if st.is_dir {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "path is a directory"));
        }
        fs::remove_file(&st.real_path)?;
        self.journal
            .record(st.disk_id, self.full_rel_path(&rel), DirtyOp::Delete);
        Ok(())
    }

    fn full_rel_path(&self, rel: &str) -> String {
        if self.volume.subdir_prefix.is_empty() {
            rel.to_string()
        } else {
            format!("{}/{}", self.volume.subdir_prefix.trim_end_matches('/'), rel)
        }
    }
}

/// Recursively merges directory `src` into existing directory `dst` on the SAME physical disk
/// using O(1) native `fs::rename` per child (zero bytes copied, zero parity invalidation),
/// then removes the now-empty `src` directory.
fn merge_dir_same_disk(
    src: &Path,
    dst: &Path,
    disk_id: i64,
    from_rel_base: &str,
    to_rel_base: &str,
    journal: &DirtyJournal,
) -> io::Result<()> {
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        let child_src = entry.path();
        let child_dst = dst.join(&name);
        let child_from_rel = format!("{}/{}", from_rel_base.trim_end_matches('/'), name_str);
        let child_to_rel = format!("{}/{}", to_rel_base.trim_end_matches('/'), name_str);

        if child_src.is_dir() && child_dst.is_dir() {
            merge_dir_same_disk(
                &child_src,
                &child_dst,
                disk_id,
                &child_from_rel,
                &child_to_rel,
                journal,
            )?;
        } else {
            fs::rename(&child_src, &child_dst)?;
            journal.record(
                disk_id,
                child_to_rel,
                DirtyOp::Rename {
                    from: child_from_rel,
                },
            );
        }
    }
    fs::remove_dir(src)?;
    Ok(())
}

fn sum_dir_bytes(dir: &Path, excludes: &[String], total: &mut u64) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        let lower = name.to_ascii_lowercase();
        if excludes.iter().any(|ex| {
            let ex_l = ex.to_ascii_lowercase();
            lower == ex_l || lower.starts_with(&ex_l)
        }) {
            continue;
        }
        let meta = entry.metadata()?;
        if meta.is_dir() {
            sum_dir_bytes(&entry.path(), excludes, total)?;
        } else {
            *total = total.saturating_add(meta.len());
        }
    }
    Ok(())
}
