use rayon::prelude::*;
use reed_solomon_erasure::galois_8::ReedSolomon;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::config::PoolConfig;
use crate::db::{
    ChunkKind, ChunkRecord, DiskRecord, DiskState, ExtentRecord, FileRecord, MetadataDb,
    StripeRecord, StripeState,
};
use crate::error::{Result, NifsError};

#[derive(Debug, Default, Clone)]
pub struct SyncReport {
    pub stripes_synced: usize,
    pub stripes_deferred: usize,
    pub blocks_encoded: u64,
    pub bytes_protected: u64,
}

#[derive(Debug, Default, Clone)]
pub struct ScrubReport {
    pub stripes_scrubbed: usize,
    pub blocks_verified: u64,
    pub corrupt_blocks_found: u64,
    pub blocks_healed: u64,
    pub unrecoverable_blocks: u64,
}

#[derive(Debug, Default, Clone)]
pub struct RecoveryReport {
    pub stripes_recovered: usize,
    pub stripes_unrecoverable: usize,
    pub files_restored: usize,
    pub parity_chunks_restored: usize,
    pub bytes_restored: u64,
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Checks whether a pause atomic (`-1` = not paused, `0` = paused indefinitely, `>0` = paused
/// until that Unix timestamp in seconds) is currently active, auto-clearing expired timers.
pub fn is_pause_active(pause_until: &AtomicI64) -> bool {
    let v = pause_until.load(Ordering::Relaxed);
    if v < 0 {
        return false;
    }
    if v == 0 {
        return true;
    }
    if unix_now() < v {
        true
    } else {
        let _ = pause_until.compare_exchange(v, -1, Ordering::SeqCst, Ordering::Relaxed);
        false
    }
}

fn parity_abs_path(disk: &DiskRecord, chunk: &ChunkRecord) -> Result<PathBuf> {
    let rel = chunk
        .parity_rel_path
        .as_deref()
        .ok_or_else(|| NifsError::Disk(format!("parity chunk {} missing path", chunk.chunk_id)))?;
    Ok(disk.mount_path.join(rel))
}

fn file_abs_path(disk: &DiskRecord, file: &FileRecord) -> PathBuf {
    disk.data_root_abs().join(&file.rel_path)
}

fn is_transient_disk_io_err(err: &std::io::Error) -> bool {
    // Windows: 21=ERROR_NOT_READY (drive spinning up / brief SAS PHY reset),
    //          31=ERROR_GEN_FAILURE, 32=ERROR_SHARING_VIOLATION, 33=ERROR_LOCK_VIOLATION,
    //          121=ERROR_SEM_TIMEOUT, 170=ERROR_BUSY,
    //          1117=ERROR_IO_DEVICE, 1167=ERROR_DEVICE_NOT_CONNECTED
    // Linux:   11=EAGAIN, 16=EBUSY
    matches!(err.raw_os_error(), Some(11 | 16 | 21 | 31 | 32 | 33 | 121 | 170 | 1117 | 1167))
}

/// Returns true if a data-file open/read error indicates the user deleted, renamed, truncated,
/// or locked (including Windows `STATUS_DELETE_PENDING` -> os error 5) the file mid-sync.
fn is_live_file_change_err(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::NotFound
            | std::io::ErrorKind::PermissionDenied
            | std::io::ErrorKind::UnexpectedEof
    ) || matches!(err.raw_os_error(), Some(2 | 3 | 5 | 32 | 33))
}

/// Retries a physical disk I/O operation up to 6 times (3s, 6s, 12s, 15s, 20s, 25s = 81s total)
/// on transient `ERROR_NOT_READY` / spin-up / SAS PHY reset errors before failing with full disk context.
fn retry_disk_io<T, F>(disk: &DiskRecord, op: &str, path: &Path, mut f: F) -> Result<T>
where
    F: FnMut() -> std::io::Result<T>,
{
    const BACKOFF_SECS: [u64; 6] = [3, 6, 12, 15, 20, 25];
    let mut attempt = 0usize;
    loop {
        match f() {
            Ok(val) => return Ok(val),
            Err(e) => {
                if attempt < BACKOFF_SECS.len() && is_transient_disk_io_err(&e) {
                    let wait = BACKOFF_SECS[attempt];
                    eprintln!(
                        "[nifs] Transient I/O error on disk '{}' during {} on '{}': {} — retrying in {}s ({}/{})",
                        disk.name,
                        op,
                        path.display(),
                        e,
                        wait,
                        attempt + 1,
                        BACKOFF_SECS.len()
                    );
                    std::thread::sleep(std::time::Duration::from_secs(wait));
                    attempt += 1;
                    continue;
                }
                return Err(disk_io_err(disk, op, path, e));
            }
        }
    }
}

fn disk_io_err(disk: &DiskRecord, op: &str, path: &Path, err: std::io::Error) -> NifsError {
    NifsError::Disk(format!(
        "Disk '{}' ({}) failed during {} on '{}': {}",
        disk.name,
        disk.mount_path.display(),
        op,
        path.display(),
        err
    ))
}

/// Resilient 8 MiB buffered writer for `.poolpar.tmp` parity staging files.
///
/// Tracks the exact `flushed_offset` already written to disk so that if a drive hits a
/// transient `ERROR_NOT_READY` (os error 21) / brief SAS PHY reset / TLER recovery mid-write,
/// it drops the stale OS handle, waits with exponential backoff (3s -> 6s -> 12s -> 15s),
/// reopens the staging file without truncating, seeks back to `flushed_offset`, and cleanly
/// retries the write without aborting the stripe.
struct ParityStageWriter {
    file: Option<File>,
    tmp_path: PathBuf,
    buf: Vec<u8>,
    flushed_offset: u64,
}

impl ParityStageWriter {
    const BUF_CAP: usize = 8 * 1024 * 1024;

    fn new(file: File, tmp_path: PathBuf) -> Self {
        Self {
            file: Some(file),
            tmp_path,
            buf: Vec::with_capacity(Self::BUF_CAP),
            flushed_offset: 0,
        }
    }

    fn write_block(&mut self, disk: &DiskRecord, data: &[u8]) -> Result<()> {
        self.buf.extend_from_slice(data);
        if self.buf.len() >= Self::BUF_CAP {
            self.flush_buffer(disk)?;
        }
        Ok(())
    }

    fn flush_buffer(&mut self, disk: &DiskRecord) -> Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        // Fast path: write directly to existing handle
        if let Some(ref mut f) = self.file {
            match f.write_all(&self.buf) {
                Ok(()) => {
                    self.flushed_offset += self.buf.len() as u64;
                    self.buf.clear();
                    return Ok(());
                }
                Err(e) if is_transient_disk_io_err(&e) => {
                    eprintln!(
                        "[nifs] Transient I/O error on disk '{}' during write parity block on '{}' at offset {}: {} — reopening with backoff",
                        disk.name,
                        self.tmp_path.display(),
                        self.flushed_offset,
                        e
                    );
                    self.file = None;
                }
                Err(e) => {
                    return Err(disk_io_err(disk, "write parity block", &self.tmp_path, e));
                }
            }
        }

        // Recovery path: wait with backoff, reopen without truncating, seek to exact flushed_offset, write
        let offset = self.flushed_offset;
        let path = self.tmp_path.clone();
        let data = &self.buf;
        let reopened = retry_disk_io(disk, "write parity block", &path, || {
            let mut f = OpenOptions::new().write(true).open(&path)?;
            f.seek(SeekFrom::Start(offset))?;
            f.write_all(data)?;
            Ok(f)
        })?;
        self.flushed_offset += self.buf.len() as u64;
        self.buf.clear();
        self.file = Some(reopened);
        Ok(())
    }

    fn finish_and_sync(mut self, disk: &DiskRecord) -> Result<()> {
        self.flush_buffer(disk)?;
        if let Some(f) = self.file.take() {
            if let Err(e) = f.sync_all() {
                drop(f);
                if is_transient_disk_io_err(&e) {
                    let path = self.tmp_path.clone();
                    retry_disk_io(disk, "sync parity file", &path, || {
                        let f2 = OpenOptions::new().write(true).open(&path)?;
                        f2.sync_all()
                    })?;
                } else {
                    return Err(disk_io_err(disk, "sync parity file", &self.tmp_path, e));
                }
            }
        } else {
            let path = self.tmp_path.clone();
            retry_disk_io(disk, "sync parity file", &path, || {
                let f2 = OpenOptions::new().write(true).open(&path)?;
                f2.sync_all()
            })?;
        }
        Ok(())
    }
}

/// Reads a single logical block (`block_index`) of a Data Chunk from its underlying whole files,
/// reusing a 1-entry `(file_id, File)` handle cache to avoid millions of redundant `File::open`
/// syscalls during sequential stripe reads. Unmapped/padding bytes are zero-filled.
fn read_data_chunk_block_cached(
    disk: &DiskRecord,
    extents: &[ExtentRecord],
    files_by_id: &HashMap<i64, FileRecord>,
    block_index: u64,
    block_size: u64,
    file_cache: &mut Option<(i64, File)>,
) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; block_size as usize];
    let block_start = block_index * block_size;
    let block_end = block_start + block_size;

    // `extents` are sorted by `chunk_offset ASC` — binary search to the first extent whose end
    // exceeds `block_start`, then break immediately once `chunk_offset >= block_end`. This turns
    // O(N) linear scans on small-file chunks (20k+ extents × 65k blocks) into O(log N)!
    let start_idx = extents.partition_point(|e| e.chunk_offset + e.length_bytes <= block_start);
    for ext in &extents[start_idx..] {
        let ext_start = ext.chunk_offset;
        if ext_start >= block_end {
            break;
        }
        let ext_end = ext_start + ext.length_bytes;
        if ext_end <= block_start {
            continue;
        }
        let overlap_start = block_start.max(ext_start);
        let overlap_end = block_end.min(ext_end);
        let len = (overlap_end - overlap_start) as usize;

        let buf_offset = (overlap_start - block_start) as usize;
        let file_seek = ext.file_offset + (overlap_start - ext_start);

        let file_rec = files_by_id
            .get(&ext.file_id)
            .ok_or_else(|| NifsError::Disk(format!("missing file record {}", ext.file_id)))?;
        let path = file_abs_path(disk, file_rec);

        // Fast path: reuse cached open file handle for sequential blocks of the same file
        let need_open = match file_cache {
            Some((fid, _)) => *fid != ext.file_id,
            None => true,
        };
        if need_open {
            *file_cache = None;
            let f = match File::open(&path) {
                Ok(f) => f,
                Err(e) if is_live_file_change_err(&e) => {
                    // Brief grace wait in case a user/app is atomically replacing the file
                    std::thread::sleep(std::time::Duration::from_secs(2));
                    match File::open(&path) {
                        Ok(f2) => f2,
                        Err(e2) if is_live_file_change_err(&e2) => {
                            return Err(NifsError::FileChangedDuringSync(format!(
                                "Disk '{}' file '{}' changed or locked during sync: {}",
                                disk.name,
                                path.display(),
                                e2
                            )));
                        }
                        Err(_) => retry_disk_io(disk, "open", &path, || File::open(&path))?,
                    }
                }
                Err(_) => retry_disk_io(disk, "open", &path, || File::open(&path))?,
            };
            *file_cache = Some((ext.file_id, f));
        }

        let read_res = if let Some((_, ref mut f)) = file_cache {
            f.seek(SeekFrom::Start(file_seek))
                .and_then(|_| f.read_exact(&mut buf[buf_offset..buf_offset + len]))
        } else {
            unreachable!()
        };

        if let Err(e) = read_res {
            // Invalidate cached handle and retry with fresh open + spin-up backoff
            *file_cache = None;
            if is_live_file_change_err(&e) {
                std::thread::sleep(std::time::Duration::from_secs(2));
                let retry_one = (|| -> std::io::Result<()> {
                    let mut f = File::open(&path)?;
                    f.seek(SeekFrom::Start(file_seek))?;
                    f.read_exact(&mut buf[buf_offset..buf_offset + len])?;
                    Ok(())
                })();
                if let Err(e2) = retry_one {
                    if is_live_file_change_err(&e2) {
                        return Err(NifsError::FileChangedDuringSync(format!(
                            "Disk '{}' file '{}' changed or locked during sync: {}",
                            disk.name,
                            path.display(),
                            e2
                        )));
                    }
                    return Err(disk_io_err(disk, "read", &path, e2));
                }
            } else if is_transient_disk_io_err(&e) {
                retry_disk_io(disk, "read", &path, || {
                    let mut f = File::open(&path)?;
                    f.seek(SeekFrom::Start(file_seek))?;
                    f.read_exact(&mut buf[buf_offset..buf_offset + len])?;
                    Ok(())
                })?;
            } else {
                return Err(disk_io_err(disk, "read", &path, e));
            }
        }
    }

    Ok(buf)
}

/// Reads a single logical block (`block_index`) of a Data Chunk from its underlying whole files.
/// Unmapped/padding bytes are zero-filled.
fn read_data_chunk_block(
    disk: &DiskRecord,
    extents: &[ExtentRecord],
    files_by_id: &HashMap<i64, FileRecord>,
    block_index: u64,
    block_size: u64,
) -> Result<Vec<u8>> {
    let mut cache = None;
    read_data_chunk_block_cached(disk, extents, files_by_id, block_index, block_size, &mut cache)
}

/// Writes a repaired/reconstructed logical block (`block_index`) back into the underlying
/// whole files mapped to that block.
fn write_data_chunk_block(
    target_root: &Path,
    extents: &[ExtentRecord],
    files_by_id: &HashMap<i64, FileRecord>,
    block_index: u64,
    block_size: u64,
    block_data: &[u8],
) -> Result<Vec<i64>> {
    let block_start = block_index * block_size;
    let block_end = block_start + block_size;
    let mut touched_files = Vec::new();

    for ext in extents {
        let ext_start = ext.chunk_offset;
        let ext_end = ext.chunk_offset + ext.length_bytes;
        if ext_end <= block_start || ext_start >= block_end {
            continue;
        }
        let overlap_start = block_start.max(ext_start);
        let overlap_end = block_end.min(ext_end);
        let len = (overlap_end - overlap_start) as usize;

        let buf_offset = (overlap_start - block_start) as usize;
        let file_seek = ext.file_offset + (overlap_start - ext_start);

        let file_rec = files_by_id
            .get(&ext.file_id)
            .ok_or_else(|| NifsError::Disk(format!("missing file record {}", ext.file_id)))?;
        let path = target_root.join(&file_rec.rel_path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .open(&path)?;
        f.seek(SeekFrom::Start(file_seek))?;
        f.write_all(&block_data[buf_offset..buf_offset + len])?;
        touched_files.push(ext.file_id);
    }

    Ok(touched_files)
}

fn read_parity_chunk_block(path: &Path, block_index: u64, block_size: u64) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; block_size as usize];
    let mut f = File::open(path)?;
    f.seek(SeekFrom::Start(block_index * block_size))?;
    f.read_exact(&mut buf)?;
    Ok(buf)
}

fn write_parity_chunk_block(path: &Path, block_index: u64, block_size: u64, data: &[u8]) -> Result<()> {
    let mut f = OpenOptions::new().write(true).read(true).open(path)?;
    f.seek(SeekFrom::Start(block_index * block_size))?;
    f.write_all(data)?;
    f.sync_data()?;
    Ok(())
}

/// Live progress snapshot emitted during [`sync_dirty_stripes_with_progress`].
#[derive(Debug, Clone, Default)]
pub struct SyncProgress {
    pub phase: String,
    pub stripes_done: usize,
    pub stripes_total: usize,
    pub bytes_done: u64,
    pub bytes_total: u64,
}

/// Syncs all DIRTY or interrupted SYNCING stripes, writing `.poolpar` files atomically
/// via temporary staging files and storing per-block BLAKE3 hashes in SQLite.
pub fn sync_dirty_stripes(db: &MetadataDb, cfg: &PoolConfig) -> Result<SyncReport> {
    sync_dirty_stripes_with_progress(db, cfg, None, |_| {})
}

/// Like [`sync_dirty_stripes`], supporting cooperative cancellation (keeping all already-finished
/// stripes CLEAN so the next sync resumes right where it left off), optional timed/manual pause,
/// and invoking `on_progress` as each block/stripe is encoded.
pub fn sync_dirty_stripes_with_progress<F>(
    db: &MetadataDb,
    cfg: &PoolConfig,
    cancel: Option<&AtomicBool>,
    on_progress: F,
) -> Result<SyncReport>
where
    F: FnMut(SyncProgress),
{
    sync_dirty_stripes_with_controls(db, cfg, cancel, None, on_progress)
}

/// Like [`sync_dirty_stripes_with_progress`], also accepting an optional `pause_until` atomic
/// (`-1` = active, `0` = paused until manually resumed, `>0` = paused until Unix timestamp).
pub fn sync_dirty_stripes_with_controls<F>(
    db: &MetadataDb,
    _cfg: &PoolConfig,
    cancel: Option<&AtomicBool>,
    pause_until: Option<&AtomicI64>,
    mut on_progress: F,
) -> Result<SyncReport>
where
    F: FnMut(SyncProgress),
{
    let mut report = SyncReport::default();
    let disks: HashMap<i64, DiskRecord> = db
        .list_disks()?
        .into_iter()
        .map(|d| (d.disk_id, d))
        .collect();

    let dirty_stripes: Vec<StripeRecord> = db
        .list_stripes()?
        .into_iter()
        .filter(|s| s.state == StripeState::Dirty || s.state == StripeState::Syncing)
        .collect();

    let stripes_total = dirty_stripes.len();
    // Estimate total data bytes to read/encode across all dirty stripes for accurate % and ETA.
    // Partial-stripe incremental syncs only count their dirty block ranges!
    let mut bytes_total = 0u64;
    for s in &dirty_stripes {
        if let Ok(chunks) = db.list_chunks_for_stripe(s.stripe_id) {
            let mut max_used = 0u64;
            let mut data_count = 0u64;
            let mut parity_chunks = Vec::new();
            for ch in &chunks {
                if ch.kind == ChunkKind::Data {
                    max_used = max_used.max(ch.used_bytes);
                    data_count += 1;
                } else {
                    parity_chunks.push(ch.clone());
                }
            }
            let num_blocks = if max_used == 0 {
                0
            } else {
                (max_used + s.block_size - 1) / s.block_size
            };
            let blocks_to_do = match resolve_incremental_ranges(
                db,
                &disks,
                s,
                &parity_chunks,
                num_blocks,
                s.block_size,
            ) {
                Some(ranges) => ranges.iter().map(|(a, b)| b - a).sum(),
                None => num_blocks,
            };
            bytes_total = bytes_total.saturating_add(blocks_to_do * s.block_size * data_count.max(1));
        }
    }

    let mut bytes_done = 0u64;
    for (idx, stripe) in dirty_stripes.iter().enumerate() {
        if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
            break;
        }
        on_progress(SyncProgress {
            phase: format!("Computing parity (stripe {}/{})", idx + 1, stripes_total),
            stripes_done: idx,
            stripes_total,
            bytes_done,
            bytes_total,
        });
        let base_bytes = bytes_done;
        let step_res = sync_single_stripe(db, &disks, stripe, cancel, pause_until, |stripe_bytes| {
            on_progress(SyncProgress {
                phase: format!("Computing parity (stripe {}/{})", idx + 1, stripes_total),
                stripes_done: idx,
                stripes_total,
                bytes_done: base_bytes.saturating_add(stripe_bytes),
                bytes_total,
            });
        });
        let (blocks, bytes, processed_bytes) = match step_res {
            Ok(Some(vals)) => vals,
            Ok(None) => {
                // Cancelled mid-stripe: staging files were cleaned up and stripe remains DIRTY
                break;
            }
            Err(NifsError::FileChangedDuringSync(reason)) => {
                // Live user file was deleted, renamed, or locked mid-sync: defer ONLY this stripe
                // (it remains DIRTY so the next sync re-scans and encodes it cleanly) and continue!
                report.stripes_deferred += 1;
                let _ = db.append_log(
                    "WARN",
                    "SYNC",
                    &format!(
                        "Deferred stripe {} (will catch up on next sync): {}",
                        stripe.stripe_id, reason
                    ),
                    500,
                );
                continue;
            }
            Err(e) => return Err(e),
        };
        bytes_done = base_bytes.saturating_add(processed_bytes);
        report.stripes_synced += 1;
        report.blocks_encoded += blocks;
        report.bytes_protected += bytes;
        on_progress(SyncProgress {
            phase: format!("Computing parity (stripe {}/{})", idx + 1, stripes_total),
            stripes_done: idx + 1,
            stripes_total,
            bytes_done,
            bytes_total,
        });
    }

    Ok(report)
}

/// Checks whether `stripe` qualifies for fast incremental block-range parity sync
/// (recomputing only dirty 1 MiB blocks instead of the full stripe).
///
/// Safety guarantees (falls back to full-stripe sync if ANY condition fails):
/// - Stripe must be `DIRTY` (never `SYNCING`, which forces full crash-recovery pass).
/// - `stripe_dirty_ranges` must have recorded partial ranges covering < 70% of `num_blocks`.
/// - Every parity chunk must already exist on disk with at least its previously synced length
///   (new parity chunks from `expand_parity` or missing files force full-stripe sync).
fn resolve_incremental_ranges(
    db: &MetadataDb,
    disks: &HashMap<i64, DiskRecord>,
    stripe: &StripeRecord,
    parity_chunks: &[ChunkRecord],
    num_blocks: u64,
    _block_size: u64,
) -> Option<Vec<(u64, u64)>> {
    if stripe.state != StripeState::Dirty || num_blocks == 0 {
        return None;
    }
    let ranges = db.get_stripe_dirty_ranges(stripe.stripe_id, num_blocks).ok()??;
    let dirty_blocks: u64 = ranges.iter().map(|(s, e)| e - s).sum();
    if dirty_blocks.saturating_mul(10) >= num_blocks.saturating_mul(7) {
        return None;
    }
    for pch in parity_chunks {
        if pch.used_bytes == 0 {
            return None;
        }
        let disk = disks.get(&pch.disk_id)?;
        let final_path = parity_abs_path(disk, pch).ok()?;
        let on_disk_len = fs::metadata(&final_path).ok()?.len();
        if on_disk_len < pch.used_bytes {
            return None;
        }
    }
    Some(ranges)
}

fn sync_single_stripe<F>(
    db: &MetadataDb,
    disks: &HashMap<i64, DiskRecord>,
    stripe: &StripeRecord,
    cancel: Option<&AtomicBool>,
    pause_until: Option<&AtomicI64>,
    mut on_bytes: F,
) -> Result<Option<(u64, u64, u64)>>
where
    F: FnMut(u64),
{
    let chunks = db.list_chunks_for_stripe(stripe.stripe_id)?;
    let k = stripe.data_shards;
    let p = stripe.parity_shards;
    let block_size = stripe.block_size;

    let rs = if p > 0 {
        Some(ReedSolomon::new(k, p).map_err(|e| NifsError::ReedSolomon(e.to_string()))?)
    } else {
        None
    };

    let mut data_chunks: HashMap<usize, ChunkRecord> = HashMap::new();
    let mut parity_chunks: Vec<ChunkRecord> = Vec::new();
    let mut max_used_bytes = 0u64;

    for ch in chunks {
        match ch.kind {
            ChunkKind::Data => {
                max_used_bytes = max_used_bytes.max(ch.used_bytes);
                data_chunks.insert(ch.slot_index, ch);
            }
            ChunkKind::Parity => {
                parity_chunks.push(ch);
            }
        }
    }
    parity_chunks.sort_by_key(|c| c.slot_index);

    if data_chunks.is_empty() {
        // Prune any empty 0-data-chunk zombie stripe cleanly instead of failing the sync
        let _ = db.conn().execute(
            "DELETE FROM chunks WHERE stripe_id = ?1",
            rusqlite::params![stripe.stripe_id],
        );
        let _ = db.conn().execute(
            "DELETE FROM stripes WHERE stripe_id = ?1",
            rusqlite::params![stripe.stripe_id],
        );
        return Ok(Some((0, 0, 0)));
    }

    if parity_chunks.len() != p {
        return Err(NifsError::Config(format!(
            "stripe {} expected {} parity chunks, found {}",
            stripe.stripe_id,
            p,
            parity_chunks.len()
        )));
    }

    let num_blocks = if max_used_bytes == 0 {
        0
    } else {
        (max_used_bytes + block_size - 1) / block_size
    };

    // Load extents and file metadata only for this stripe (constant low RAM!)
    let mut chunk_extents: HashMap<i64, Vec<ExtentRecord>> = HashMap::new();
    let mut files_by_id: HashMap<i64, FileRecord> = HashMap::new();
    for ch in data_chunks.values() {
        let exts = db.list_extents_for_chunk(ch.chunk_id)?;
        for ext in &exts {
            if !files_by_id.contains_key(&ext.file_id) {
                if let Some(f) = db.get_file(ext.file_id)? {
                    files_by_id.insert(f.file_id, f);
                }
            }
        }
        chunk_extents.insert(ch.chunk_id, exts);
    }

    // Mark stripe SYNCING before touching parity files (crash-recovery WAL state).
    // Check whether this stripe qualifies for the fast incremental block-range path
    // (only recomputing the dirty 1 MiB blocks instead of the entire 640 GiB stripe).
    let inc_ranges = resolve_incremental_ranges(
        db,
        disks,
        stripe,
        &parity_chunks,
        num_blocks,
        block_size,
    );
    db.set_stripe_state(stripe.stripe_id, StripeState::Syncing)?;

    let parity_bytes = num_blocks * block_size;
    let data_count_u64 = data_chunks.len().max(1) as u64;

    if let Some(ranges) = inc_ranges {
        let total_dirty_blocks: u64 = ranges.iter().map(|(a, b)| b - a).sum();
        let mut parity_files: Vec<(ChunkRecord, &DiskRecord, PathBuf, File)> =
            Vec::with_capacity(p);
        for pch in &parity_chunks {
            let disk = disks
                .get(&pch.disk_id)
                .ok_or_else(|| NifsError::Disk(format!("missing parity disk {}", pch.disk_id)))?;
            let final_path = parity_abs_path(disk, pch)?;
            let f = retry_disk_io(disk, "open parity file for incremental update", &final_path, || {
                let file = OpenOptions::new().read(true).write(true).open(&final_path)?;
                let cur_len = file.metadata().map(|m| m.len()).unwrap_or(0);
                if cur_len != parity_bytes {
                    file.set_len(parity_bytes)?;
                }
                Ok(file)
            })?;
            parity_files.push((pch.clone(), disk, final_path, f));
        }

        let slot_caches: Vec<std::sync::Mutex<Option<(i64, File)>>> =
            (0..k).map(|_| std::sync::Mutex::new(None)).collect();
        let read_pool = rayon::ThreadPoolBuilder::new().num_threads(4).build().ok();
        let zero_block = vec![0u8; block_size as usize];
        let mut parity_bufs: Vec<Vec<u8>> = (0..p).map(|_| vec![0u8; block_size as usize]).collect();
        let mut pending_hashes: Vec<(i64, u64, [u8; 32])> = Vec::new();
        let mut blocks_done: u64 = 0;
        let mut any_parity_written = false;

        for (start_b, end_b) in ranges {
            for block_idx in start_b..end_b {
                while pause_until.map_or(false, is_pause_active) {
                    if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(500));
                }
                if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
                    if !any_parity_written {
                        let _ = db.set_stripe_state(stripe.stripe_id, StripeState::Dirty);
                    }
                    // If parity was partially modified in-place, keep StripeState::Syncing so
                    // the next sync runs a full-stripe consistency pass on this single stripe.
                    return Ok(None);
                }

                let do_reads = || -> Result<Vec<Option<(Vec<u8>, (i64, [u8; 32]))>>> {
                    (0..k)
                        .into_par_iter()
                        .map(|slot| {
                            if let Some(ch) = data_chunks.get(&slot) {
                                let disk = disks.get(&ch.disk_id).ok_or_else(|| {
                                    NifsError::Disk(format!("missing data disk {}", ch.disk_id))
                                })?;
                                let exts = chunk_extents
                                    .get(&ch.chunk_id)
                                    .map(Vec::as_slice)
                                    .unwrap_or(&[]);
                                let mut cache_guard = slot_caches[slot].lock().unwrap();
                                let buf = read_data_chunk_block_cached(
                                    disk,
                                    exts,
                                    &files_by_id,
                                    block_idx,
                                    block_size,
                                    &mut cache_guard,
                                )?;
                                let hash = *blake3::hash(&buf).as_bytes();
                                Ok(Some((buf, (ch.chunk_id, hash))))
                            } else {
                                Ok(None)
                            }
                        })
                        .collect()
                };
                let read_results = match read_pool {
                    Some(ref rp) => rp.install(do_reads),
                    None => do_reads(),
                };
                let read_vec = match read_results {
                    Ok(v) => v,
                    Err(e @ NifsError::FileChangedDuringSync(_)) => {
                        if !any_parity_written {
                            let _ = db.set_stripe_state(stripe.stripe_id, StripeState::Dirty);
                        }
                        return Err(e);
                    }
                    Err(e) => return Err(e),
                };

                let mut data_bufs: Vec<Option<Vec<u8>>> = Vec::with_capacity(k);
                for slot_res in read_vec {
                    if let Some((buf, (cid, hash))) = slot_res {
                        pending_hashes.push((cid, block_idx, hash));
                        data_bufs.push(Some(buf));
                    } else {
                        data_bufs.push(None);
                    }
                }

                if let Some(ref rs) = rs {
                    {
                        let data_refs: Vec<&[u8]> = data_bufs
                            .iter()
                            .map(|opt| opt.as_deref().unwrap_or(zero_block.as_slice()))
                            .collect();
                        let mut parity_refs: Vec<&mut [u8]> =
                            parity_bufs.iter_mut().map(Vec::as_mut_slice).collect();
                        rs.encode_sep(&data_refs, &mut parity_refs)
                            .map_err(|e| NifsError::ReedSolomon(e.to_string()))?;
                    }

                    let parity_hashes: Vec<[u8; 32]> = parity_bufs
                        .par_iter()
                        .map(|b| *blake3::hash(b).as_bytes())
                        .collect();

                    let byte_off = block_idx * block_size;
                    for (i, (_, pdisk, ppath, pfile)) in parity_files.iter_mut().enumerate() {
                        retry_disk_io(pdisk, "write incremental parity block", ppath, || {
                            pfile.seek(SeekFrom::Start(byte_off))?;
                            pfile.write_all(&parity_bufs[i])
                        })?;
                        pending_hashes.push((parity_chunks[i].chunk_id, block_idx, parity_hashes[i]));
                    }
                    any_parity_written = true;
                }

                blocks_done += 1;
                if blocks_done % 4 == 0 || blocks_done == total_dirty_blocks {
                    on_bytes(blocks_done * block_size * data_count_u64);
                }
            }
        }

        drop(slot_caches);
        db.upsert_block_hashes_batched(&pending_hashes)?;
        for (pch, pdisk, ppath, pfile) in parity_files {
            retry_disk_io(pdisk, "sync incremental parity file", &ppath, || pfile.sync_data())?;
            db.update_chunk_used_bytes(pch.chunk_id, parity_bytes)?;
        }

        let clean_ids: Vec<i64> = files_by_id.keys().copied().collect();
        db.mark_files_clean_batched(&clean_ids)?;
        db.mark_stripe_synced(stripe.stripe_id, unix_now())?;

        let protected_bytes: u64 = data_chunks.values().map(|c| c.used_bytes).sum();
        let processed_bytes = total_dirty_blocks * block_size * data_count_u64;
        return Ok(Some((total_dirty_blocks, protected_bytes, processed_bytes)));
    }

    // Full-stripe atomic staging path (`<stripe_xxx_pN.poolpar>.tmp`, pre-allocated once
    // with resilient 8 MiB ParityStageWriter and atomic swap into place).
    let mut staging_files: Vec<(ChunkRecord, &DiskRecord, PathBuf, PathBuf, ParityStageWriter)> =
        Vec::with_capacity(p);
    for pch in &parity_chunks {
        let disk = disks
            .get(&pch.disk_id)
            .ok_or_else(|| NifsError::Disk(format!("missing parity disk {}", pch.disk_id)))?;
        let final_path = parity_abs_path(disk, pch)?;
        if let Some(parent) = final_path.parent() {
            retry_disk_io(disk, "create parity dir", parent, || fs::create_dir_all(parent))?;
        }
        let tmp_path = PathBuf::from(format!("{}.tmp", final_path.to_string_lossy()));
        let f = retry_disk_io(disk, "create parity staging file", &tmp_path, || {
            let file = File::create(&tmp_path)?;
            if parity_bytes > 0 {
                let _ = file.set_len(parity_bytes);
            }
            Ok(file)
        })?;
        let writer = ParityStageWriter::new(f, tmp_path.clone());
        staging_files.push((pch.clone(), disk, final_path, tmp_path, writer));
    }

    // Per-slot open file handle cache (avoids ~1.3M File::open syscalls per 64 GiB stripe)
    // and bounded 4-thread read pool so we keep SAS2 expanders & older SATA drives stable.
    let slot_caches: Vec<std::sync::Mutex<Option<(i64, File)>>> =
        (0..k).map(|_| std::sync::Mutex::new(None)).collect();
    let read_pool = rayon::ThreadPoolBuilder::new().num_threads(4).build().ok();

    // Stream block-by-block through bounded parallel disk reads + SIMD BLAKE3 + Reed-Solomon,
    // batching SQLite hash inserts in a single transaction per stripe for maximum speed.
    let zero_block = vec![0u8; block_size as usize];
    let mut parity_bufs: Vec<Vec<u8>> = (0..p).map(|_| vec![0u8; block_size as usize]).collect();
    let mut pending_hashes: Vec<(i64, u64, [u8; 32])> = Vec::new();

    for block_idx in 0..num_blocks {
        // Cooperatively pause between blocks when user paused sync (still respects cancel!)
        while pause_until.map_or(false, is_pause_active) {
            if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
        if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
            // Abort only this in-flight stripe cleanly: drop/delete .tmp files & leave DIRTY
            for (_, _, _, tmp_path, f) in staging_files {
                drop(f);
                let _ = fs::remove_file(&tmp_path);
            }
            let _ = db.set_stripe_state(stripe.stripe_id, StripeState::Dirty);
            return Ok(None);
        }
        // Read populated data disks via bounded concurrency + cached open file handles + SIMD BLAKE3.
        // Empty slots return `None` (zero heap allocation / zero memcpy) and borrow `&zero_block`!
        let do_reads = || -> Result<Vec<Option<(Vec<u8>, (i64, [u8; 32]))>>> {
            (0..k)
                .into_par_iter()
                .map(|slot| {
                    if let Some(ch) = data_chunks.get(&slot) {
                        let disk = disks.get(&ch.disk_id).ok_or_else(|| {
                            NifsError::Disk(format!("missing data disk {}", ch.disk_id))
                        })?;
                        let exts = chunk_extents
                            .get(&ch.chunk_id)
                            .map(Vec::as_slice)
                            .unwrap_or(&[]);
                        let mut cache_guard = slot_caches[slot].lock().unwrap();
                        let buf = read_data_chunk_block_cached(
                            disk,
                            exts,
                            &files_by_id,
                            block_idx,
                            block_size,
                            &mut cache_guard,
                        )?;
                        let hash = *blake3::hash(&buf).as_bytes();
                        Ok(Some((buf, (ch.chunk_id, hash))))
                    } else {
                        Ok(None)
                    }
                })
                .collect()
        };
        let read_results = match read_pool {
            Some(ref rp) => rp.install(do_reads),
            None => do_reads(),
        };

        let mut data_bufs: Vec<Option<Vec<u8>>> = Vec::with_capacity(k);
        let read_vec = match read_results {
            Ok(v) => v,
            Err(e @ NifsError::FileChangedDuringSync(_)) => {
                // Cleanly drop & remove .tmp staging files and leave this stripe DIRTY
                for (_, _, _, tmp_path, f) in staging_files {
                    drop(f);
                    let _ = fs::remove_file(&tmp_path);
                }
                let _ = db.set_stripe_state(stripe.stripe_id, StripeState::Dirty);
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        for slot_res in read_vec {
            if let Some((buf, (cid, hash))) = slot_res {
                pending_hashes.push((cid, block_idx, hash));
                data_bufs.push(Some(buf));
            } else {
                data_bufs.push(None);
            }
        }

        if let Some(ref rs) = rs {
            {
                let data_refs: Vec<&[u8]> = data_bufs
                    .iter()
                    .map(|opt| opt.as_deref().unwrap_or(zero_block.as_slice()))
                    .collect();
                let mut parity_refs: Vec<&mut [u8]> = parity_bufs.iter_mut().map(Vec::as_mut_slice).collect();
                rs.encode_sep(&data_refs, &mut parity_refs)
                    .map_err(|e| NifsError::ReedSolomon(e.to_string()))?;
            }

            let parity_hashes: Vec<[u8; 32]> = parity_bufs
                .par_iter()
                .map(|b| *blake3::hash(b).as_bytes())
                .collect();

            for (i, (_, pdisk, _, _, writer)) in staging_files.iter_mut().enumerate() {
                writer.write_block(pdisk, &parity_bufs[i])?;
                pending_hashes.push((parity_chunks[i].chunk_id, block_idx, parity_hashes[i]));
            }
        }

        if (block_idx + 1) % 4 == 0 || block_idx + 1 == num_blocks {
            let processed = (block_idx + 1) * block_size * (data_chunks.len().max(1) as u64);
            on_bytes(processed);
        }
    }

    // Close all cached read handles before committing
    drop(slot_caches);

    // Commit block hashes in bounded 25k-row batches so the SQLite write lock is held only briefly
    // per batch (prevents `database is locked` when concurrent Web UI / background writers run).
    db.upsert_block_hashes_batched(&pending_hashes)?;

    // Flush ParityStageWriter, sync to platter (with transient retry), and atomically swap into place
    for (pch, pdisk, final_path, tmp_path, writer) in staging_files {
        writer.finish_and_sync(pdisk)?;
        if final_path.exists() {
            retry_disk_io(pdisk, "replace old parity file", &final_path, || {
                fs::remove_file(&final_path)
            })?;
        }
        retry_disk_io(pdisk, "finalize parity file", &final_path, || {
            fs::rename(&tmp_path, &final_path)
        })?;
        db.update_chunk_used_bytes(pch.chunk_id, parity_bytes)?;
    }

    // Mark all files in this stripe CLEAN in bounded batches
    let clean_ids: Vec<i64> = files_by_id.keys().copied().collect();
    db.mark_files_clean_batched(&clean_ids)?;
    db.mark_stripe_synced(stripe.stripe_id, unix_now())?;

    let protected_bytes: u64 = data_chunks.values().map(|c| c.used_bytes).sum();
    let processed_bytes = num_blocks * block_size * (data_chunks.len().max(1) as u64);
    Ok(Some((num_blocks, protected_bytes, processed_bytes)))
}

/// Verifies every block in every CLEAN stripe against stored BLAKE3 hashes.
/// When `auto_heal` is true, any corrupt data or parity block (up to P per stripe)
/// is reconstructed via Reed-Solomon, hash-verified, and repaired on disk.
pub fn scrub_pool(db: &MetadataDb, auto_heal: bool) -> Result<ScrubReport> {
    scrub_partial(db, None, auto_heal)
}

/// Live progress snapshot emitted during [`scrub_partial_with_progress`].
#[derive(Debug, Clone, Default)]
pub struct ScrubProgress {
    pub stripes_done: usize,
    pub stripes_total: usize,
    pub blocks_verified: u64,
    pub corrupt_found: u64,
    pub blocks_healed: u64,
    pub paused_for_busy: bool,
    pub skipped_busy_stripes: usize,
    pub active_disk_ids: Vec<i64>,
}

/// Rolling scrub: verifies up to `max_stripes` CLEAN stripes ordered by oldest-scrubbed first.
pub fn scrub_partial(
    db: &MetadataDb,
    max_stripes: Option<usize>,
    auto_heal: bool,
) -> Result<ScrubReport> {
    scrub_partial_with_progress(db, max_stripes, auto_heal, None, |_| false, |_| {})
}

/// Like [`scrub_partial`], supporting cooperative cancellation, per-disk busy pause/skip
/// (`is_disk_busy(disk_id)`), and live [`ScrubProgress`] updates.
pub fn scrub_partial_with_progress<B, F>(
    db: &MetadataDb,
    max_stripes: Option<usize>,
    auto_heal: bool,
    cancel: Option<&AtomicBool>,
    is_disk_busy: B,
    mut on_progress: F,
) -> Result<ScrubReport>
where
    B: Fn(i64) -> bool,
    F: FnMut(ScrubProgress),
{
    let mut report = ScrubReport::default();
    let disks: HashMap<i64, DiskRecord> = db
        .list_disks()?
        .into_iter()
        .map(|d| (d.disk_id, d))
        .collect();

    let clean_stripes = db.list_clean_stripes_for_scrub()?;
    let limit = max_stripes.unwrap_or(clean_stripes.len()).min(clean_stripes.len());
    let mut skipped_busy = 0usize;

    for stripe in clean_stripes.into_iter() {
        if report.stripes_scrubbed >= limit {
            break;
        }
        if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
            break;
        }
        let stripe_disk_ids: Vec<i64> = db
            .list_chunks_for_stripe(stripe.stripe_id)?
            .into_iter()
            .map(|c| c.disk_id)
            .collect();

        // If any disk in this stripe is actively serving read/write traffic, wait briefly
        // (or skip to another idle stripe if still busy) so foreground I/O is never slowed down!
        let mut waited = 0u32;
        while stripe_disk_ids.iter().any(|&did| is_disk_busy(did)) {
            on_progress(ScrubProgress {
                stripes_done: report.stripes_scrubbed,
                stripes_total: limit,
                blocks_verified: report.blocks_verified,
                corrupt_found: report.corrupt_blocks_found,
                blocks_healed: report.blocks_healed,
                paused_for_busy: true,
                skipped_busy_stripes: skipped_busy,
                active_disk_ids: Vec::new(),
            });
            if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
                return Ok(report);
            }
            if waited >= 8 {
                // Busy for >2s — skip this stripe for now and try the next idle stripe
                skipped_busy += 1;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(250));
            waited += 1;
        }
        if stripe_disk_ids.iter().any(|&did| is_disk_busy(did)) {
            continue;
        }

        // Clear any prior "paused for busy" UI state immediately before scrubbing this stripe
        on_progress(ScrubProgress {
            stripes_done: report.stripes_scrubbed,
            stripes_total: limit,
            blocks_verified: report.blocks_verified,
            corrupt_found: report.corrupt_blocks_found,
            blocks_healed: report.blocks_healed,
            paused_for_busy: false,
            skipped_busy_stripes: skipped_busy,
            active_disk_ids: stripe_disk_ids.clone(),
        });

        let completed = scrub_single_stripe(
            db,
            &disks,
            &stripe,
            &stripe_disk_ids,
            auto_heal,
            cancel,
            &is_disk_busy,
            &mut report,
            |rep, paused| {
                on_progress(ScrubProgress {
                    stripes_done: rep.stripes_scrubbed,
                    stripes_total: limit,
                    blocks_verified: rep.blocks_verified,
                    corrupt_found: rep.corrupt_blocks_found,
                    blocks_healed: rep.blocks_healed,
                    paused_for_busy: paused,
                    skipped_busy_stripes: skipped_busy,
                    active_disk_ids: if paused { Vec::new() } else { stripe_disk_ids.clone() },
                });
            },
        )?;
        if !completed {
            // Cancelled mid-stripe — do not mark stripe scrubbed
            break;
        }
        db.mark_stripe_scrubbed(stripe.stripe_id, unix_now())?;
        report.stripes_scrubbed += 1;

        on_progress(ScrubProgress {
            stripes_done: report.stripes_scrubbed,
            stripes_total: limit,
            blocks_verified: report.blocks_verified,
            corrupt_found: report.corrupt_blocks_found,
            blocks_healed: report.blocks_healed,
            paused_for_busy: false,
            skipped_busy_stripes: skipped_busy,
            active_disk_ids: Vec::new(),
        });
    }

    Ok(report)
}

/// Verifies all blocks of a single chunk against stored BLAKE3 hashes.
/// Returns `Ok(true)` if every block is readable and matches its hash, `Ok(false)` otherwise.
pub fn verify_chunk_blocks(
    db: &MetadataDb,
    disk: &DiskRecord,
    chunk: &ChunkRecord,
) -> Result<bool> {
    let stripe = db
        .list_stripes()?
        .into_iter()
        .find(|s| s.stripe_id == chunk.stripe_id)
        .ok_or_else(|| NifsError::Disk(format!("missing stripe {}", chunk.stripe_id)))?;
    let block_size = stripe.block_size;
    let num_blocks = if chunk.used_bytes == 0 {
        0
    } else {
        (chunk.used_bytes + block_size - 1) / block_size
    };

    match chunk.kind {
        ChunkKind::Parity => {
            let path = parity_abs_path(disk, chunk)?;
            for b in 0..num_blocks {
                let Ok(buf) = read_parity_chunk_block(&path, b, block_size) else {
                    return Ok(false);
                };
                if let Some(expected) = db.get_block_hash(chunk.chunk_id, b)? {
                    if *blake3::hash(&buf).as_bytes() != expected {
                        return Ok(false);
                    }
                }
            }
        }
        ChunkKind::Data => {
            let exts = db.list_extents_for_chunk(chunk.chunk_id)?;
            let mut files_by_id = HashMap::new();
            for ext in &exts {
                if !files_by_id.contains_key(&ext.file_id) {
                    if let Some(f) = db.get_file(ext.file_id)? {
                        files_by_id.insert(f.file_id, f);
                    }
                }
            }
            for b in 0..num_blocks {
                let Ok(buf) = read_data_chunk_block(disk, &exts, &files_by_id, b, block_size) else {
                    return Ok(false);
                };
                if let Some(expected) = db.get_block_hash(chunk.chunk_id, b)? {
                    if *blake3::hash(&buf).as_bytes() != expected {
                        return Ok(false);
                    }
                }
            }
        }
    }

    Ok(true)
}

/// Reconstructs a single damaged/unreadable chunk directly onto `target_disk` using its
/// stripe's remaining healthy data + parity chunks (used during dying-disk evacuation).
pub fn reconstruct_chunk_to_disk(
    db: &MetadataDb,
    target_chunk: &ChunkRecord,
    target_disk: &DiskRecord,
) -> Result<()> {
    let disks: HashMap<i64, DiskRecord> = db
        .list_disks()?
        .into_iter()
        .map(|d| (d.disk_id, d))
        .collect();
    let stripe = db
        .list_stripes()?
        .into_iter()
        .find(|s| s.stripe_id == target_chunk.stripe_id)
        .ok_or_else(|| NifsError::Recovery(format!("missing stripe {}", target_chunk.stripe_id)))?;
    let chunks = db.list_chunks_for_stripe(stripe.stripe_id)?;
    let k = stripe.data_shards;
    let p = stripe.parity_shards;
    let block_size = stripe.block_size;
    if p == 0 {
        return Err(NifsError::Recovery(
            "cannot reconstruct chunk from parity when redundancy is disabled (P=0)".into(),
        ));
    }

    let mut by_slot: HashMap<usize, ChunkRecord> = HashMap::new();
    let mut max_used = 0u64;
    for ch in chunks {
        if ch.kind == ChunkKind::Data {
            max_used = max_used.max(ch.used_bytes);
        }
        by_slot.insert(ch.slot_index, ch);
    }

    let num_blocks = if max_used == 0 {
        0
    } else {
        (max_used + block_size - 1) / block_size
    };

    let mut chunk_extents: HashMap<i64, Vec<ExtentRecord>> = HashMap::new();
    let mut files_by_id: HashMap<i64, FileRecord> = HashMap::new();
    for ch in by_slot.values() {
        if ch.kind == ChunkKind::Data {
            let exts = db.list_extents_for_chunk(ch.chunk_id)?;
            for ext in &exts {
                if !files_by_id.contains_key(&ext.file_id) {
                    if let Some(f) = db.get_file(ext.file_id)? {
                        files_by_id.insert(f.file_id, f);
                    }
                }
            }
            chunk_extents.insert(ch.chunk_id, exts);
        }
    }

    let rs = if p > 0 {
        Some(ReedSolomon::new(k, p).map_err(|e| NifsError::ReedSolomon(e.to_string()))?)
    } else {
        None
    };
    let zero_block = vec![0u8; block_size as usize];

    let mut parity_out = if target_chunk.kind == ChunkKind::Parity {
        let out_p = parity_abs_path(target_disk, target_chunk)?;
        if let Some(parent) = out_p.parent() {
            fs::create_dir_all(parent)?;
        }
        Some(File::create(out_p)?)
    } else {
        None
    };

    for block_idx in 0..num_blocks {
        let mut shards: Vec<Option<Vec<u8>>> = Vec::with_capacity(k + p);
        for slot in 0..(k + p) {
            let Some(ch) = by_slot.get(&slot) else {
                shards.push(Some(zero_block.clone()));
                continue;
            };
            if ch.chunk_id == target_chunk.chunk_id {
                shards.push(None);
                continue;
            }
            let disk = &disks[&ch.disk_id];
            if disk.state == DiskState::Offline {
                shards.push(None);
                continue;
            }
            let buf = match ch.kind {
                ChunkKind::Data => {
                    let exts = chunk_extents.get(&ch.chunk_id).map(Vec::as_slice).unwrap_or(&[]);
                    read_data_chunk_block(disk, exts, &files_by_id, block_idx, block_size)?
                }
                ChunkKind::Parity => {
                    let path = parity_abs_path(disk, ch)?;
                    read_parity_chunk_block(&path, block_idx, block_size)?
                }
            };
            shards.push(Some(buf));
        }

        let rs_ref = rs
            .as_ref()
            .ok_or_else(|| NifsError::Recovery("redundancy disabled (P=0)".into()))?;
        rs_ref
            .reconstruct(&mut shards)
            .map_err(|e| NifsError::ReedSolomon(e.to_string()))?;

        let recovered = shards[target_chunk.slot_index]
            .as_ref()
            .ok_or_else(|| NifsError::Recovery("reconstructed shard missing".into()))?;

        if let Some(expected) = db.get_block_hash(target_chunk.chunk_id, block_idx)? {
            if *blake3::hash(recovered).as_bytes() != expected {
                return Err(NifsError::Recovery(format!(
                    "reconstructed block hash mismatch on chunk {} block {}",
                    target_chunk.chunk_id, block_idx
                )));
            }
        }

        match target_chunk.kind {
            ChunkKind::Data => {
                let exts = chunk_extents
                    .get(&target_chunk.chunk_id)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                write_data_chunk_block(
                    &target_disk.data_root_abs(),
                    exts,
                    &files_by_id,
                    block_idx,
                    block_size,
                    recovered,
                )?;
            }
            ChunkKind::Parity => {
                if let Some(ref mut f) = parity_out {
                    f.write_all(recovered)?;
                }
            }
        }
    }

    if let Some(f) = parity_out {
        f.sync_all()?;
    }
    Ok(())
}

fn scrub_single_stripe<B, F>(
    db: &MetadataDb,
    disks: &HashMap<i64, DiskRecord>,
    stripe: &StripeRecord,
    stripe_disk_ids: &[i64],
    auto_heal: bool,
    cancel: Option<&AtomicBool>,
    is_disk_busy: &B,
    report: &mut ScrubReport,
    mut on_block_progress: F,
) -> Result<bool>
where
    B: Fn(i64) -> bool,
    F: FnMut(&ScrubReport, bool),
{
    let chunks = db.list_chunks_for_stripe(stripe.stripe_id)?;
    let k = stripe.data_shards;
    let p = stripe.parity_shards;
    let block_size = stripe.block_size;
    let rs = if p > 0 {
        Some(ReedSolomon::new(k, p).map_err(|e| NifsError::ReedSolomon(e.to_string()))?)
    } else {
        None
    };

    let mut by_slot: HashMap<usize, ChunkRecord> = HashMap::new();
    let mut max_used = 0u64;
    for ch in chunks {
        if ch.kind == ChunkKind::Data {
            max_used = max_used.max(ch.used_bytes);
        }
        by_slot.insert(ch.slot_index, ch);
    }

    let num_blocks = if max_used == 0 {
        0
    } else {
        (max_used + block_size - 1) / block_size
    };

    let mut chunk_extents: HashMap<i64, Vec<ExtentRecord>> = HashMap::new();
    let mut files_by_id: HashMap<i64, FileRecord> = HashMap::new();
    let mut chunk_hashes: HashMap<i64, HashMap<u64, [u8; 32]>> = HashMap::new();
    for ch in by_slot.values() {
        if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
            return Ok(false);
        }
        // Bulk-load all expected BLAKE3 hashes for this chunk in 1 SQLite query (eliminates ~720k
        // per-block SQLite queries per stripe and avoids blocking Web UI config saves!).
        chunk_hashes.insert(ch.chunk_id, db.list_block_hashes_for_chunk(ch.chunk_id)?);
        if ch.kind == ChunkKind::Data {
            let exts = db.list_extents_for_chunk(ch.chunk_id)?;
            for ext in &exts {
                if !files_by_id.contains_key(&ext.file_id) {
                    if let Some(f) = db.get_file(ext.file_id)? {
                        files_by_id.insert(f.file_id, f);
                    }
                }
            }
            chunk_extents.insert(ch.chunk_id, exts);
        }
    }

    let zero_block = vec![0u8; block_size as usize];
    let mut data_caches: Vec<Option<(i64, File)>> = (0..(k + p)).map(|_| None).collect();
    let mut parity_caches: HashMap<usize, File> = HashMap::new();

    for block_idx in 0..num_blocks {
        if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
            return Ok(false);
        }
        // Pause mid-stripe whenever any disk in this stripe becomes busy (e.g., large copy or
        // Plex stream), resuming cleanly once all disks in the stripe are idle again.
        if block_idx % 64 == 0 && stripe_disk_ids.iter().any(|&did| is_disk_busy(did)) {
            on_block_progress(report, true);
            while stripe_disk_ids.iter().any(|&did| is_disk_busy(did)) {
                if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
                    return Ok(false);
                }
                std::thread::sleep(std::time::Duration::from_millis(500));
            }
            on_block_progress(report, false);
        }
        let mut shards: Vec<Option<Vec<u8>>> = Vec::with_capacity(k + p);
        let mut bad_slots: Vec<usize> = Vec::new();
        let mut stripe_block_has_unsynced_change = false;

        for slot in 0..(k + p) {
            let Some(ch) = by_slot.get(&slot) else {
                // Unallocated data slot is always logical zeros
                shards.push(Some(zero_block.clone()));
                continue;
            };
            let disk = disks
                .get(&ch.disk_id)
                .ok_or_else(|| NifsError::Disk(format!("missing disk {}", ch.disk_id)))?;

            // CRITICAL SAFETY GUARD: Before verifying or auto-healing a data block, check
            // whether any file mapped into this block was legitimately modified (size or mtime
            // changed) or deleted since the last parity sync. User/app edits awaiting Sync are
            // NEVER bit-rot — auto-healing them would overwrite new data with stale parity!
            if ch.kind == ChunkKind::Data {
                let exts = chunk_extents.get(&ch.chunk_id).map(Vec::as_slice).unwrap_or(&[]);
                if block_has_unsynced_file_change(disk, exts, &files_by_id, block_idx, block_size) {
                    stripe_block_has_unsynced_change = true;
                    break;
                }
            }

            let read_res = match ch.kind {
                ChunkKind::Data => {
                    let exts = chunk_extents.get(&ch.chunk_id).map(Vec::as_slice).unwrap_or(&[]);
                    read_data_chunk_block_cached(
                        disk,
                        exts,
                        &files_by_id,
                        block_idx,
                        block_size,
                        &mut data_caches[slot],
                    )
                }
                ChunkKind::Parity => {
                    let path = parity_abs_path(disk, ch)?;
                    let mut buf = vec![0u8; block_size as usize];
                    let res = (|| -> std::io::Result<()> {
                        if !parity_caches.contains_key(&slot) {
                            parity_caches.insert(slot, File::open(&path)?);
                        }
                        let f = parity_caches.get_mut(&slot).unwrap();
                        f.seek(SeekFrom::Start(block_idx * block_size))?;
                        f.read_exact(&mut buf)
                    })();
                    match res {
                        Ok(()) => Ok(buf),
                        Err(_) => {
                            parity_caches.remove(&slot);
                            retry_disk_io(disk, "read parity block during scrub", &path, || {
                                let mut f = File::open(&path)?;
                                f.seek(SeekFrom::Start(block_idx * block_size))?;
                                let mut b = vec![0u8; block_size as usize];
                                f.read_exact(&mut b)?;
                                Ok(b)
                            })
                        }
                    }
                }
            };

            let expected_hash = chunk_hashes
                .get(&ch.chunk_id)
                .and_then(|m| m.get(&block_idx))
                .copied();
            report.blocks_verified += 1;

            match read_res {
                Ok(buf) => {
                    let actual_hash = *blake3::hash(&buf).as_bytes();
                    if expected_hash.map(|h| h == actual_hash).unwrap_or(true) {
                        shards.push(Some(buf));
                    } else {
                        // Re-check file metadata in case a live edit happened mid-read
                        if ch.kind == ChunkKind::Data {
                            let exts = chunk_extents.get(&ch.chunk_id).map(Vec::as_slice).unwrap_or(&[]);
                            if block_has_unsynced_file_change(disk, exts, &files_by_id, block_idx, block_size) {
                                stripe_block_has_unsynced_change = true;
                                break;
                            }
                        }
                        report.corrupt_blocks_found += 1;
                        bad_slots.push(slot);
                        shards.push(None);
                    }
                }
                Err(NifsError::FileChangedDuringSync(_)) => {
                    // File was modified, renamed, deleted, or exclusively locked mid-scrub — NOT bit-rot!
                    stripe_block_has_unsynced_change = true;
                    break;
                }
                Err(e) => {
                    // Propagate transient/hard disk errors (e.g. ERROR_NOT_READY os error 21) with
                    // the disk name intact instead of treating an unreachable disk as bit-rot and
                    // attempting an auto-heal write against it.
                    return Err(e);
                }
            }
        }

        if stripe_block_has_unsynced_change {
            if (block_idx + 1) % 16 == 0 || block_idx + 1 == num_blocks {
                on_block_progress(report, false);
            }
            continue;
        }

        if (block_idx + 1) % 16 == 0 || block_idx + 1 == num_blocks {
            on_block_progress(report, false);
        }

        if bad_slots.is_empty() {
            continue;
        }
        if bad_slots.len() > p {
            report.unrecoverable_blocks += bad_slots.len() as u64;
            continue;
        }
        if !auto_heal {
            continue;
        }

        let Some(ref rs) = rs else {
            report.unrecoverable_blocks += bad_slots.len() as u64;
            continue;
        };

        rs.reconstruct(&mut shards)
            .map_err(|e| NifsError::ReedSolomon(e.to_string()))?;

        for slot in bad_slots {
            let ch = &by_slot[&slot];
            let disk = &disks[&ch.disk_id];
            let repaired = shards[slot].as_ref().unwrap();

            // Double-check reconstructed block against stored BLAKE3 hash before writing!
            if let Some(expected) = chunk_hashes
                .get(&ch.chunk_id)
                .and_then(|m| m.get(&block_idx))
                .copied()
            {
                let actual = *blake3::hash(repaired).as_bytes();
                if actual != expected {
                    report.unrecoverable_blocks += 1;
                    continue;
                }
            }

            // Close any cached read handle on this slot before writing the repaired block
            data_caches[slot] = None;
            parity_caches.remove(&slot);

            match ch.kind {
                ChunkKind::Data => {
                    let exts = chunk_extents.get(&ch.chunk_id).map(Vec::as_slice).unwrap_or(&[]);
                    // Final safety check right before writing repaired bytes to disk
                    if block_has_unsynced_file_change(disk, exts, &files_by_id, block_idx, block_size) {
                        continue;
                    }
                    write_data_chunk_block(
                        &disk.data_root_abs(),
                        exts,
                        &files_by_id,
                        block_idx,
                        block_size,
                        repaired,
                    )
                    .map_err(|e| {
                        NifsError::Disk(format!(
                            "Disk '{}' ({}) failed writing healed data block {}: {}",
                            disk.name,
                            disk.mount_path.display(),
                            block_idx,
                            e
                        ))
                    })?;
                }
                ChunkKind::Parity => {
                    let path = parity_abs_path(disk, ch)?;
                    write_parity_chunk_block(&path, block_idx, block_size, repaired).map_err(|e| {
                        NifsError::Disk(format!(
                            "Disk '{}' ({}) failed writing healed parity block {} on '{}': {}",
                            disk.name,
                            disk.mount_path.display(),
                            block_idx,
                            path.display(),
                            e
                        ))
                    })?;
                }
            }
            report.blocks_healed += 1;
        }
    }

    Ok(true)
}

/// Returns `true` if any file overlapping `block_idx` in `extents` has been deleted, resized,
/// or modified (`mtime_ns` changed) since the last parity sync.
///
/// Used by `scrub_single_stripe` so legitimate user/app edits awaiting Sync are NEVER mistaken
/// for silent bit-rot or overwritten with stale parity!
fn block_has_unsynced_file_change(
    disk: &DiskRecord,
    extents: &[ExtentRecord],
    files_by_id: &HashMap<i64, FileRecord>,
    block_idx: u64,
    block_size: u64,
) -> bool {
    let block_start = block_idx * block_size;
    let block_end = block_start + block_size;
    let start_idx = extents.partition_point(|e| e.chunk_offset + e.length_bytes <= block_start);
    for ext in &extents[start_idx..] {
        if ext.chunk_offset >= block_end {
            break;
        }
        if ext.chunk_offset + ext.length_bytes <= block_start {
            continue;
        }
        let Some(file_rec) = files_by_id.get(&ext.file_id) else {
            return true;
        };
        if file_rec.state != crate::db::FileState::Clean {
            return true;
        }
        let path = file_abs_path(disk, file_rec);
        match fs::metadata(&path) {
            Ok(meta) => {
                if meta.len() != file_rec.size_bytes {
                    return true;
                }
                if file_rec.mtime_ns != 0 {
                    let live_mtime = meta
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map(|d| d.as_nanos() as i64)
                        .unwrap_or(0);
                    if live_mtime != file_rec.mtime_ns {
                        return true;
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return true,
            Err(_) => {}
        }
    }
    false
}

/// Where reconstructed files should be written during recovery.
#[derive(Debug, Clone)]
pub enum RecoveryDestination {
    /// Recover into an external directory outside the pool.
    ExternalDir {
        dest_dir: PathBuf,
        reconstruct_parity: bool,
    },
    /// Recover data files directly into the remaining healthy active disks of the pool
    /// (picking the disk with the most free headroom per file; skips `.poolpar` chunks).
    IntoPool,
}

/// Live progress snapshot emitted during [`recover_disk_with_progress`].
#[derive(Debug, Clone, Default)]
pub struct RecoverProgress {
    pub phase: String,
    pub chunks_done: usize,
    pub chunks_total: usize,
    pub bytes_done: u64,
    pub bytes_total: u64,
    pub files_restored: usize,
}

fn write_data_chunk_block_routed(
    default_root: &Path,
    file_roots: Option<&HashMap<i64, PathBuf>>,
    extents: &[ExtentRecord],
    files_by_id: &HashMap<i64, FileRecord>,
    block_index: u64,
    block_size: u64,
    block_data: &[u8],
    created_dirs: &mut HashSet<PathBuf>,
    last_open: &mut Option<(i64, File)>,
    cancel: Option<&AtomicBool>,
) -> Result<Vec<i64>> {
    let block_start = block_index * block_size;
    let block_end = block_start + block_size;
    let mut touched_files = Vec::new();

    for ext in extents {
        if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
            break;
        }
        let ext_start = ext.chunk_offset;
        let ext_end = ext.chunk_offset + ext.length_bytes;
        if ext_end <= block_start || ext_start >= block_end {
            continue;
        }
        let overlap_start = block_start.max(ext_start);
        let overlap_end = block_end.min(ext_end);
        let len = (overlap_end - overlap_start) as usize;

        let buf_offset = (overlap_start - block_start) as usize;
        let file_seek = ext.file_offset + (overlap_start - ext_start);

        let file_rec = files_by_id
            .get(&ext.file_id)
            .ok_or_else(|| NifsError::Disk(format!("missing file record {}", ext.file_id)))?;
        let root = file_roots
            .and_then(|m| m.get(&ext.file_id))
            .map(PathBuf::as_path)
            .unwrap_or(default_root);
        let path = root.join(&file_rec.rel_path);

        // Reuse the cached open file handle when consecutive blocks belong to the same large file
        let reuse = last_open.as_ref().map(|(id, _)| *id == ext.file_id).unwrap_or(false);
        if !reuse {
            *last_open = None;
            if let Some(parent) = path.parent() {
                if !created_dirs.contains(parent) {
                    fs::create_dir_all(parent)?;
                    created_dirs.insert(parent.to_path_buf());
                }
            }
            let f = OpenOptions::new()
                .create(true)
                .write(true)
                .read(true)
                .open(&path)?;
            *last_open = Some((ext.file_id, f));
        }

        if let Some((_, ref mut f)) = *last_open {
            f.seek(SeekFrom::Start(file_seek))?;
            f.write_all(&block_data[buf_offset..buf_offset + len])?;
        }
        touched_files.push(ext.file_id);
    }

    Ok(touched_files)
}

/// Reconstructs all files and `.poolpar` chunks belonging to `failed_disk_id` into `dest_dir`,
/// tolerating up to `P` simultaneous failed/offline disks per stripe.
pub fn recover_disk(
    db: &MetadataDb,
    failed_disk_id: i64,
    offline_disk_ids: &HashSet<i64>,
    dest_dir: &Path,
) -> Result<RecoveryReport> {
    recover_disk_with_progress(
        db,
        failed_disk_id,
        offline_disk_ids,
        RecoveryDestination::ExternalDir {
            dest_dir: dest_dir.to_path_buf(),
            reconstruct_parity: true,
        },
        None,
        |_| {},
    )
}

/// Like [`recover_disk`], supporting external-directory (data-only or full) or direct in-pool
/// recovery, cooperative cancellation via `cancel`, and live [`RecoverProgress`] callbacks.
pub fn recover_disk_with_progress<F>(
    db: &MetadataDb,
    failed_disk_id: i64,
    offline_disk_ids: &HashSet<i64>,
    destination: RecoveryDestination,
    cancel: Option<&AtomicBool>,
    mut on_progress: F,
) -> Result<RecoveryReport>
where
    F: FnMut(RecoverProgress),
{
    let mut report = RecoveryReport::default();

    let disks: HashMap<i64, DiskRecord> = db
        .list_disks()?
        .into_iter()
        .map(|d| (d.disk_id, d))
        .collect();

    let target_disk = disks
        .get(&failed_disk_id)
        .ok_or_else(|| NifsError::Disk(format!("unknown disk_id {failed_disk_id}")))?;

    let mut all_missing = offline_disk_ids.clone();
    all_missing.insert(failed_disk_id);
    for d in disks.values() {
        if d.state == DiskState::Offline || !d.mount_path.exists() {
            all_missing.insert(d.disk_id);
        }
    }

    let (default_data_root, external_dest_opt, reconstruct_parity, file_roots_opt) = match &destination {
        RecoveryDestination::ExternalDir {
            dest_dir,
            reconstruct_parity,
        } => {
            fs::create_dir_all(dest_dir)?;
            let data_root = if target_disk.data_root_rel.is_empty() {
                dest_dir.clone()
            } else {
                dest_dir.join(&target_disk.data_root_rel)
            };
            fs::create_dir_all(&data_root)?;
            (data_root, Some(dest_dir.clone()), *reconstruct_parity, None)
        }
        RecoveryDestination::IntoPool => {
            // Collect healthy remaining active disks and their estimated remaining headroom.
            let mut healthy: Vec<(DiskRecord, u64)> = Vec::new();
            for d in disks.values() {
                if d.state != DiskState::Active || all_missing.contains(&d.disk_id) {
                    continue;
                }
                let avail = if d.capacity_bytes > 0 {
                    let ceiling = ((d.capacity_bytes as f64) * (d.max_fill_pct / 100.0)) as u64;
                    let used = db.disk_allocated_bytes(d.disk_id).unwrap_or(0);
                    ceiling.saturating_sub(used)
                } else {
                    u64::MAX / 4
                };
                healthy.push((d.clone(), avail));
            }
            if healthy.is_empty() {
                return Err(NifsError::Recovery(
                    "no healthy active pool disks available to receive recovered files".into(),
                ));
            }

            // Pre-assign each file from the failed disk to the healthy disk with the most free headroom.
            let mut file_roots: HashMap<i64, PathBuf> = HashMap::new();
            let mut failed_files = db.list_files_for_disk(failed_disk_id)?;
            // Place larger files first for clean bin-packing across healthy disks
            failed_files.sort_by(|a, b| b.size_bytes.cmp(&a.size_bytes));
            for f in failed_files {
                let best_idx = healthy
                    .iter()
                    .enumerate()
                    .max_by_key(|(_, (_, avail))| *avail)
                    .map(|(idx, _)| idx)
                    .unwrap_or(0);
                let (ref d, ref mut avail) = healthy[best_idx];
                if d.capacity_bytes > 0 && *avail < f.size_bytes {
                    return Err(NifsError::Recovery(format!(
                        "insufficient free space across remaining pool disks to recover '{}' ({} bytes)",
                        f.rel_path, f.size_bytes
                    )));
                }
                *avail = avail.saturating_sub(f.size_bytes);
                let root = if d.data_root_rel.is_empty() {
                    d.mount_path.clone()
                } else {
                    d.mount_path.join(&d.data_root_rel)
                };
                fs::create_dir_all(&root)?;
                file_roots.insert(f.file_id, root);
            }
            let fallback = healthy[0].0.mount_path.clone();
            (fallback, None, false, Some(file_roots))
        }
    };

    let target_chunks: Vec<ChunkRecord> = db
        .list_chunks_for_disk(failed_disk_id)?
        .into_iter()
        .filter(|c| reconstruct_parity || c.kind == ChunkKind::Data)
        .collect();

    let stripes_by_id: HashMap<i64, StripeRecord> = db
        .list_stripes()?
        .into_iter()
        .map(|s| (s.stripe_id, s))
        .collect();

    // Pre-compute total bytes across all chunks to recover for accurate % and ETA.
    let chunks_total = target_chunks.len();
    let mut bytes_total = 0u64;
    for tc in &target_chunks {
        if let Some(s) = stripes_by_id.get(&tc.stripe_id) {
            if let Ok(chks) = db.list_chunks_for_stripe(s.stripe_id) {
                let max_u = chks
                    .iter()
                    .filter(|c| c.kind == ChunkKind::Data)
                    .map(|c| c.used_bytes)
                    .max()
                    .unwrap_or(0);
                let nb = if max_u == 0 {
                    0
                } else {
                    (max_u + s.block_size - 1) / s.block_size
                };
                bytes_total = bytes_total.saturating_add(nb * s.block_size);
            }
        }
    }

    let mut restored_files: HashSet<i64> = HashSet::new();
    let mut bytes_done = 0u64;

    for (chunk_idx, target_chunk) in target_chunks.iter().enumerate() {
        if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
            break;
        }
        on_progress(RecoverProgress {
            phase: format!("Reconstructing chunk {}/{}", chunk_idx + 1, chunks_total),
            chunks_done: chunk_idx,
            chunks_total,
            bytes_done,
            bytes_total,
            files_restored: restored_files.len(),
        });

        let stripe = stripes_by_id
            .get(&target_chunk.stripe_id)
            .ok_or_else(|| NifsError::Recovery(format!("missing stripe {}", target_chunk.stripe_id)))?;
        let chunks = db.list_chunks_for_stripe(stripe.stripe_id)?;
        let k = stripe.data_shards;
        let p = stripe.parity_shards;
        let block_size = stripe.block_size;

        let mut by_slot: HashMap<usize, ChunkRecord> = HashMap::new();
        let mut max_used = 0u64;
        let mut missing_slots = 0usize;

        for ch in chunks {
            if ch.kind == ChunkKind::Data {
                max_used = max_used.max(ch.used_bytes);
            }
            if all_missing.contains(&ch.disk_id) {
                missing_slots += 1;
            }
            by_slot.insert(ch.slot_index, ch);
        }

        if missing_slots > p {
            report.stripes_unrecoverable += 1;
            continue;
        }

        let rs = if p > 0 {
            Some(ReedSolomon::new(k, p).map_err(|e| NifsError::ReedSolomon(e.to_string()))?)
        } else {
            None
        };
        let num_blocks = if max_used == 0 {
            0
        } else {
            (max_used + block_size - 1) / block_size
        };

        // Preload extents + files for all data chunks in this stripe
        let mut chunk_extents: HashMap<i64, Vec<ExtentRecord>> = HashMap::new();
        let mut files_by_id: HashMap<i64, FileRecord> = HashMap::new();
        for ch in by_slot.values() {
            if ch.kind == ChunkKind::Data {
                let exts = db.list_extents_for_chunk(ch.chunk_id)?;
                for ext in &exts {
                    if !files_by_id.contains_key(&ext.file_id) {
                        if let Some(f) = db.get_file(ext.file_id)? {
                            files_by_id.insert(f.file_id, f);
                        }
                    }
                }
                chunk_extents.insert(ch.chunk_id, exts);
            }
        }

        let mut parity_out_file = if target_chunk.kind == ChunkKind::Parity {
            if let Some(ref dest_dir) = external_dest_opt {
                let rel = target_chunk
                    .parity_rel_path
                    .as_deref()
                    .ok_or_else(|| NifsError::Recovery("missing parity rel path".into()))?;
                let out_path = dest_dir.join(rel);
                if let Some(parent) = out_path.parent() {
                    fs::create_dir_all(parent)?;
                }
                Some(File::create(out_path)?)
            } else {
                None
            }
        } else {
            None
        };

        let zero_block = vec![0u8; block_size as usize];
        let mut created_dirs: HashSet<PathBuf> = HashSet::new();
        let mut last_open: Option<(i64, File)> = None;

        for block_idx in 0..num_blocks {
            if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
                break;
            }
            // Read all surviving data & parity disks in parallel via rayon!
            let shard_results: Result<Vec<Option<Vec<u8>>>> = (0..(k + p))
                .into_par_iter()
                .map(|slot| {
                    let Some(ch) = by_slot.get(&slot) else {
                        return Ok(Some(zero_block.clone()));
                    };
                    if all_missing.contains(&ch.disk_id) {
                        return Ok(None);
                    }
                    let disk = &disks[&ch.disk_id];
                    let buf = match ch.kind {
                        ChunkKind::Data => {
                            let exts = chunk_extents.get(&ch.chunk_id).map(Vec::as_slice).unwrap_or(&[]);
                            read_data_chunk_block(disk, exts, &files_by_id, block_idx, block_size)?
                        }
                        ChunkKind::Parity => {
                            let path = parity_abs_path(disk, ch)?;
                            read_parity_chunk_block(&path, block_idx, block_size)?
                        }
                    };
                    Ok(Some(buf))
                })
                .collect();
            let mut shards = shard_results?;

            let rs_ref = rs
                .as_ref()
                .ok_or_else(|| NifsError::Recovery("redundancy disabled (P=0)".into()))?;
            rs_ref
                .reconstruct(&mut shards)
                .map_err(|e| NifsError::ReedSolomon(e.to_string()))?;

            let recovered = shards[target_chunk.slot_index]
                .as_ref()
                .ok_or_else(|| NifsError::Recovery("reconstructed shard missing".into()))?;

            if let Some(expected) = db.get_block_hash(target_chunk.chunk_id, block_idx)? {
                let actual = *blake3::hash(recovered).as_bytes();
                if actual != expected {
                    return Err(NifsError::Recovery(format!(
                        "hash mismatch on recovered chunk {} block {}",
                        target_chunk.chunk_id, block_idx
                    )));
                }
            }

            match target_chunk.kind {
                ChunkKind::Data => {
                    let exts = chunk_extents
                        .get(&target_chunk.chunk_id)
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    let touched = write_data_chunk_block_routed(
                        &default_data_root,
                        file_roots_opt.as_ref(),
                        exts,
                        &files_by_id,
                        block_idx,
                        block_size,
                        recovered,
                        &mut created_dirs,
                        &mut last_open,
                        cancel,
                    )?;
                    for fid in touched {
                        restored_files.insert(fid);
                    }
                }
                ChunkKind::Parity => {
                    if let Some(ref mut f) = parity_out_file {
                        f.write_all(recovered)?;
                    }
                }
            }
            report.bytes_restored += block_size;
            bytes_done = bytes_done.saturating_add(block_size);

            if (block_idx + 1) % 4 == 0 || block_idx + 1 == num_blocks {
                on_progress(RecoverProgress {
                    phase: format!("Reconstructing chunk {}/{}", chunk_idx + 1, chunks_total),
                    chunks_done: chunk_idx,
                    chunks_total,
                    bytes_done,
                    bytes_total,
                    files_restored: restored_files.len(),
                });
            }
        }
        drop(last_open);

        if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
            break;
        }
        if let Some(f) = parity_out_file {
            f.sync_all()?;
            report.parity_chunks_restored += 1;
        }
        report.stripes_recovered += 1;
        on_progress(RecoverProgress {
            phase: format!("Reconstructing chunk {}/{}", chunk_idx + 1, chunks_total),
            chunks_done: chunk_idx + 1,
            chunks_total,
            bytes_done,
            bytes_total,
            files_restored: restored_files.len(),
        });
    }

    // Only truncate restored files whose on-disk length differs from original size (and skip if cancelled!)
    if !cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
        for fid in &restored_files {
            if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
                break;
            }
            if let Some(frec) = db.get_file(*fid)? {
                let root = file_roots_opt
                    .as_ref()
                    .and_then(|m| m.get(fid))
                    .map(PathBuf::as_path)
                    .unwrap_or(&default_data_root);
                let p = root.join(&frec.rel_path);
                if let Ok(meta) = fs::metadata(&p) {
                    if meta.len() != frec.size_bytes {
                        let f = OpenOptions::new().write(true).open(&p)?;
                        f.set_len(frec.size_bytes)?;
                    }
                }
            }
        }
    }
    report.files_restored = restored_files.len();

    Ok(report)
}

