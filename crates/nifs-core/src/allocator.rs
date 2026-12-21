use std::collections::{HashMap, HashSet};

use crate::config::{PoolConfig, PARITY_DIR_NAME};
use crate::db::{
    ChunkKind, ChunkRecord, DiskRecord, DiskState, FileRecord, FileState, MetadataDb, StripeState,
};
use crate::error::{Result, NifsError};

#[derive(Debug, Default, Clone)]
pub struct AllocationReport {
    pub files_allocated: usize,
    pub files_removed: usize,
    pub new_stripes_created: usize,
    pub new_data_chunks_created: usize,
    pub new_parity_chunks_created: usize,
    pub dirty_stripes: Vec<i64>,
}

/// Aligns `len` up to the nearest multiple of `block_size` (0 stays 0).
pub fn align_up(len: u64, block_size: u64) -> u64 {
    if len == 0 {
        return 0;
    }
    let rem = len % block_size;
    if rem == 0 {
        len
    } else {
        len + (block_size - rem)
    }
}

/// Returns the actual maximum data shards per stripe given the current number of active disks:
/// `min(K, active_disk_count - P)`.
///
/// For example, on a 4-disk pool with `K=16, P=1`, a stripe can only place `3` data chunks
/// across distinct disks (leaving 1 disk for parity), so real parity overhead is `1/4 = 25%`,
/// not `1/17 = 5.9%`.
pub fn effective_data_shards(
    data_shards: usize,
    parity_shards: usize,
    active_disk_count: usize,
) -> usize {
    if parity_shards == 0 {
        return data_shards;
    }
    if active_disk_count > parity_shards {
        data_shards.min(active_disk_count - parity_shards).max(1)
    } else {
        1
    }
}

/// Calculates the remaining unallocated parity reserve (in bytes) that must stay free on a disk
/// so that if the pool fills completely, this disk can still hold its proportional share of
/// `.poolpar` parity chunks.
///
/// Uses `effective_data_shards(K, P, active_disk_count)` so small pools (where `active_disks < K + P`)
/// reserve the true `P / (effective_k + P)` fraction instead of under-reserving.
///
/// Returns `0` when `parity_shards == 0` (parity disabled) or when the disk already holds at
/// least its target share in `existing_parity_bytes`.
pub fn disk_parity_reserve_bytes(
    capacity_bytes: u64,
    max_fill_pct: f64,
    data_shards: usize,
    parity_shards: usize,
    active_disk_count: usize,
    chunk_size: u64,
    existing_parity_bytes: u64,
) -> u64 {
    if parity_shards == 0 || data_shards == 0 || capacity_bytes == 0 {
        return 0;
    }
    let eff_k = effective_data_shards(data_shards, parity_shards, active_disk_count);
    let usable_ceiling = ((capacity_bytes as f64) * (max_fill_pct / 100.0)) as u64;
    let frac = (parity_shards as f64) / ((eff_k + parity_shards) as f64);
    let raw_target = ((usable_ceiling as f64) * frac).ceil() as u64;
    let target = if chunk_size > 0 && usable_ceiling >= chunk_size.saturating_mul(2) {
        align_up(raw_target.max(chunk_size), chunk_size).min(usable_ceiling)
    } else {
        raw_target.min(usable_ceiling)
    };
    target.saturating_sub(existing_parity_bytes)
}

/// Per-disk geometry & existing parity input for pool-aware parity reserve calculation.
#[derive(Debug, Clone, Copy)]
pub struct DiskReserveInput {
    pub disk_id: i64,
    pub total_bytes: u64,
    pub max_fill_pct: f64,
    pub existing_parity_bytes: u64,
    pub is_active: bool,
}

/// Computes the pool-aware remaining parity reserve (in bytes) for every disk in the pool.
///
/// Guarantees two invariants:
/// 1. Adding parity to a disk reduces that disk's own reserve 1-for-1.
/// 2. Excess parity already stored on *other* disks (e.g. if two disks currently hold 20%+ of
///    the pool's total parity) shrinks every other disk's reserve proportionally so the pool
///    NEVER reserves more total space than `P / (eff_K + P)` of total usable pool capacity.
pub fn compute_pool_parity_reserves(
    disks: &[DiskReserveInput],
    data_shards: usize,
    parity_shards: usize,
    chunk_size: u64,
) -> HashMap<i64, u64> {
    let mut out: HashMap<i64, u64> = disks.iter().map(|d| (d.disk_id, 0)).collect();
    let active_count = disks.iter().filter(|d| d.is_active).count();
    if parity_shards == 0 || data_shards == 0 || active_count == 0 {
        return out;
    }

    let mut pool_target: u128 = 0;
    let mut max_disk_usable: u128 = 0;
    let mut pool_existing: u128 = 0;
    let mut total_deficit: u128 = 0;
    let mut deficits: Vec<(i64, u64)> = Vec::with_capacity(active_count);

    for d in disks {
        if !d.is_active {
            continue;
        }
        let usable = ((d.total_bytes as f64) * (d.max_fill_pct / 100.0)) as u128;
        if usable > max_disk_usable {
            max_disk_usable = usable;
        }
        let nominal = disk_parity_reserve_bytes(
            d.total_bytes,
            d.max_fill_pct,
            data_shards,
            parity_shards,
            active_count,
            chunk_size,
            0,
        );
        let deficit = nominal.saturating_sub(d.existing_parity_bytes);
        pool_target += nominal as u128;
        pool_existing += d.existing_parity_bytes as u128;
        total_deficit += deficit as u128;
        deficits.push((d.disk_id, deficit));
    }

    // Mixed-size floor: a single large disk forces at least `P * max_disk_usable` of parity
    // even if the rest of the pool consists of smaller drives.
    let largest_disk_floor = (parity_shards as u128).saturating_mul(max_disk_usable);
    if largest_disk_floor > pool_target {
        pool_target = largest_disk_floor;
    }

    let pool_remaining = pool_target.saturating_sub(pool_existing);
    if pool_remaining == 0 || total_deficit == 0 {
        return out;
    }

    let scale = ((pool_remaining as f64) / (total_deficit as f64)).min(1.0);
    // Small filesystem-overhead cushion (~64 MiB per drive on multi-GiB chunks) so NTFS/ext4
    // metadata/cluster rounding never causes a full `.poolpar` chunk to barely miss fitting.
    let fs_cushion: u64 = if chunk_size >= 1024 * 1024 * 1024 {
        64 * 1024 * 1024
    } else {
        0
    };
    for (did, deficit) in deficits {
        if deficit == 0 {
            out.insert(did, 0);
            continue;
        }
        let raw = (deficit as f64) * scale;
        let aligned = if chunk_size > 0 {
            let chunks = (raw / (chunk_size as f64)).ceil() as u64;
            chunks.saturating_mul(chunk_size)
        } else {
            raw.ceil() as u64
        };
        let reserve = if aligned > 0 {
            aligned.saturating_add(fs_cushion)
        } else {
            0
        };
        out.insert(did, reserve);
    }
    out
}

/// Processes all NEW, MODIFIED, and DELETED files across the pool atomically inside a single
/// SQLite transaction (so a failed allocation rolls back cleanly and NEVER leaks duplicate chunks):
/// - Removes extents for DELETED and MODIFIED files (marking affected stripes DIRTY)
/// - Maps NEW and MODIFIED files into logical Data Chunks on their own disk using 4 KiB packing
///   (so tens of thousands of small files pack tightly inside 1 MiB hash/parity blocks!)
/// - Caps each stripe's data slots to `min(K, active_disks - P)` so there are ALWAYS at least
///   `P` distinct disks available to hold `.poolpar` parity chunks, even on small pools.
pub fn allocate_dirty_files(db: &MetadataDb, cfg: &PoolConfig) -> Result<AllocationReport> {
    allocate_dirty_files_with_progress(db, cfg, |_, _| {})
}

/// Precomputed in-place block-diff plan for a `MODIFIED` file whose existing extents can be kept
/// in place (avoiding chunk fragmentation and full-file parity recomputation when only a few
/// blocks changed, such as `mkvpropedit` metadata/artwork attachment updates).
struct InPlaceDiffPlan {
    dirty_ranges: Vec<(i64, u64, u64)>,
    shrink_updates: Vec<(i64, u64)>,
    shrink_deletes: Vec<i64>,
    tail_append: Option<(u64, u64)>,
}

fn coalesce_block_ranges(stripe_id: i64, mut blocks: Vec<u64>, out: &mut Vec<(i64, u64, u64)>) {
    if blocks.is_empty() {
        return;
    }
    blocks.sort_unstable();
    blocks.dedup();
    let mut start = blocks[0];
    let mut prev = blocks[0];
    for &b in &blocks[1..] {
        if b == prev + 1 {
            prev = b;
        } else {
            out.push((stripe_id, start, prev + 1));
            start = b;
            prev = b;
        }
    }
    out.push((stripe_id, start, prev + 1));
}

/// Runs a read-only BLAKE3 block-diff pass over `MODIFIED` files **outside** any SQLite write
/// transaction so multi-GiB file reads never hold the DB lock.
///
/// For any modified file >= 4 blocks that already has contiguous extents from offset 0:
/// - Compares every full interior 1 MiB block against stored `block_hashes` using BLAKE3.
/// - Marks ONLY changed blocks (plus up to 2 partial boundary blocks per extent) as dirty.
/// - If the file grew (e.g. `mkvpropedit --add-attachment` appending poster/NFO artwork),
///   keeps the entire existing body in place and queues ONLY the tiny appended tail as a new extent.
fn precompute_inplace_modified_diffs(
    db: &MetadataDb,
    cfg: &PoolConfig,
) -> Result<HashMap<i64, InPlaceDiffPlan>> {
    use std::io::{Read, Seek, SeekFrom};

    let modified = db.list_files_by_states(&[FileState::Modified])?;
    if modified.is_empty() {
        return Ok(HashMap::new());
    }

    let bs = cfg.block_size.max(1);
    let disks: HashMap<i64, DiskRecord> = db
        .list_disks()?
        .into_iter()
        .map(|d| (d.disk_id, d))
        .collect();
    let mut chunk_hash_cache: HashMap<i64, HashMap<u64, [u8; 32]>> = HashMap::new();
    let mut buf = vec![0u8; bs as usize];
    let mut plans = HashMap::new();

    for f in modified {
        if f.size_bytes == 0 {
            continue;
        }
        let Some(disk) = disks.get(&f.disk_id) else {
            continue;
        };
        let extents = db.list_extents_with_stripe_for_file(f.file_id)?;
        if extents.is_empty() {
            continue;
        }
        // Verify extents are contiguous from offset 0 and total at least 4 blocks
        let mut old_total_len = 0u64;
        let mut contiguous = true;
        for (ext, _) in &extents {
            if ext.file_offset != old_total_len {
                contiguous = false;
                break;
            }
            old_total_len = old_total_len.saturating_add(ext.length_bytes);
        }
        if !contiguous || old_total_len < 4 * bs {
            continue;
        }

        let abs_path = if disk.data_root_rel.is_empty() {
            disk.mount_path.join(&f.rel_path)
        } else {
            disk.mount_path.join(&disk.data_root_rel).join(&f.rel_path)
        };
        let Ok(mut file) = std::fs::File::open(&abs_path) else {
            continue;
        };

        let mut dirty_ranges = Vec::new();
        let mut shrink_updates = Vec::new();
        let mut shrink_deletes = Vec::new();
        let mut read_ok = true;

        for (ext, stripe_id) in &extents {
            if ext.file_offset >= f.size_bytes {
                let s = ext.chunk_offset / bs;
                let e = (ext.chunk_offset.saturating_add(ext.length_bytes)).div_ceil(bs);
                dirty_ranges.push((*stripe_id, s, e));
                shrink_deletes.push(ext.extent_id);
                continue;
            }

            let kept_len = ext.length_bytes.min(f.size_bytes - ext.file_offset);
            let mut dirty_blocks = Vec::new();
            if kept_len < ext.length_bytes {
                let ts = (ext.chunk_offset.saturating_add(kept_len)) / bs;
                let te = (ext.chunk_offset.saturating_add(ext.length_bytes)).div_ceil(bs);
                for b in ts..te {
                    dirty_blocks.push(b);
                }
                shrink_updates.push((ext.extent_id, kept_len));
            }

            let b_start = ext.chunk_offset / bs;
            let b_end = (ext.chunk_offset.saturating_add(kept_len)).div_ceil(bs);
            if !chunk_hash_cache.contains_key(&ext.chunk_id) {
                let h = db.list_block_hashes_for_chunk(ext.chunk_id)?;
                chunk_hash_cache.insert(ext.chunk_id, h);
            }
            let stored = &chunk_hash_cache[&ext.chunk_id];

            if stored.is_empty() {
                // No stored block hashes (e.g. compact DB restore) — safely mark full extent dirty
                dirty_ranges.push((*stripe_id, b_start, b_end));
                continue;
            }

            for b in b_start..b_end {
                let blk_chunk_start = b * bs;
                let blk_chunk_end = blk_chunk_start + bs;
                let is_full_interior = blk_chunk_start >= ext.chunk_offset
                    && blk_chunk_end <= ext.chunk_offset.saturating_add(kept_len);
                if !is_full_interior {
                    // Partial boundary block (may share a 1 MiB block with an adjacent 4 KiB-packed file)
                    dirty_blocks.push(b);
                    continue;
                }
                let seek_off = ext.file_offset + (blk_chunk_start - ext.chunk_offset);
                if file.seek(SeekFrom::Start(seek_off)).is_err()
                    || file.read_exact(&mut buf).is_err()
                {
                    read_ok = false;
                    break;
                }
                let actual = *blake3::hash(&buf).as_bytes();
                if stored.get(&b) != Some(&actual) {
                    dirty_blocks.push(b);
                }
            }
            if !read_ok {
                break;
            }
            coalesce_block_ranges(*stripe_id, dirty_blocks, &mut dirty_ranges);
        }

        if !read_ok {
            continue;
        }

        let tail_append = if f.size_bytes > old_total_len {
            Some((old_total_len, f.size_bytes - old_total_len))
        } else {
            None
        };

        plans.insert(
            f.file_id,
            InPlaceDiffPlan {
                dirty_ranges,
                shrink_updates,
                shrink_deletes,
                tail_append,
            },
        );
    }

    Ok(plans)
}

/// Like [`allocate_dirty_files`], emitting `(files_done, files_total)` progress updates so the
/// UI can display a live progress bar during large initial allocations.
pub fn allocate_dirty_files_with_progress<F>(
    db: &MetadataDb,
    cfg: &PoolConfig,
    mut on_progress: F,
) -> Result<AllocationReport>
where
    F: FnMut(usize, usize),
{
    let inplace_plans = precompute_inplace_modified_diffs(db, cfg)?;
    db.conn().execute_batch("BEGIN IMMEDIATE")?;
    match allocate_dirty_files_inner(db, cfg, inplace_plans, &mut on_progress) {
        Ok(rep) => {
            db.conn().execute_batch("COMMIT")?;
            Ok(rep)
        }
        Err(e) => {
            let _ = db.conn().execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

fn allocate_dirty_files_inner<F>(
    db: &MetadataDb,
    cfg: &PoolConfig,
    mut inplace_plans: HashMap<i64, InPlaceDiffPlan>,
    on_progress: &mut F,
) -> Result<AllocationReport>
where
    F: FnMut(usize, usize),
{
    let mut report = AllocationReport::default();
    let mut dirty_set: HashSet<i64> = HashSet::new();
    // Pack small files at 4 KiB boundaries inside chunks (while keeping 1 MiB BLAKE3/RS blocks)
    // so 70k small files don't bloat logical chunk size by 256x!
    let pack_align = cfg.block_size.min(4096);

    let disks = db.list_disks()?;
    let active_disks: Vec<DiskRecord> = disks
        .iter()
        .filter(|d| d.state == DiskState::Active)
        .cloned()
        .collect();
    let active_disk_ids: HashSet<i64> = disks
        .iter()
        .filter(|d| d.state != DiskState::Offline && d.state != DiskState::Retired)
        .map(|d| d.disk_id)
        .collect();

    // 1. Handle DELETED and MODIFIED files first (indexed query — never scans millions of CLEAN files!)
    let del_and_mod = db.list_files_by_states(&[FileState::Deleted, FileState::Modified])?;
    let bs = cfg.block_size.max(1);
    let mut handled_inplace: HashSet<i64> = HashSet::new();
    let mut tail_appends: Vec<(FileRecord, u64, u64)> = Vec::new();
    for f in del_and_mod {
        match f.state {
            FileState::Deleted => {
                let affected = db.delete_extents_for_file_with_ranges(f.file_id)?;
                for (sid, chunk_off, len) in affected {
                    let start_blk = chunk_off / bs;
                    let end_blk = (chunk_off.saturating_add(len)).div_ceil(bs);
                    db.mark_stripe_range_dirty(sid, start_blk, end_blk)?;
                    dirty_set.insert(sid);
                }
                db.delete_file_record(f.file_id)?;
                report.files_removed += 1;
            }
            FileState::Modified => {
                if let Some(plan) = inplace_plans.remove(&f.file_id) {
                    for ext_id in &plan.shrink_deletes {
                        db.delete_extent_by_id(*ext_id)?;
                    }
                    for (ext_id, new_len) in &plan.shrink_updates {
                        db.update_extent_length(*ext_id, *new_len)?;
                    }
                    for (sid, s, e) in &plan.dirty_ranges {
                        db.mark_stripe_range_dirty(*sid, *s, *e)?;
                        dirty_set.insert(*sid);
                    }
                    handled_inplace.insert(f.file_id);
                    if let Some((tail_off, tail_len)) = plan.tail_append {
                        if active_disk_ids.contains(&f.disk_id) {
                            tail_appends.push((f, tail_off, tail_len));
                        }
                    } else if !plan.dirty_ranges.is_empty()
                        || !plan.shrink_deletes.is_empty()
                        || !plan.shrink_updates.is_empty()
                    {
                        // Mark NEW (with existing extents) so interrupted syncs skip re-hashing
                        // and sync_single_stripe marks it CLEAN once its dirty stripe finishes.
                        db.set_file_state(f.file_id, FileState::New)?;
                    } else {
                        // Zero bytes changed (e.g. mtime-only touch): immediately CLEAN!
                        db.set_file_state(f.file_id, FileState::Clean)?;
                    }
                } else {
                    let affected = db.delete_extents_for_file_with_ranges(f.file_id)?;
                    for (sid, chunk_off, len) in affected {
                        let start_blk = chunk_off / bs;
                        let end_blk = (chunk_off.saturating_add(len)).div_ceil(bs);
                        db.mark_stripe_range_dirty(sid, start_blk, end_blk)?;
                        dirty_set.insert(sid);
                    }
                }
            }
            _ => {}
        }
    }

    // 1b. Self-heal & reclaim: prune any DATA chunks with zero file extents and any empty
    //     ghost stripes (including their orphaned .poolpar files on disk) left by deletions
    //     or interrupted pre-fix syncs.
    let (_pruned_stripes, orphan_parities) = db.prune_empty_chunks_and_stripes()?;
    if !orphan_parities.is_empty() {
        let disks_by_id: HashMap<i64, &DiskRecord> =
            disks.iter().map(|d| (d.disk_id, d)).collect();
        for (did, rel) in orphan_parities {
            if let Some(d) = disks_by_id.get(&did) {
                let _ = std::fs::remove_file(d.mount_path.join(rel));
            }
        }
    }

    // Load ONLY MODIFIED files (not handled in-place) and NEW files that do NOT yet have extents.
    // Combine with any in-place tail appends into unified `(file, start_offset, bytes_to_alloc)` tasks.
    let mut alloc_tasks: Vec<(FileRecord, u64, u64)> = tail_appends;
    for f in db.list_unallocated_new_and_modified_files()? {
        if active_disk_ids.contains(&f.disk_id) && !handled_inplace.contains(&f.file_id) {
            let sz = f.size_bytes;
            alloc_tasks.push((f, 0, sz));
        }
    }
    let total_pending = alloc_tasks.len();
    on_progress(0, total_pending);

    // 2. Track per-disk total projected bytes (existing chunks + pending unallocated bytes)
    //    BEFORE allocating stripes, so a disk that is about to fill up (e.g., a small 8 GB drive)
    //    is NEVER counted on to hold parity for other drives' stripes!
    let mut disk_used: HashMap<i64, u64> = HashMap::new();
    for d in &disks {
        disk_used.insert(d.disk_id, db.disk_allocated_bytes(d.disk_id)?);
    }
    for (f, _, bytes_to_alloc) in &alloc_tasks {
        let e = disk_used.entry(f.disk_id).or_insert(0);
        *e = e.saturating_add(align_up(*bytes_to_alloc, pack_align));
    }

    // 3. Allocate extents for unallocated NEW/MODIFIED files and in-place tail appends
    for (idx, (f, start_offset, bytes_to_alloc)) in alloc_tasks.into_iter().enumerate() {
        if bytes_to_alloc == 0 {
            // Zero-byte files need no parity extents
            db.set_file_state(f.file_id, FileState::Clean)?;
            report.files_allocated += 1;
            if (idx + 1) % 500 == 0 || idx + 1 == total_pending {
                on_progress(idx + 1, total_pending);
            }
            continue;
        }

        let mut file_offset = start_offset;
        let mut remaining = bytes_to_alloc;

        while remaining > 0 {
            let (chunk, offset_in_chunk, avail) = find_or_create_data_chunk(
                db,
                cfg,
                pack_align,
                f.disk_id,
                remaining,
                &active_disks,
                &mut disk_used,
                &mut report,
            )?;

            let take = remaining.min(avail);
            let aligned_take = align_up(take, pack_align).min(avail);

            db.insert_extent(f.file_id, file_offset, chunk.chunk_id, offset_in_chunk, take)?;
            let new_used = offset_in_chunk + aligned_take;
            db.update_chunk_used_bytes(chunk.chunk_id, new_used)?;

            let start_blk = offset_in_chunk / bs;
            let end_blk = (offset_in_chunk.saturating_add(aligned_take)).div_ceil(bs);
            db.mark_stripe_range_dirty(chunk.stripe_id, start_blk, end_blk)?;
            dirty_set.insert(chunk.stripe_id);

            file_offset += take;
            remaining -= take;
        }

        if start_offset > 0 {
            // Tail append complete: mark NEW so interrupted syncs skip re-diffing this file
            db.set_file_state(f.file_id, FileState::New)?;
        }

        report.files_allocated += 1;
        if (idx + 1) % 500 == 0 || idx + 1 == total_pending {
            on_progress(idx + 1, total_pending);
        }
    }

    // 3b. Coalesce any under-filled DIRTY stripes (with no computed parity yet) into full-width
    //     stripes so we never waste parity on fragmented narrow stripes.
    coalesce_dirty_stripes(db, cfg, active_disks.len(), &mut dirty_set)?;

    // 4. Ensure every stripe has `cfg.parity_shards` parity chunks allocated on distinct disks
    ensure_all_stripes_have_parity(db, cfg, &active_disks, &mut disk_used, &mut dirty_set, &mut report)?;

    let mut dirty_stripes: Vec<i64> = dirty_set.into_iter().collect();
    dirty_stripes.sort_unstable();
    report.dirty_stripes = dirty_stripes;
    Ok(report)
}

/// Changes global pool parity redundancy (`new_p >= 0`; `0` disables parity completely):
/// - Increasing `P` allocates new `.poolpar` slots on distinct disks without invalidating existing parity.
/// - Decreasing `P` (including down to `P=0`) removes excess `.poolpar` files and reclaims disk space
///   immediately with ZERO parity recalculation.
pub fn set_pool_parity(
    db: &MetadataDb,
    cfg: &mut PoolConfig,
    new_p: usize,
) -> Result<AllocationReport> {
    if new_p == cfg.parity_shards {
        return Ok(AllocationReport::default());
    }

    let old_p = cfg.parity_shards;
    cfg.parity_shards = new_p;
    cfg.validate()?;
    db.save_config(cfg)?;

    let mut report = AllocationReport::default();
    let mut dirty_set = HashSet::new();
    let disks = db.list_disks()?;
    let disks_by_id: HashMap<i64, DiskRecord> =
        disks.iter().map(|d| (d.disk_id, d.clone())).collect();
    let active_disks: Vec<DiskRecord> = disks
        .iter()
        .filter(|d| d.state == DiskState::Active)
        .cloned()
        .collect();
    let mut disk_used: HashMap<i64, u64> = HashMap::new();
    for d in &disks {
        disk_used.insert(d.disk_id, db.disk_allocated_bytes(d.disk_id)?);
    }

    if new_p > old_p {
        for stripe in db.list_stripes()? {
            if stripe.parity_shards < new_p {
                db.update_stripe_parity_shards(stripe.stripe_id, new_p)?;
                dirty_set.insert(stripe.stripe_id);
            }
        }
        ensure_all_stripes_have_parity(
            db,
            cfg,
            &active_disks,
            &mut disk_used,
            &mut dirty_set,
            &mut report,
        )?;
    } else {
        // Shrinking P (e.g. P=2 -> P=1): drop excess parity slots >= K + new_p and delete their .poolpar files.
        // Remaining lower parity shards (p1..p_new) remain 100% valid — zero recalculation needed!
        for stripe in db.list_stripes()? {
            if stripe.parity_shards <= new_p {
                continue;
            }
            let max_slot = stripe.data_shards + new_p;
            for ch in db.list_chunks_for_stripe(stripe.stripe_id)? {
                if ch.kind == ChunkKind::Parity && ch.slot_index >= max_slot {
                    if let (Some(disk), Some(rel)) =
                        (disks_by_id.get(&ch.disk_id), ch.parity_rel_path.as_deref())
                    {
                        let p = disk.mount_path.join(rel);
                        let _ = std::fs::remove_file(p);
                    }
                    db.conn().execute(
                        "DELETE FROM chunks WHERE chunk_id = ?1",
                        rusqlite::params![ch.chunk_id],
                    )?;
                }
            }
            // Update parity_shards count while preserving CLEAN state (no recalc needed!)
            db.conn().execute(
                "UPDATE stripes SET parity_shards = ?1 WHERE stripe_id = ?2",
                rusqlite::params![new_p as i64, stripe.stripe_id],
            )?;
        }
    }

    let mut dirty_stripes: Vec<i64> = dirty_set.into_iter().collect();
    dirty_stripes.sort_unstable();
    report.dirty_stripes = dirty_stripes;
    Ok(report)
}

/// Finds an existing Data Chunk on `disk_id` with enough free space (preferring not to split
/// files that fit within a single `chunk_size`), or attaches a new Data Chunk on `disk_id`
/// to an existing open stripe (that does NOT already contain `disk_id` AND still leaves at
/// least `P` eligible active disks for parity!), or creates a new stripe.
fn find_or_create_data_chunk(
    db: &MetadataDb,
    cfg: &PoolConfig,
    pack_align: u64,
    disk_id: i64,
    remaining_bytes: u64,
    active_disks: &[DiskRecord],
    disk_used: &mut HashMap<i64, u64>,
    report: &mut AllocationReport,
) -> Result<(ChunkRecord, u64, u64)> {
    // Only allow splitting across chunks if the file itself is larger than a single chunk.
    let min_needed = if remaining_bytes <= cfg.chunk_size {
        align_up(remaining_bytes, pack_align)
    } else {
        pack_align
    };

    // 1. Reuse an existing data chunk on this disk that fits `min_needed`
    let disk_chunks = db.list_chunks_for_disk(disk_id)?;
    for ch in disk_chunks {
        if ch.kind == ChunkKind::Data && ch.used_bytes + min_needed <= cfg.chunk_size {
            let used = ch.used_bytes;
            let avail = cfg.chunk_size - used;
            return Ok((ch, used, avail));
        }
    }

    // Effective max data slots per stripe given current active disk count:
    // ALWAYS leave at least `cfg.parity_shards` distinct disks outside the stripe for `.poolpar`!
    let max_data_slots_for_pool = active_disks.len().saturating_sub(cfg.parity_shards);

    // 2. Attach a new Data Chunk to an existing stripe with an open data slot (< effective_k)
    //    that does NOT already have any chunk on `disk_id` and still leaves room for parity.
    //    Prefer already-DIRTY/SYNCING open stripes first (so a batch of writes piles into the
    //    same stripe instead of dirtying multiple clean stripes), and among equal states prefer
    //    the narrowest/smallest stripe (fewest existing data bytes, then fewest data chunks)
    //    to minimize parity recomputation work.
    let mut best_open: Option<(bool, u64, usize, i64, usize)> = None;
    for stripe in db.list_stripes()? {
        let chunks = db.list_chunks_for_stripe(stripe.stripe_id)?;
        let disk_already_in_stripe = chunks.iter().any(|c| c.disk_id == disk_id);
        if disk_already_in_stripe {
            continue;
        }
        let effective_k = stripe.data_shards.min(max_data_slots_for_pool);
        let used_data_slots: HashSet<usize> = chunks
            .iter()
            .filter(|c| c.kind == ChunkKind::Data)
            .map(|c| c.slot_index)
            .collect();
        if used_data_slots.len() >= effective_k {
            continue;
        }
        // Check that adding `disk_id` still leaves enough disks with physical free headroom for
        // any missing parity slots. Uses physical capacity (minus a 64 MiB FS cushion) rather than
        // `max_fill_pct` so arrays migrating drives already near 92% still pack full K-wide stripes!
        let existing_parity_count = chunks.iter().filter(|c| c.kind == ChunkKind::Parity).count();
        let missing_parity = stripe.parity_shards.saturating_sub(existing_parity_count);
        if missing_parity > 0 {
            let fs_cushion: u64 = if cfg.chunk_size >= 1024 * 1024 * 1024 {
                64 * 1024 * 1024
            } else {
                0
            };
            let mut used_if_added: HashSet<i64> = chunks.iter().map(|c| c.disk_id).collect();
            used_if_added.insert(disk_id);
            let eligible_for_parity = active_disks
                .iter()
                .filter(|d| !used_if_added.contains(&d.disk_id))
                .filter(|d| {
                    if d.capacity_bytes == 0 {
                        true
                    } else {
                        let u = *disk_used.get(&d.disk_id).unwrap_or(&0);
                        u.saturating_add(cfg.chunk_size).saturating_add(fs_cushion) <= d.capacity_bytes
                    }
                })
                .count();
            if eligible_for_parity < missing_parity {
                continue;
            }
        }

        if let Some(slot) = (0..effective_k).find(|s| !used_data_slots.contains(s)) {
            let is_clean = stripe.state == StripeState::Clean;
            let existing_data_bytes: u64 = chunks
                .iter()
                .filter(|c| c.kind == ChunkKind::Data)
                .map(|c| c.used_bytes)
                .sum();
            // Among already-DIRTY stripes, pack into the earliest dirty stripe first (filling it
            // to K before touching another). Among CLEAN stripes, prefer the narrowest/smallest
            // stripe (fewest existing data bytes) so we don't dirty a huge full clean stripe.
            let tie_bytes = if is_clean { existing_data_bytes } else { 0 };
            let tie_slots = if is_clean { used_data_slots.len() } else { 0 };
            let candidate = (is_clean, tie_bytes, tie_slots, stripe.stripe_id, slot);
            if best_open.map_or(true, |cur| candidate < cur) {
                best_open = Some(candidate);
            }
        }
    }

    if let Some((_, _, _, stripe_id, slot)) = best_open {
        let ch = db.insert_chunk(stripe_id, slot, ChunkKind::Data, disk_id, None)?;
        report.new_data_chunks_created += 1;
        return Ok((ch, 0, cfg.chunk_size));
    }

    // 3. Create a brand-new stripe and place this disk in slot 0
    let min_disks = 1 + cfg.parity_shards;
    if active_disks.len() < min_disks {
        return Err(NifsError::Allocation(format!(
            "need at least {min_disks} active disks (1 data + {} parity), found {}",
            cfg.parity_shards,
            active_disks.len()
        )));
    }
    let stripe = db.create_stripe(cfg.data_shards, cfg.parity_shards, cfg.chunk_size, cfg.block_size)?;
    report.new_stripes_created += 1;

    let ch = db.insert_chunk(stripe.stripe_id, 0, ChunkKind::Data, disk_id, None)?;
    report.new_data_chunks_created += 1;
    Ok((ch, 0, cfg.chunk_size))
}

/// Optimally packs all data chunks belonging to un-synced DIRTY stripes (with no written parity
/// yet) using the Most-Remaining-Chunks-First (McNaughton / LPT) algorithm.
///
/// This achieves the mathematical minimum stripe count `max(max_chunks_on_any_disk, ceil(total_chunks / K))`,
/// preventing the naive disk-by-disk allocation order from packing the first K disks into stripes
/// 1..N and stranding disks K+1..M in a second wave of half-empty stripes!
fn coalesce_dirty_stripes(
    db: &MetadataDb,
    cfg: &PoolConfig,
    active_disk_count: usize,
    dirty_set: &mut HashSet<i64>,
) -> Result<()> {
    let max_data_slots = cfg
        .data_shards
        .min(active_disk_count.saturating_sub(cfg.parity_shards));
    if max_data_slots < 2 {
        return Ok(());
    }

    // Gather all DIRTY stripes that have NO written parity chunks yet
    let mut dirty_stripe_ids: Vec<i64> = Vec::new();
    let mut chunks_by_disk: HashMap<i64, Vec<i64>> = HashMap::new();
    let mut total_chunks = 0usize;

    for s in db.list_stripes()? {
        if s.state != StripeState::Dirty {
            continue;
        }
        let chunks = db.list_chunks_for_stripe(s.stripe_id)?;
        let has_written_parity = chunks
            .iter()
            .any(|c| c.kind == ChunkKind::Parity && c.used_bytes > 0);
        if has_written_parity {
            continue;
        }
        let mut any_data = false;
        for ch in chunks {
            if ch.kind == ChunkKind::Data {
                chunks_by_disk.entry(ch.disk_id).or_default().push(ch.chunk_id);
                total_chunks += 1;
                any_data = true;
            }
        }
        if any_data {
            dirty_stripe_ids.push(s.stripe_id);
        }
    }

    if dirty_stripe_ids.len() < 2 || total_chunks == 0 {
        return Ok(());
    }

    let max_on_single_disk = chunks_by_disk.values().map(Vec::len).max().unwrap_or(0);
    let optimal_stripes = max_on_single_disk.max((total_chunks + max_data_slots - 1) / max_data_slots);
    if dirty_stripe_ids.len() <= optimal_stripes {
        return Ok(());
    }

    // Build optimal stripe assignments: each stripe takes 1 chunk from each of the up-to-K disks
    // with the MOST remaining unplaced chunks (guarantees exact `optimal_stripes`!).
    let mut disk_queues: Vec<(i64, Vec<i64>)> = chunks_by_disk.into_iter().collect();
    let mut assignments: Vec<Vec<i64>> = Vec::with_capacity(optimal_stripes);

    loop {
        // Sort descending by remaining chunk count (tie-break by disk_id for determinism)
        disk_queues.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then_with(|| a.0.cmp(&b.0)));
        disk_queues.retain(|(_, q)| !q.is_empty());
        if disk_queues.is_empty() {
            break;
        }
        let take = disk_queues.len().min(max_data_slots);
        let mut stripe_chunks = Vec::with_capacity(take);
        for (_, q) in disk_queues.iter_mut().take(take) {
            if let Some(cid) = q.pop() {
                stripe_chunks.push(cid);
            }
        }
        assignments.push(stripe_chunks);
    }

    // Delete any un-computed parity chunks from these dirty stripes before reassigning slots
    // (avoiding UNIQUE(stripe_id, slot_index) / UNIQUE(stripe_id, disk_id) collisions)
    for &sid in &dirty_stripe_ids {
        db.conn().execute(
            "DELETE FROM chunks WHERE stripe_id = ?1 AND kind = 'PARITY'",
            rusqlite::params![sid],
        )?;
    }

    // Temporarily move data chunks to negative slot_index to avoid UNIQUE(stripe_id, slot_index)
    // and UNIQUE(stripe_id, disk_id) conflicts during permutation, then assign cleanly.
    // Easiest & cleanest: create `assignments.len()` fresh stripes, move the data chunks into them,
    // and delete the old empty dirty stripes!
    for stripe_chunks in assignments {
        let new_stripe = db.create_stripe(
            cfg.data_shards,
            cfg.parity_shards,
            cfg.chunk_size,
            cfg.block_size,
        )?;
        for (slot, cid) in stripe_chunks.into_iter().enumerate() {
            db.conn().execute(
                "UPDATE chunks SET stripe_id = ?1, slot_index = ?2 WHERE chunk_id = ?3",
                rusqlite::params![new_stripe.stripe_id, slot as i64, cid],
            )?;
        }
        dirty_set.insert(new_stripe.stripe_id);
    }

    for sid in dirty_stripe_ids {
        db.conn().execute(
            "DELETE FROM stripes WHERE stripe_id = ?1",
            rusqlite::params![sid],
        )?;
        dirty_set.remove(&sid);
    }

    Ok(())
}

fn ensure_all_stripes_have_parity(
    db: &MetadataDb,
    cfg: &PoolConfig,
    active_disks: &[DiskRecord],
    disk_used: &mut HashMap<i64, u64>,
    dirty_set: &mut HashSet<i64>,
    report: &mut AllocationReport,
) -> Result<()> {
    // Re-assign un-computed PARITY slots (used_bytes == 0, no .poolpar file on disk yet)
    // on DIRTY stripes so proportional parity distribution spreads all remaining un-synced
    // stripes evenly across all disks instead of sticking to an older pre-allocation!
    let disks_by_id: HashMap<i64, &DiskRecord> =
        active_disks.iter().map(|d| (d.disk_id, d)).collect();
    for stripe in db.list_stripes()? {
        if stripe.state != StripeState::Dirty {
            continue;
        }
        for ch in db.list_chunks_for_stripe(stripe.stripe_id)? {
            if ch.kind == ChunkKind::Parity && ch.used_bytes == 0 {
                let exists_on_disk = ch
                    .parity_rel_path
                    .as_deref()
                    .and_then(|rel| disks_by_id.get(&ch.disk_id).map(|d| d.mount_path.join(rel).exists()))
                    .unwrap_or(false);
                if !exists_on_disk {
                    db.conn().execute(
                        "DELETE FROM chunks WHERE chunk_id = ?1",
                        rusqlite::params![ch.chunk_id],
                    )?;
                }
            }
        }
    }

    // Track per-disk existing parity bytes so new parity chunks are distributed proportionally
    // across all active disks (lowest existing_parity / nominal_target_parity first), matching
    // each disk's proportional parity reserve!
    let mut disk_parity_used: HashMap<i64, u64> = HashMap::new();
    for d in active_disks {
        let p_bytes: u64 = db
            .list_chunks_for_disk(d.disk_id)?
            .into_iter()
            .filter(|c| c.kind == ChunkKind::Parity)
            .map(|c| c.used_bytes.max(cfg.chunk_size))
            .sum();
        disk_parity_used.insert(d.disk_id, p_bytes);
    }

    let mut queue: std::collections::VecDeque<crate::db::StripeRecord> =
        db.list_stripes()?.into_iter().collect();

    while let Some(stripe) = queue.pop_front() {
        let mut chunks = db.list_chunks_for_stripe(stripe.stripe_id)?;
        let data_count = chunks.iter().filter(|c| c.kind == ChunkKind::Data).count();
        if data_count == 0 {
            // Prune any empty 0-data-chunk stripe so it never sits DIRTY with 0 parity chunks!
            let _ = db.conn().execute(
                "DELETE FROM chunks WHERE stripe_id = ?1",
                rusqlite::params![stripe.stripe_id],
            );
            let _ = db.conn().execute(
                "DELETE FROM stripes WHERE stripe_id = ?1",
                rusqlite::params![stripe.stripe_id],
            );
            dirty_set.remove(&stripe.stripe_id);
            continue;
        }

        let mut used_disks: HashSet<i64> = chunks.iter().map(|c| c.disk_id).collect();
        let existing_parity_slots: HashSet<usize> = chunks
            .iter()
            .filter(|c| c.kind == ChunkKind::Parity)
            .map(|c| c.slot_index)
            .collect();

        for p_idx in 0..stripe.parity_shards {
            let slot_index = stripe.data_shards + p_idx;
            if existing_parity_slots.contains(&slot_index) {
                continue;
            }

            // Two-tier parity placement:
            //   Tier 1: prefer disks under `max_fill_pct` (92%) by lowest proportional parity ratio.
            //   Tier 2: if all outside disks are above `max_fill_pct`, fall back to any outside disk
            //           with real physical free space (`chunk_size + fs_cushion <= capacity_bytes`)
            //           BEFORE ever peeling a stripe! This prevents a peel cascade on arrays where
            //           existing disks are already 90–95% full.
            let target_disk_id = loop {
                if let Some(d) = pick_parity_disk_two_tier(
                    active_disks,
                    &used_disks,
                    disk_used,
                    &disk_parity_used,
                    cfg,
                ) {
                    break d.disk_id;
                }
                let data_chunks: Vec<ChunkRecord> = chunks
                    .iter()
                    .filter(|c| c.kind == ChunkKind::Data)
                    .cloned()
                    .collect();
                if data_chunks.len() < 2 {
                    return Err(NifsError::Allocation(format!(
                        "no eligible active disk available for parity p{} of stripe {} (checked {} active disks)",
                        p_idx + 1,
                        stripe.stripe_id,
                        active_disks.len()
                    )));
                }
                // Pick the data chunk on the disk with the most remaining physical free space
                let peel = data_chunks
                    .into_iter()
                    .max_by_key(|ch| {
                        active_disks
                            .iter()
                            .find(|d| d.disk_id == ch.disk_id)
                            .map(|d| {
                                if d.capacity_bytes == 0 {
                                    u64::MAX
                                } else {
                                    let u = *disk_used.get(&d.disk_id).unwrap_or(&0);
                                    d.capacity_bytes.saturating_sub(u)
                                }
                            })
                            .unwrap_or(0)
                    })
                    .unwrap();

                let new_stripe = db.create_stripe(
                    cfg.data_shards,
                    cfg.parity_shards,
                    cfg.chunk_size,
                    cfg.block_size,
                )?;
                report.new_stripes_created += 1;
                db.conn().execute(
                    "UPDATE chunks SET stripe_id = ?1, slot_index = 0 WHERE chunk_id = ?2",
                    rusqlite::params![new_stripe.stripe_id, peel.chunk_id],
                )?;
                db.set_stripe_state(stripe.stripe_id, StripeState::Dirty)?;
                db.set_stripe_state(new_stripe.stripe_id, StripeState::Dirty)?;
                dirty_set.insert(stripe.stripe_id);
                dirty_set.insert(new_stripe.stripe_id);
                queue.push_back(new_stripe);

                chunks.retain(|c| c.chunk_id != peel.chunk_id);
                used_disks.remove(&peel.disk_id);
            };

            let rel_path = format!(
                "{}/{}",
                PARITY_DIR_NAME,
                PoolConfig::parity_filename(stripe.stripe_id, p_idx)
            );
            db.insert_chunk(
                stripe.stripe_id,
                slot_index,
                ChunkKind::Parity,
                target_disk_id,
                Some(&rel_path),
            )?;
            used_disks.insert(target_disk_id);
            *disk_used.entry(target_disk_id).or_insert(0) += cfg.chunk_size;
            *disk_parity_used.entry(target_disk_id).or_insert(0) += cfg.chunk_size;
            db.set_stripe_state(stripe.stripe_id, StripeState::Dirty)?;
            dirty_set.insert(stripe.stripe_id);
            report.new_parity_chunks_created += 1;
        }
    }
    Ok(())
}

/// Two-tier parity disk picker:
/// 1. First tries `pick_parity_disk_proportional` (disks staying under `max_fill_pct`).
/// 2. If none qualify outside `excluded_disks`, falls back to any active disk outside
///    `excluded_disks` that has real physical free space (`used + chunk_size + fs_cushion <= capacity_bytes`),
///    picking the one with the most physical free space remaining.
fn pick_parity_disk_two_tier<'a>(
    active_disks: &'a [DiskRecord],
    excluded_disks: &HashSet<i64>,
    disk_used: &HashMap<i64, u64>,
    disk_parity_used: &HashMap<i64, u64>,
    cfg: &PoolConfig,
) -> Option<&'a DiskRecord> {
    if let Some(d) = pick_parity_disk_proportional(
        active_disks,
        excluded_disks,
        disk_used,
        disk_parity_used,
        cfg,
    ) {
        return Some(d);
    }
    let fs_cushion: u64 = if cfg.chunk_size >= 1024 * 1024 * 1024 {
        64 * 1024 * 1024
    } else {
        0
    };
    active_disks
        .iter()
        .filter(|d| !excluded_disks.contains(&d.disk_id))
        .filter_map(|d| {
            let used = *disk_used.get(&d.disk_id).unwrap_or(&0);
            if d.capacity_bytes == 0 {
                Some((d, u64::MAX - used))
            } else {
                let needed = used.saturating_add(cfg.chunk_size).saturating_add(fs_cushion);
                if needed <= d.capacity_bytes {
                    Some((d, d.capacity_bytes - used))
                } else {
                    None
                }
            }
        })
        .max_by_key(|(_, free)| *free)
        .map(|(d, _)| d)
}

/// Picks the eligible active disk (NOT in `excluded_disks` and under `max_fill_pct`) with the
/// lowest proportional parity fill ratio (`existing_parity_bytes / nominal_parity_target`),
/// breaking ties by most free headroom. This ensures parity spreads evenly across all disks
/// in proportion to their capacity instead of concentrating on whichever disk is emptiest.
pub fn pick_parity_disk_proportional<'a>(
    active_disks: &'a [DiskRecord],
    excluded_disks: &HashSet<i64>,
    disk_used: &HashMap<i64, u64>,
    disk_parity_used: &HashMap<i64, u64>,
    cfg: &PoolConfig,
) -> Option<&'a DiskRecord> {
    let active_count = active_disks.len();
    active_disks
        .iter()
        .filter(|d| !excluded_disks.contains(&d.disk_id))
        .filter_map(|d| {
            let used = *disk_used.get(&d.disk_id).unwrap_or(&0);
            let p_used = *disk_parity_used.get(&d.disk_id).unwrap_or(&0);
            let (free_headroom, parity_ratio) = if d.capacity_bytes == 0 {
                (u64::MAX - used, p_used as f64)
            } else {
                let max_allowed = ((d.capacity_bytes as f64) * (d.max_fill_pct / 100.0)) as u64;
                if used + cfg.chunk_size > max_allowed {
                    return None;
                }
                let target = disk_parity_reserve_bytes(
                    d.capacity_bytes,
                    d.max_fill_pct,
                    cfg.data_shards,
                    cfg.parity_shards,
                    active_count,
                    cfg.chunk_size,
                    0,
                )
                .max(1);
                (max_allowed - used, (p_used as f64) / (target as f64))
            };
            Some((d, parity_ratio, free_headroom))
        })
        .min_by(|a, b| {
            a.1.partial_cmp(&b.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.2.cmp(&a.2))
        })
        .map(|(d, _, _)| d)
}

/// Picks the active disk with the most remaining free space that is NOT in `excluded_disks`
/// and remains under its `max_fill_pct` ceiling.
pub fn pick_parity_disk<'a>(
    active_disks: &'a [DiskRecord],
    excluded_disks: &HashSet<i64>,
    disk_used: &HashMap<i64, u64>,
    needed_bytes: u64,
) -> Option<&'a DiskRecord> {
    active_disks
        .iter()
        .filter(|d| !excluded_disks.contains(&d.disk_id))
        .filter_map(|d| {
            let used = *disk_used.get(&d.disk_id).unwrap_or(&0);
            let max_allowed = ((d.capacity_bytes as f64) * (d.max_fill_pct / 100.0)) as u64;
            if d.capacity_bytes == 0 {
                // Unknown/simulated unlimited capacity: prefer least-used disk
                Some((d, u64::MAX - used))
            } else if used + needed_bytes <= max_allowed {
                Some((d, max_allowed - used))
            } else {
                None
            }
        })
        .max_by_key(|&(_, free_headroom)| free_headroom)
        .map(|(d, _)| d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_aware_parity_reserves_shrink_when_other_disks_hold_excess_parity() {
        const TB: u64 = 1024 * 1024 * 1024 * 1024;
        const CHUNK: u64 = 64 * 1024 * 1024 * 1024;
        // 3x 10TB + 5x 4TB = 50TB raw, P=1, K=4 => 20% parity target (10TB total)
        let mut inputs = vec![
            DiskReserveInput { disk_id: 1, total_bytes: 10 * TB, max_fill_pct: 100.0, existing_parity_bytes: 0, is_active: true },
            DiskReserveInput { disk_id: 2, total_bytes: 10 * TB, max_fill_pct: 100.0, existing_parity_bytes: 0, is_active: true },
            DiskReserveInput { disk_id: 3, total_bytes: 10 * TB, max_fill_pct: 100.0, existing_parity_bytes: 0, is_active: true },
            DiskReserveInput { disk_id: 4, total_bytes: 4 * TB, max_fill_pct: 100.0, existing_parity_bytes: 0, is_active: true },
            DiskReserveInput { disk_id: 5, total_bytes: 4 * TB, max_fill_pct: 100.0, existing_parity_bytes: 0, is_active: true },
            DiskReserveInput { disk_id: 6, total_bytes: 4 * TB, max_fill_pct: 100.0, existing_parity_bytes: 0, is_active: true },
            DiskReserveInput { disk_id: 7, total_bytes: 4 * TB, max_fill_pct: 100.0, existing_parity_bytes: 0, is_active: true },
            DiskReserveInput { disk_id: 8, total_bytes: 4 * TB, max_fill_pct: 100.0, existing_parity_bytes: 0, is_active: true },
        ];

        // 1. Fresh pool: 20% of each disk reserved (~2TB on 10TB, ~0.8TB on 4TB)
        let r0 = compute_pool_parity_reserves(&inputs, 4, 1, CHUNK);
        assert!(r0[&1] >= 2 * TB);
        assert!(r0[&4] >= (8 * TB) / 10);
        let pool_target: u64 = r0.values().sum();

        // 2. Now disk 1 already holds 6TB of parity (way over its 2TB share!):
        //    - disk 1 reserve drops to 0
        //    - every other disk's reserve shrinks and stays aligned to CHUNK increments (+64 MiB cushion)
        inputs[0].existing_parity_bytes = 6 * TB;
        let r1 = compute_pool_parity_reserves(&inputs, 4, 1, CHUNK);
        assert_eq!(r1[&1], 0);
        assert!(r1[&2] < r0[&2], "other 10TB disk reserve must shrink");
        assert!(r1[&4] < r0[&4], "other 4TB disk reserve must shrink");
        let cushion = 64 * 1024 * 1024;
        assert_eq!((r1[&2] - cushion) % CHUNK, 0, "reserve must be aligned to chunk_size");
        assert_eq!((r1[&4] - cushion) % CHUNK, 0, "reserve must be aligned to chunk_size");
        let total_reserved_after: u64 = r1.values().sum();
        // Rounding each of the 7 remaining disks up to the next full chunk + 64 MiB cushion
        // adds at most 1 chunk + cushion per disk above exact pool_target.
        assert!(
            6 * TB + total_reserved_after <= pool_target + 7 * (CHUNK + cushion),
            "pool reserve stayed bounded by chunk-aligned ceil"
        );
    }

    #[test]
    fn high_fill_36_disk_pool_packs_optimal_stripes_without_peel_bloat() {
        let tmp = tempfile::TempDir::new().unwrap();
        let db = MetadataDb::open(&tmp.path().join("alloc_test.db")).unwrap();
        let mut cfg = PoolConfig::new("bigpool", 20, 2).unwrap();
        cfg.chunk_size = 1024 * 1024; // 1 MiB scaled chunks (1 MiB = 32 GiB equivalent)
        cfg.block_size = 4096;
        cfg.default_max_fill_pct = 92.0;
        db.save_config(&cfg).unwrap();

        // 36 disks: 28 drives already 93% full of data (over 92% max_fill_pct!),
        // plus 8 drives with ample parity headroom.
        let mut total_data_chunks = 0usize;
        for i in 0..36 {
            let cap = 20 * cfg.chunk_size; // 20 chunks per disk
            let d = db
                .insert_disk(
                    uuid::Uuid::new_v4(),
                    &format!("disk_{i:02}"),
                    &tmp.path().join(format!("d{i:02}")),
                    "",
                    cap,
                    92.0,
                )
                .unwrap();
            let chunks_on_disk = if i < 28 { 18 } else { 4 }; // 28*18 + 8*4 = 536 data chunks
            total_data_chunks += chunks_on_disk;
            for c in 0..chunks_on_disk {
                db.upsert_file(
                    d.disk_id,
                    &format!("file_{c:03}.bin"),
                    cfg.chunk_size,
                    1000,
                    FileState::New,
                )
                .unwrap();
            }
        }

        let rep = allocate_dirty_files(&db, &cfg).unwrap();
        let stripes = db.list_stripes().unwrap();
        // Optimal stripe count = ceil(536 / 20) = 27 stripes!
        // Previously, the 92% peel cascade would have exploded this to 40+ stripes!
        let optimal = (total_data_chunks + cfg.data_shards - 1) / cfg.data_shards;
        assert!(
            stripes.len() <= optimal + 1,
            "expected near-optimal ~{} stripes for {} chunks (K=20), got {} (peel bloat!)",
            optimal,
            total_data_chunks,
            stripes.len()
        );
        assert_eq!(rep.new_parity_chunks_created, stripes.len() * 2);
    }
}
