use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use crate::allocator::pick_parity_disk;
use crate::db::{ChunkKind, ChunkRecord, DiskRecord, DiskState, MetadataDb};
use crate::error::{Result, NifsError};
use crate::parity::{reconstruct_chunk_to_disk, verify_chunk_blocks};

#[derive(Debug, Default, Clone)]
pub struct DrainReport {
    pub disk_name: String,
    pub data_chunks_moved: usize,
    pub parity_chunks_moved: usize,
    pub chunks_reconstructed_from_parity: usize,
    pub bytes_moved: u64,
    pub retired: bool,
}

#[derive(Debug, Default, Clone)]
pub struct RebalanceReport {
    pub moves_performed: usize,
    pub parity_chunks_moved: usize,
    pub data_chunks_moved: usize,
    pub bytes_moved: u64,
}

fn parity_abs_path(disk: &DiskRecord, chunk: &ChunkRecord) -> Result<PathBuf> {
    let rel = chunk
        .parity_rel_path
        .as_deref()
        .ok_or_else(|| NifsError::Disk(format!("parity chunk {} missing path", chunk.chunk_id)))?;
    Ok(disk.mount_path.join(rel))
}

fn hash_file(path: &Path) -> Result<[u8; 32]> {
    let mut f = File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(*hasher.finalize().as_bytes())
}

/// Computes the closure of chunks on `src_disk_id` that must move together because they
/// share one or more multi-chunk oversized files.
fn chunk_move_group(db: &MetadataDb, seed_chunk: &ChunkRecord) -> Result<(Vec<ChunkRecord>, HashSet<i64>)> {
    if seed_chunk.kind == ChunkKind::Parity {
        return Ok((vec![seed_chunk.clone()], HashSet::new()));
    }

    let disk_chunks: HashMap<i64, ChunkRecord> = db
        .list_chunks_for_disk(seed_chunk.disk_id)?
        .into_iter()
        .map(|c| (c.chunk_id, c))
        .collect();

    let mut visited_chunks: HashSet<i64> = HashSet::new();
    let mut visited_files: HashSet<i64> = HashSet::new();
    let mut queue: Vec<i64> = vec![seed_chunk.chunk_id];

    while let Some(cid) = queue.pop() {
        if !visited_chunks.insert(cid) {
            continue;
        }
        for ext in db.list_extents_for_chunk(cid)? {
            if visited_files.insert(ext.file_id) {
                for fext in db.list_extents_for_file(ext.file_id)? {
                    if !visited_chunks.contains(&fext.chunk_id) {
                        queue.push(fext.chunk_id);
                    }
                }
            }
        }
    }

    let mut group: Vec<ChunkRecord> = visited_chunks
        .into_iter()
        .filter_map(|cid| disk_chunks.get(&cid).cloned())
        .collect();
    group.sort_by_key(|c| c.chunk_id);
    Ok((group, visited_files))
}

/// Finds all disks that are forbidden as targets for moving `group` because they already
/// host a chunk in at least one stripe belonging to `group`.
fn forbidden_disks_for_group(db: &MetadataDb, group: &[ChunkRecord]) -> Result<HashSet<i64>> {
    let mut forbidden = HashSet::new();
    for ch in group {
        forbidden.insert(ch.disk_id);
        for other in db.list_chunks_for_stripe(ch.stripe_id)? {
            forbidden.insert(other.disk_id);
        }
    }
    Ok(forbidden)
}

/// Moves a chunk (or coupled multi-chunk file group) from its source disk to `target_disk_id`
/// with ZERO parity recalculation. If `allow_parity_reconstruct` is true and any source block
/// is unreadable or fails its BLAKE3 hash (e.g. dying disk), reconstructs directly onto
/// `target_disk_id` from the stripe's remaining healthy chunks + `.poolpar` parity!
pub fn move_chunk_group_zero_recalc(
    db: &MetadataDb,
    seed_chunk_id: i64,
    target_disk_id: i64,
    allow_parity_reconstruct: bool,
) -> Result<(usize, bool, u64)> {
    let disks: HashMap<i64, DiskRecord> = db
        .list_disks()?
        .into_iter()
        .map(|d| (d.disk_id, d))
        .collect();

    let target_disk = disks
        .get(&target_disk_id)
        .ok_or_else(|| NifsError::Disk(format!("unknown target disk {target_disk_id}")))?;
    if target_disk.state != DiskState::Active {
        return Err(NifsError::Disk(format!(
            "target disk {} is not ACTIVE",
            target_disk.name
        )));
    }

    let mut seed_chunk = None;
    for stripe in db.list_stripes()? {
        for ch in db.list_chunks_for_stripe(stripe.stripe_id)? {
            if ch.chunk_id == seed_chunk_id {
                seed_chunk = Some(ch);
                break;
            }
        }
        if seed_chunk.is_some() {
            break;
        }
    }
    let seed = seed_chunk
        .ok_or_else(|| NifsError::Disk(format!("chunk {seed_chunk_id} not found")))?;
    let src_disk = disks
        .get(&seed.disk_id)
        .ok_or_else(|| NifsError::Disk(format!("missing source disk {}", seed.disk_id)))?;

    let (group, file_ids) = chunk_move_group(db, &seed)?;
    let forbidden = forbidden_disks_for_group(db, &group)?;
    if forbidden.contains(&target_disk_id) {
        return Err(NifsError::Allocation(format!(
            "target disk {} already participates in one of the chunk group's stripes",
            target_disk.name
        )));
    }

    let total_bytes: u64 = group.iter().map(|c| c.used_bytes).sum();

    // Check if source chunks are intact before copying; if damaged & allowed, reconstruct from parity
    let mut source_healthy = true;
    if allow_parity_reconstruct {
        for ch in &group {
            if !verify_chunk_blocks(db, src_disk, ch)? {
                source_healthy = false;
                break;
            }
        }
    }

    if !source_healthy {
        // Dying-disk safe path: reconstruct every chunk in the group directly onto target_disk
        // from healthy peers + parity without hammering the failing drive.
        for ch in &group {
            reconstruct_chunk_to_disk(db, ch, target_disk)?;
        }
        // Truncate reconstructed files to exact original sizes & update DB metadata
        for fid in &file_ids {
            if let Some(frec) = db.get_file(*fid)? {
                let dst_p = target_disk.data_root_abs().join(&frec.rel_path);
                if dst_p.exists() {
                    let f = OpenOptions::new().write(true).open(&dst_p)?;
                    f.set_len(frec.size_bytes)?;
                }
                db.conn().execute(
                    "UPDATE files SET disk_id = ?1 WHERE file_id = ?2",
                    rusqlite::params![target_disk_id, fid],
                )?;
                let src_p = src_disk.data_root_abs().join(&frec.rel_path);
                let _ = fs::remove_file(src_p);
            }
        }
        for ch in &group {
            db.update_chunk_disk(ch.chunk_id, target_disk_id)?;
            if ch.kind == ChunkKind::Parity {
                if let Ok(src_p) = parity_abs_path(src_disk, ch) {
                    let _ = fs::remove_file(src_p);
                }
            }
        }
        return Ok((group.len(), true, total_bytes));
    }

    // Healthy fast path: direct copy + BLAKE3 verify + atomic metadata update + source delete
    match seed.kind {
        ChunkKind::Parity => {
            let src_path = parity_abs_path(src_disk, &seed)?;
            let dst_path = parity_abs_path(target_disk, &seed)?;
            if let Some(parent) = dst_path.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(&src_path, &dst_path)?;
            if hash_file(&src_path)? != hash_file(&dst_path)? {
                let _ = fs::remove_file(&dst_path);
                return Err(NifsError::Disk("parity chunk copy hash mismatch".into()));
            }
            db.update_chunk_disk(seed.chunk_id, target_disk_id)?;
            fs::remove_file(&src_path)?;
        }
        ChunkKind::Data => {
            let mut moved_paths: Vec<(i64, PathBuf, PathBuf)> = Vec::new();
            for fid in &file_ids {
                let frec = db
                    .get_file(*fid)?
                    .ok_or_else(|| NifsError::Disk(format!("missing file {fid}")))?;
                let src_p = src_disk.data_root_abs().join(&frec.rel_path);
                let dst_p = target_disk.data_root_abs().join(&frec.rel_path);
                if let Some(parent) = dst_p.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::copy(&src_p, &dst_p)?;
                if hash_file(&src_p)? != hash_file(&dst_p)? {
                    let _ = fs::remove_file(&dst_p);
                    return Err(NifsError::Disk(format!(
                        "file copy hash mismatch for {}",
                        frec.rel_path
                    )));
                }
                moved_paths.push((*fid, src_p, dst_p));
            }

            for (fid, _, _) in &moved_paths {
                db.conn().execute(
                    "UPDATE files SET disk_id = ?1 WHERE file_id = ?2",
                    rusqlite::params![target_disk_id, fid],
                )?;
            }
            for ch in &group {
                db.update_chunk_disk(ch.chunk_id, target_disk_id)?;
            }
            for (_, src_p, _) in moved_paths {
                let _ = fs::remove_file(src_p);
            }
        }
    }

    Ok((group.len(), false, total_bytes))
}

/// Safely evacuates every data chunk (whole files) and `.poolpar` parity chunk off `disk_name`
/// onto other healthy ACTIVE disks with ZERO parity recalculation, then marks the disk RETIRED.
/// If any source chunk on the draining disk is corrupt/unreadable, reconstructs it from parity!
pub fn drain_disk(db: &MetadataDb, disk_name: &str) -> Result<DrainReport> {
    let disk = db
        .get_disk_by_name(disk_name)?
        .ok_or_else(|| NifsError::Disk(format!("unknown disk: {disk_name}")))?;

    // Mark DRAINING immediately so no new writes/chunks are allocated onto it
    db.set_disk_state(disk.disk_id, DiskState::Draining)?;

    let mut report = DrainReport {
        disk_name: disk.name.clone(),
        ..Default::default()
    };

    let all_disks = db.list_disks()?;
    let active_disks: Vec<DiskRecord> = all_disks
        .iter()
        .filter(|d| d.state == DiskState::Active && d.disk_id != disk.disk_id)
        .cloned()
        .collect();

    let mut disk_used: HashMap<i64, u64> = HashMap::new();
    for d in &all_disks {
        disk_used.insert(d.disk_id, db.disk_allocated_bytes(d.disk_id)?);
    }

    // Evacuate in a loop until 0 chunks remain on this disk (multi-chunk groups move together)
    loop {
        let mut remaining = db.list_chunks_for_disk(disk.disk_id)?;
        if remaining.is_empty() {
            break;
        }
        // Prefer moving parity chunks first (fast, single file), then data chunks
        remaining.sort_by_key(|c| if c.kind == ChunkKind::Parity { 0 } else { 1 });
        let seed = remaining[0].clone();

        let (group, _file_ids) = chunk_move_group(db, &seed)?;
        let forbidden = forbidden_disks_for_group(db, &group)?;
        let needed_bytes: u64 = group.iter().map(|c| c.used_bytes).sum();

        let target_id = if let Some(target) =
            pick_parity_disk(&active_disks, &forbidden, &disk_used, needed_bytes)
        {
            target.disk_id
        } else {
            // 1-hop vacate fallback for multi-chunk oversized file groups:
            // pick an active disk with minimal stripe conflicts and relocate its conflicting chunks first.
            vacate_disk_for_group(db, &group, &active_disks, &mut disk_used, needed_bytes)?
                .ok_or_else(|| {
                    NifsError::Allocation(format!(
                        "cannot evacuate chunk {} from '{}': no eligible ACTIVE disk has space without violating stripe uniqueness",
                        seed.chunk_id, disk.name
                    ))
                })?
        };

        let (count, reconstructed, bytes) =
            move_chunk_group_zero_recalc(db, seed.chunk_id, target_id, true)?;

        *disk_used.entry(target_id).or_insert(0) += bytes;
        let src_entry = disk_used.entry(disk.disk_id).or_insert(0);
        *src_entry = src_entry.saturating_sub(bytes);

        if seed.kind == ChunkKind::Parity {
            report.parity_chunks_moved += count;
        } else {
            report.data_chunks_moved += count;
        }
        if reconstructed {
            report.chunks_reconstructed_from_parity += count;
        }
        report.bytes_moved += bytes;
    }

    db.set_disk_state(disk.disk_id, DiskState::Retired)?;
    report.retired = true;
    Ok(report)
}

/// Attempts to free a target disk for a multi-chunk group by relocating its conflicting
/// single-chunk members (preferring parity chunks) to other eligible active disks.
fn vacate_disk_for_group(
    db: &MetadataDb,
    group: &[ChunkRecord],
    active_disks: &[DiskRecord],
    disk_used: &mut HashMap<i64, u64>,
    needed_bytes: u64,
) -> Result<Option<i64>> {
    let group_stripes: HashSet<i64> = group.iter().map(|c| c.stripe_id).collect();

    // Sort candidate disks by fewest conflicts in `group_stripes`
    let mut candidates: Vec<(&DiskRecord, Vec<ChunkRecord>)> = Vec::new();
    for d in active_disks {
        let used = *disk_used.get(&d.disk_id).unwrap_or(&0);
        if d.capacity_bytes > 0 {
            let max_allowed = ((d.capacity_bytes as f64) * (d.max_fill_pct / 100.0)) as u64;
            if used + needed_bytes > max_allowed {
                continue;
            }
        }
        let conflicts: Vec<ChunkRecord> = db
            .list_chunks_for_disk(d.disk_id)?
            .into_iter()
            .filter(|c| group_stripes.contains(&c.stripe_id))
            .collect();
        candidates.push((d, conflicts));
    }
    candidates.sort_by_key(|(_, conflicts)| conflicts.len());

    for (cand, conflicts) in candidates {
        let mut all_relocated = true;
        for conf in conflicts {
            let (conf_group, _) = chunk_move_group(db, &conf)?;
            let conf_forbidden = forbidden_disks_for_group(db, &conf_group)?;
            let conf_bytes: u64 = conf_group.iter().map(|c| c.used_bytes).sum();
            if let Some(reloc_target) =
                pick_parity_disk(active_disks, &conf_forbidden, disk_used, conf_bytes)
            {
                move_chunk_group_zero_recalc(db, conf.chunk_id, reloc_target.disk_id, false)?;
                *disk_used.entry(reloc_target.disk_id).or_insert(0) += conf_bytes;
                let e = disk_used.entry(cand.disk_id).or_insert(0);
                *e = e.saturating_sub(conf_bytes);
            } else {
                all_relocated = false;
                break;
            }
        }
        if all_relocated {
            return Ok(Some(cand.disk_id));
        }
    }

    Ok(None)
}

/// Live progress snapshot emitted during [`rebalance_pool_with_progress`].
#[derive(Debug, Clone, Default)]
pub struct RebalanceProgress {
    pub moves_done: usize,
    pub max_moves: usize,
    pub parity_chunks_moved: usize,
    pub data_chunks_moved: usize,
    pub bytes_moved: u64,
    pub current_spread_pct: f64,
    pub status: String,
}

/// Automatically balances storage utilization across all ACTIVE disks by moving `.poolpar`
/// and Data chunks from fuller disks to emptier disks with ZERO parity recalculation.
pub fn rebalance_pool(
    db: &MetadataDb,
    max_moves: usize,
    target_spread_pct: f64,
) -> Result<RebalanceReport> {
    rebalance_pool_with_progress(db, max_moves, target_spread_pct, None, |_| {})
}

/// Like [`rebalance_pool`], supporting cooperative cancellation, live [`RebalanceProgress`],
/// fast stripe-conflict pre-filtering, and falling through to the next-fullest disk if the
/// fullest disk's stripes are all locked across all disks.
pub fn rebalance_pool_with_progress<F>(
    db: &MetadataDb,
    max_moves: usize,
    target_spread_pct: f64,
    cancel: Option<&AtomicBool>,
    mut on_progress: F,
) -> Result<RebalanceReport>
where
    F: FnMut(RebalanceProgress),
{
    let mut report = RebalanceReport::default();
    let active_disks: Vec<DiskRecord> = db
        .list_disks()?
        .into_iter()
        .filter(|d| d.state == DiskState::Active)
        .collect();

    if active_disks.len() < 2 {
        return Ok(report);
    }

    let mut disk_used: HashMap<i64, u64> = HashMap::new();
    for d in &active_disks {
        disk_used.insert(d.disk_id, db.disk_allocated_bytes(d.disk_id)?);
    }

    let use_pct = active_disks.iter().all(|d| d.capacity_bytes > 0);

    for _ in 0..max_moves {
        if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
            break;
        }
        // Rank disks by utilization (percentage if capacities set, else used bytes)
        let mut ranked: Vec<(&DiskRecord, f64)> = active_disks
            .iter()
            .map(|d| {
                let used = *disk_used.get(&d.disk_id).unwrap_or(&0);
                let score = if use_pct {
                    (used as f64 / d.capacity_bytes as f64) * 100.0
                } else {
                    used as f64
                };
                (d, score)
            })
            .collect();
        ranked.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

        let min_score = ranked.last().unwrap().1;
        let top_spread = ranked[0].1 - min_score;
        if use_pct && top_spread <= target_spread_pct {
            break;
        }
        if !use_pct && top_spread <= 1.0 {
            break;
        }

        // Try fuller disks in descending order so if the fullest disk (e.g. a small drive whose
        // stripes span all disks) has no movable chunks, we still balance the remaining drives!
        let mut moved_any = false;
        for &(fullest, max_score) in &ranked {
            if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
                break;
            }
            if use_pct && (max_score - min_score) <= target_spread_pct {
                break;
            }
            if !use_pct && (max_score - min_score) <= 1.0 {
                break;
            }

            // Try to find a movable chunk on `fullest` (prefer `.poolpar` first!) that improves balance
            let mut candidates = db.list_chunks_for_disk(fullest.disk_id)?;
            candidates.sort_by_key(|c| if c.kind == ChunkKind::Parity { 0 } else { 1 });

            for ch in candidates {
                if cancel.map_or(false, |c| c.load(Ordering::Relaxed)) {
                    break;
                }
                if ch.used_bytes == 0 {
                    continue;
                }
                // Fast pre-check on ch's own stripe BEFORE expensive multi-chunk BFS!
                let stripe_disks: HashSet<i64> = db
                    .list_chunks_for_stripe(ch.stripe_id)?
                    .into_iter()
                    .map(|c| c.disk_id)
                    .collect();
                let has_any_stripe_target = ranked.iter().rev().any(|(d, _)| {
                    if stripe_disks.contains(&d.disk_id) {
                        return false;
                    }
                    let u = *disk_used.get(&d.disk_id).unwrap_or(&0);
                    if d.capacity_bytes > 0 {
                        let max_allowed =
                            ((d.capacity_bytes as f64) * (d.max_fill_pct / 100.0)) as u64;
                        if u + ch.used_bytes > max_allowed {
                            return false;
                        }
                        let new_score = ((u + ch.used_bytes) as f64 / d.capacity_bytes as f64) * 100.0;
                        new_score < max_score
                    } else {
                        ((u + ch.used_bytes) as f64) < max_score
                    }
                });
                if !has_any_stripe_target {
                    continue;
                }

                let (group, _) = chunk_move_group(db, &ch)?;
                let forbidden = forbidden_disks_for_group(db, &group)?;
                let needed: u64 = group.iter().map(|c| c.used_bytes).sum();
                if needed == 0 {
                    continue;
                }

                // Pick the least-utilized eligible disk that would still remain below fullest's old score
                let target_opt = ranked
                    .iter()
                    .rev()
                    .find(|(d, _)| {
                        if forbidden.contains(&d.disk_id) {
                            return false;
                        }
                        let u = *disk_used.get(&d.disk_id).unwrap_or(&0);
                        if d.capacity_bytes > 0 {
                            let max_allowed =
                                ((d.capacity_bytes as f64) * (d.max_fill_pct / 100.0)) as u64;
                            if u + needed > max_allowed {
                                return false;
                            }
                            let new_score = ((u + needed) as f64 / d.capacity_bytes as f64) * 100.0;
                            new_score < max_score
                        } else {
                            ((u + needed) as f64) < max_score
                        }
                    })
                    .map(|(d, _)| *d);

                if let Some(target) = target_opt {
                    on_progress(RebalanceProgress {
                        moves_done: report.moves_performed,
                        max_moves,
                        parity_chunks_moved: report.parity_chunks_moved,
                        data_chunks_moved: report.data_chunks_moved,
                        bytes_moved: report.bytes_moved,
                        current_spread_pct: top_spread,
                        status: format!(
                            "Moving {} chunk {} from '{}' -> '{}' ({}/{})",
                            if ch.kind == ChunkKind::Parity { ".poolpar" } else { "data" },
                            ch.chunk_id,
                            fullest.name,
                            target.name,
                            report.moves_performed + 1,
                            max_moves
                        ),
                    });

                    let (count, _, bytes) =
                        move_chunk_group_zero_recalc(db, ch.chunk_id, target.disk_id, false)?;
                    *disk_used.entry(target.disk_id).or_insert(0) += bytes;
                    let src_entry = disk_used.entry(fullest.disk_id).or_insert(0);
                    *src_entry = src_entry.saturating_sub(bytes);

                    report.moves_performed += 1;
                    if ch.kind == ChunkKind::Parity {
                        report.parity_chunks_moved += count;
                    } else {
                        report.data_chunks_moved += count;
                    }
                    report.bytes_moved += bytes;
                    moved_any = true;

                    on_progress(RebalanceProgress {
                        moves_done: report.moves_performed,
                        max_moves,
                        parity_chunks_moved: report.parity_chunks_moved,
                        data_chunks_moved: report.data_chunks_moved,
                        bytes_moved: report.bytes_moved,
                        current_spread_pct: top_spread,
                        status: format!(
                            "Rebalanced {}/{} move(s) (spread {:.1}%)",
                            report.moves_performed, max_moves, top_spread
                        ),
                    });
                    break;
                }
            }

            if moved_any {
                break;
            }
        }

        if !moved_any {
            break;
        }
    }

    Ok(report)
}
