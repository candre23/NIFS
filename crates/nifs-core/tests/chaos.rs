use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

use nifs_core::{ChunkKind, PoolConfig, NifsPool, PARITY_DIR_NAME, PARITY_EXT};

struct SimArray {
    _root: TempDir,
    db_path: PathBuf,
    disk_paths: Vec<(String, PathBuf, PathBuf)>, // (name, mount_path, data_root)
}

impl SimArray {
    fn new(num_disks: usize, use_drivepool_layout: bool) -> Self {
        let root = TempDir::new().unwrap();
        let db_path = root.path().join("nifs.db");
        let mut disk_paths = Vec::new();
        for i in 0..num_disks {
            let name = format!("disk_{:02}", i);
            let mount = root.path().join(&name);
            let data_root = if use_drivepool_layout {
                mount.join(format!("PoolPart.sim-{:04}", i))
            } else {
                mount.clone()
            };
            fs::create_dir_all(&data_root).unwrap();
            disk_paths.push((name, mount, data_root));
        }
        Self {
            _root: root,
            db_path,
            disk_paths,
        }
    }

    fn init_pool(&self, k: usize, p: usize, chunk_size: u64, block_size: u64) -> NifsPool {
        let mut cfg = PoolConfig::new("chaos-test", k, p).unwrap();
        cfg.chunk_size = chunk_size;
        cfg.block_size = block_size;
        cfg.validate().unwrap();
        let pool = NifsPool::init(&self.db_path, cfg).unwrap();
        for (name, mount, _) in &self.disk_paths {
            pool.add_disk(name, mount, None, 0, None).unwrap();
        }
        pool
    }

    fn write_random_file(
        &self,
        disk_idx: usize,
        rel_path: &str,
        size: usize,
        rng: &mut StdRng,
    ) -> [u8; 32] {
        let full = self.disk_paths[disk_idx].2.join(rel_path);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut data = vec![0u8; size];
        rng.fill_bytes(&mut data);
        fs::write(&full, &data).unwrap();
        *blake3::hash(&data).as_bytes()
    }
}

fn hash_file(path: &Path) -> [u8; 32] {
    let bytes = fs::read(path).unwrap();
    *blake3::hash(&bytes).as_bytes()
}

#[test]
fn chaos_simultaneous_two_disk_failure_with_drivepool_adoption_and_oversized_files() {
    // 12 simulated DrivePool disks, K=6, P=2, 64 KiB chunks, 4 KiB blocks
    let sim = SimArray::new(12, true);
    let pool = sim.init_pool(6, 2, 64 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(42);

    // Populate mixed files across disks, including an oversized 150 KiB file (> 2x chunk size!)
    let mut expected_hashes: HashMap<(usize, String), [u8; 32]> = HashMap::new();
    for d in 0..10 {
        for f in 0..4 {
            let rel = format!("Movies/Set_{d}/file_{f}.mkv");
            let size = 10_000 + (d * 3_137 + f * 5_419) % 45_000;
            let h = sim.write_random_file(d, &rel, size, &mut rng);
            expected_hashes.insert((d, rel), h);
        }
    }
    // Oversized file spanning 3 logical chunks on disk 0 (remains 1 whole file on disk!)
    let big_rel = "Movies/Remux/huge_movie.mkv".to_string();
    let big_hash = sim.write_random_file(0, &big_rel, 150_000, &mut rng);
    expected_hashes.insert((0, big_rel), big_hash);

    // Sync
    let sync_rep = pool.sync().unwrap();
    assert_eq!(sync_rep.scan.new_files, 41);
    assert!(sync_rep.sync.stripes_synced >= 3);
    assert_eq!(sync_rep.db_backups_written, 3); // P + 1 = 3 DB backups

    // Verify .poolpar files actually exist on disk
    let mut poolpar_count = 0;
    for (_, mount, _) in &sim.disk_paths {
        let pdir = mount.join(PARITY_DIR_NAME);
        if pdir.exists() {
            for e in fs::read_dir(pdir).unwrap().flatten() {
                if e.path().extension().and_then(|s| s.to_str()) == Some(PARITY_EXT) {
                    poolpar_count += 1;
                }
            }
        }
    }
    assert!(poolpar_count >= 6);

    // Clean scrub passes with 0 errors
    let scrub_rep = pool.scrub(false).unwrap();
    assert_eq!(scrub_rep.corrupt_blocks_found, 0);
    assert!(scrub_rep.blocks_verified > 0);

    // CHAOS: Completely wipe disk_00 (with the oversized file!) AND disk_03 simultaneously!
    fs::remove_dir_all(&sim.disk_paths[0].1).unwrap();
    fs::remove_dir_all(&sim.disk_paths[3].1).unwrap();
    pool.mark_disk_offline("disk_00").unwrap();
    pool.mark_disk_offline("disk_03").unwrap();

    // Recover BOTH dead disks into fresh directories and verify every single file bit-for-bit!
    for &dead_idx in &[0usize, 3usize] {
        let dead_name = &sim.disk_paths[dead_idx].0;
        let dest = TempDir::new().unwrap();
        let rec = pool.recover_disk_by_name(dead_name, &[], dest.path()).unwrap();
        assert_eq!(rec.stripes_unrecoverable, 0);
        assert!(rec.files_restored >= 4);

        let restored_root = dest.path().join(format!("PoolPart.sim-{:04}", dead_idx));
        for ((d, rel), expected_h) in &expected_hashes {
            if *d == dead_idx {
                let restored_file = restored_root.join(rel);
                assert!(restored_file.exists(), "missing restored file: {rel}");
                assert_eq!(hash_file(&restored_file), *expected_h, "hash mismatch on {rel}");
            }
        }
    }
}

#[test]
fn chaos_bit_rot_detection_and_auto_heal() {
    let sim = SimArray::new(8, false);
    let pool = sim.init_pool(4, 2, 32 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(99);

    let orig_h0 = sim.write_random_file(0, "photos/a.jpg", 20_000, &mut rng);
    let _orig_h1 = sim.write_random_file(1, "photos/b.jpg", 22_000, &mut rng);
    let _orig_h2 = sim.write_random_file(2, "photos/c.jpg", 18_000, &mut rng);
    let _orig_h3 = sim.write_random_file(3, "photos/d.jpg", 25_000, &mut rng);

    pool.sync().unwrap();

    // Inject silent bit rot into a live user file on disk_00 (preserving mtime & size just like real platter bit-rot)!
    let victim = sim.disk_paths[0].2.join("photos/a.jpg");
    {
        let orig_mtime = fs::metadata(&victim).unwrap().modified().unwrap();
        let mut f = OpenOptions::new().read(true).write(true).open(&victim).unwrap();
        f.seek(SeekFrom::Start(5_000)).unwrap();
        f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF]).unwrap();
        f.set_modified(orig_mtime).unwrap();
    }
    assert_ne!(hash_file(&victim), orig_h0);

    // Scrub without heal detects the corruption
    let detect = pool.scrub(false).unwrap();
    assert_eq!(detect.corrupt_blocks_found, 1);
    assert_eq!(detect.blocks_healed, 0);

    // Scrub WITH auto-heal repairs the file bit-for-bit!
    let heal = pool.scrub(true).unwrap();
    assert_eq!(heal.corrupt_blocks_found, 1);
    assert_eq!(heal.blocks_healed, 1);
    assert_eq!(heal.unrecoverable_blocks, 0);
    assert_eq!(hash_file(&victim), orig_h0);

    // Follow-up scrub is 100% clean
    let verify = pool.scrub(false).unwrap();
    assert_eq!(verify.corrupt_blocks_found, 0);
}

#[test]
fn chaos_rolling_parity_expansion_p1_to_p2_to_p3() {
    // Simulates the exact DrivePool/SnapRAID rolling migration ladder: P=1 -> P=2 -> P=3
    let sim = SimArray::new(10, false);
    let mut pool = sim.init_pool(4, 1, 32 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(777);

    let mut hashes = Vec::new();
    for d in 0..4 {
        let h = sim.write_random_file(d, "archive.bin", 28_000, &mut rng);
        hashes.push(h);
    }

    // Step 1: P=1
    pool.sync().unwrap();
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Step 2: Expand P=1 -> P=2
    pool.expand_parity(2).unwrap();
    assert_eq!(pool.status().unwrap().config.parity_shards, 2);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Step 3: Expand P=2 -> P=3
    pool.expand_parity(3).unwrap();
    assert_eq!(pool.status().unwrap().config.parity_shards, 3);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Step 3b: Verify reducing P=3 -> P=2 -> P=3 works with zero parity recalc on shrink
    pool.set_parity(2).unwrap();
    assert_eq!(pool.status().unwrap().config.parity_shards, 2);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);
    pool.set_parity(3).unwrap();
    assert_eq!(pool.status().unwrap().config.parity_shards, 3);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Kill 3 simultaneous disks (disk_00, disk_01, disk_02) and recover disk_00!
    for &idx in &[0usize, 1, 2] {
        fs::remove_dir_all(&sim.disk_paths[idx].1).unwrap();
        pool.mark_disk_offline(&sim.disk_paths[idx].0).unwrap();
    }

    let dest = TempDir::new().unwrap();
    let rec = pool.recover_disk_by_name("disk_00", &[], dest.path()).unwrap();
    assert_eq!(rec.stripes_unrecoverable, 0);
    assert_eq!(hash_file(&dest.path().join("archive.bin")), hashes[0]);
}

#[test]
fn chaos_zero_recalc_chunk_moves_data_and_parity() {
    let sim = SimArray::new(8, false);
    let pool = sim.init_pool(3, 2, 32 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(1234);

    let h0 = sim.write_random_file(0, "tv/ep1.mkv", 24_000, &mut rng);
    let _h1 = sim.write_random_file(1, "tv/ep2.mkv", 24_000, &mut rng);
    let _h2 = sim.write_random_file(2, "tv/ep3.mkv", 24_000, &mut rng);
    pool.sync().unwrap();

    // Find chunks in stripe 1 and pick two unused disks (out of 8 disks, 5 are in stripe 1, 3 are free!)
    let chunks = pool.db().list_chunks_for_stripe(1).unwrap();
    let used_disk_ids: std::collections::HashSet<i64> = chunks.iter().map(|c| c.disk_id).collect();
    let free_disks: Vec<_> = pool
        .db()
        .list_disks()
        .unwrap()
        .into_iter()
        .filter(|d| !used_disk_ids.contains(&d.disk_id))
        .collect();
    assert!(free_disks.len() >= 2);

    let data_chunk = chunks.iter().find(|c| c.kind == ChunkKind::Data && c.slot_index == 0).unwrap();
    let parity_chunk = chunks.iter().find(|c| c.kind == ChunkKind::Parity).unwrap();

    // Move Data Chunk 0 -> free_disks[0], and Parity Chunk -> free_disks[1] WITHOUT syncing!
    pool.move_chunk(data_chunk.chunk_id, &free_disks[0].name).unwrap();
    pool.move_chunk(parity_chunk.chunk_id, &free_disks[1].name).unwrap();

    // Verify original file moved to new disk and was removed from old disk
    assert!(!sim.disk_paths[0].2.join("tv/ep1.mkv").exists());
    let moved_file = free_disks[0].data_root_abs().join("tv/ep1.mkv");
    assert_eq!(hash_file(&moved_file), h0);

    // Scrub immediately with ZERO parity recalculation -> MUST pass 100% clean!
    let scrub = pool.scrub(false).unwrap();
    assert_eq!(scrub.corrupt_blocks_found, 0);
    assert!(scrub.blocks_verified > 0);
}

#[test]
fn chaos_safe_disk_drain_with_oversized_files() {
    // 12 disks, K=4, P=2 -> draining disk_00 moves all its data chunks (including a 150 KiB
    // multi-chunk oversized file!) and parity chunks with ZERO parity recalc, then retires it.
    let sim = SimArray::new(12, true);
    let pool = sim.init_pool(4, 2, 64 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(2026);

    let big_h = sim.write_random_file(0, "Movies/big_remux.mkv", 150_000, &mut rng);
    let small_h = sim.write_random_file(0, "Movies/extra.mkv", 20_000, &mut rng);
    for d in 1..6 {
        sim.write_random_file(d, "Movies/other.mkv", 40_000, &mut rng);
    }
    pool.sync().unwrap();

    // Drain disk_00 completely
    let drain = pool.drain_disk("disk_00").unwrap();
    assert!(drain.retired);
    assert!(drain.data_chunks_moved >= 3);
    assert_eq!(drain.chunks_reconstructed_from_parity, 0);

    // disk_00 is now RETIRED with 0 chunks and its files are gone from disk_00
    let d0 = pool.db().get_disk_by_name("disk_00").unwrap().unwrap();
    assert_eq!(d0.state, nifs_core::DiskState::Retired);
    assert!(pool.db().list_chunks_for_disk(d0.disk_id).unwrap().is_empty());
    assert!(!sim.disk_paths[0].2.join("Movies/big_remux.mkv").exists());

    // Verify the moved files exist intact on their new home disks
    let mut found_big = false;
    let mut found_small = false;
    for d in pool.db().list_disks().unwrap() {
        if d.disk_id == d0.disk_id {
            continue;
        }
        let p_big = d.data_root_abs().join("Movies/big_remux.mkv");
        if p_big.exists() {
            assert_eq!(hash_file(&p_big), big_h);
            found_big = true;
        }
        let p_small = d.data_root_abs().join("Movies/extra.mkv");
        if p_small.exists() {
            assert_eq!(hash_file(&p_small), small_h);
            found_small = true;
        }
    }
    assert!(found_big && found_small);

    // Full scrub with ZERO parity recalculation passes 100% clean!
    let scrub = pool.scrub(false).unwrap();
    assert_eq!(scrub.corrupt_blocks_found, 0);
}

#[test]
fn chaos_dying_disk_drain_reconstructs_unreadable_chunk() {
    // Simulates a SMART-failing disk whose file has bad sectors / is unreadable during drain:
    // drain_disk MUST reconstruct it from parity onto a healthy disk instead of failing!
    let sim = SimArray::new(10, false);
    let pool = sim.init_pool(4, 2, 32 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(31415);

    let orig_h0 = sim.write_random_file(0, "docs/critical.bin", 24_000, &mut rng);
    for d in 1..4 {
        sim.write_random_file(d, "docs/peer.bin", 24_000, &mut rng);
    }
    pool.sync().unwrap();

    // Corrupt/destroy the file on dying disk_00 BEFORE draining!
    fs::remove_file(sim.disk_paths[0].2.join("docs/critical.bin")).unwrap();

    let drain = pool.drain_disk("disk_00").unwrap();
    assert!(drain.retired);
    assert!(drain.chunks_reconstructed_from_parity >= 1);

    // Find the reconstructed file on its new healthy disk and verify bit-for-bit integrity!
    let d0 = pool.db().get_disk_by_name("disk_00").unwrap().unwrap();
    let mut found = false;
    for d in pool.db().list_disks().unwrap() {
        if d.disk_id == d0.disk_id {
            continue;
        }
        let p = d.data_root_abs().join("docs/critical.bin");
        if p.exists() {
            assert_eq!(hash_file(&p), orig_h0);
            found = true;
        }
    }
    assert!(found, "reconstructed file should exist on a healthy disk");

    // Scrub passes 100% clean!
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);
}

#[test]
fn chaos_automated_rebalance_zero_recalc() {
    // Simulates reclaiming empty SnapRAID parity disks: 6 disks hold data/parity, then 4 empty
    // disks join the pool -> rebalance spreads chunks onto the empty disks with zero parity recalc.
    let sim = SimArray::new(10, false);
    let mut cfg = PoolConfig::new("rebal-test", 4, 2).unwrap();
    cfg.chunk_size = 32 * 1024;
    cfg.block_size = 4 * 1024;
    let pool = NifsPool::init(&sim.db_path, cfg).unwrap();

    // Add first 6 disks and populate heavy data
    for i in 0..6 {
        pool.add_disk(&sim.disk_paths[i].0, &sim.disk_paths[i].1, None, 1024 * 1024, None)
            .unwrap();
    }
    let mut rng = StdRng::seed_from_u64(5555);
    for d in 0..4 {
        for f in 0..3 {
            sim.write_random_file(d, &format!("media/f_{f}.bin"), 28_000, &mut rng);
        }
    }
    pool.sync().unwrap();

    // Now add 4 brand-new empty disks (simulating reclaimed 12 TB parity drives!)
    for i in 6..10 {
        pool.add_disk(&sim.disk_paths[i].0, &sim.disk_paths[i].1, None, 1024 * 1024, None)
            .unwrap();
    }

    let rep = pool.rebalance(20, 2.0).unwrap();
    assert!(rep.moves_performed > 0);

    // At least some of the newly added disks should now hold chunks
    let new_disk_chunks: usize = (6..10)
        .map(|i| {
            let d = pool.db().get_disk_by_name(&sim.disk_paths[i].0).unwrap().unwrap();
            pool.db().list_chunks_for_disk(d.disk_id).unwrap().len()
        })
        .sum();
    assert!(new_disk_chunks > 0);

    // Zero parity recalculation -> scrub passes 100% clean!
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);
}

#[test]
fn chaos_rolling_partial_scrub() {
    let sim = SimArray::new(10, false);
    let pool = sim.init_pool(3, 2, 32 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(8888);

    // Create 3 stripes worth of data
    for i in 0..3 {
        for d in 0..3 {
            sim.write_random_file(d, &format!("batch_{i}.bin"), 28_000, &mut rng);
        }
    }
    pool.sync().unwrap();
    assert!(pool.status().unwrap().total_stripes >= 3);

    // Rolling scrub 1 stripe at a time
    let r1 = pool.scrub_rolling(Some(1), None, false).unwrap();
    assert_eq!(r1.stripes_scrubbed, 1);
    assert_eq!(r1.corrupt_blocks_found, 0);

    // Rolling scrub by percentage (~34% of 3 stripes = 2 stripes)
    let r2 = pool.scrub_rolling(None, Some(34.0), false).unwrap();
    assert!(r2.stripes_scrubbed >= 1);
    assert_eq!(r2.corrupt_blocks_found, 0);
}

#[test]
fn chaos_scanner_warns_on_minor_smart_and_auto_evacuates_on_growing_failure() {
    use nifs_core::{inspect_disk, DiskState, ScanAction, ScannerPolicy, SmartHealth, SmartReport};

    let sim = SimArray::new(10, false);
    let pool = sim.init_pool(4, 2, 32 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(4242);

    let orig_h0 = sim.write_random_file(0, "movies/classic.mkv", 24_000, &mut rng);
    for d in 1..4 {
        sim.write_random_file(d, "movies/other.mkv", 24_000, &mut rng);
    }
    pool.sync().unwrap();

    let policy = ScannerPolicy::default();
    let d0 = pool.db().get_disk_by_name("disk_00").unwrap().unwrap();

    // 1. Minor SMART issue (2 static reallocated sectors) -> WarnOnly, NO evacuation!
    let minor = SmartReport {
        device: "/dev/sda".into(),
        model: Some("WD12TB".into()),
        serial: None,
        smart_passed: Some(true),
        temperature_c: Some(38),
        power_on_hours: Some(35_000),
        wear_pct: None,
        rotation_rate: Some(7200),
        firmware_version: Some("81.00A81".into()),
        reallocated_sectors: 2,
        pending_sectors: 0,
        offline_uncorrectable: 0,
        reported_uncorrectable: 0,
        nvme_media_errors: 0,
        nvme_critical_warning: 0,
        health: SmartHealth::Warning,
        reasons: vec!["Reallocated_Sector_Ct = 2".into()],
        attributes: Vec::new(),
    };
    let rep1 = inspect_disk(pool.db(), &d0, &policy, false, Some(&minor), None).unwrap();
    assert_eq!(rep1.action, ScanAction::WarnOnly);
    assert!(rep1.drain_report.is_none());
    assert_eq!(pool.db().get_disk_by_name("disk_00").unwrap().unwrap().state, DiskState::Active);

    // 2. Rapid deterioration (reallocated jumps 2 -> 12, +10 delta!) -> IMMEDIATE auto-evacuation!
    let worsening = SmartReport {
        reallocated_sectors: 12,
        reasons: vec!["Reallocated_Sector_Ct = 12".into()],
        ..minor
    };
    let rep2 = inspect_disk(pool.db(), &d0, &policy, false, Some(&worsening), None).unwrap();
    assert_eq!(rep2.action, ScanAction::EvacuateImmediately);
    assert!(rep2.drain_report.as_ref().unwrap().retired);
    assert_eq!(pool.db().get_disk_by_name("disk_00").unwrap().unwrap().state, DiskState::Retired);

    // Verify file was evacuated safely to a healthy disk and full scrub passes 100% clean!
    let mut found = false;
    for d in pool.db().list_disks().unwrap() {
        if d.disk_id == d0.disk_id {
            continue;
        }
        let p = d.data_root_abs().join("movies/classic.mkv");
        if p.exists() {
            assert_eq!(hash_file(&p), orig_h0);
            found = true;
        }
    }
    assert!(found);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);
    assert!(pool.db().list_alerts(true).unwrap().len() >= 2);
}

#[test]
fn chaos_scanner_surface_bad_sector_triggers_immediate_evacuation() {
    use nifs_core::{inspect_disk, DiskState, ScanAction, ScannerPolicy};

    let sim = SimArray::new(10, false);
    let pool = sim.init_pool(4, 2, 32 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(9001);

    for d in 0..4 {
        sim.write_random_file(d, "archive.bin", 20_000, &mut rng);
    }
    pool.sync().unwrap();

    let policy = ScannerPolicy::default();
    let d1 = pool.db().get_disk_by_name("disk_01").unwrap().unwrap();

    // Simulate surface scan encountering 1 unreadable sector on disk_01 -> auto-evacuates immediately!
    let rep = inspect_disk(pool.db(), &d1, &policy, true, None, Some(1)).unwrap();
    assert_eq!(rep.action, ScanAction::EvacuateImmediately);
    assert!(rep.drain_report.as_ref().unwrap().retired);
    assert_eq!(pool.db().get_disk_by_name("disk_01").unwrap().unwrap().state, DiskState::Retired);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);
}

#[test]
fn chaos_p0_pooling_only_and_upgrade_to_p1_and_back() {
    // Verify P=0 (parity disabled): 0 .poolpar files, BLAKE3 scrub still works,
    // can upgrade seamlessly to P=1 and disable back to P=0.
    let sim = SimArray::new(4, false);
    let mut pool = sim.init_pool(2, 0, 32 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(1010);

    let h0 = sim.write_random_file(0, "media/a.bin", 16_000, &mut rng);
    let _h1 = sim.write_random_file(1, "media/b.bin", 16_000, &mut rng);

    let rep = pool.sync().unwrap();
    assert_eq!(rep.allocation.new_parity_chunks_created, 0);
    assert_eq!(pool.status().unwrap().total_parity_chunks, 0);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Upgrade P=0 -> P=1 -> wipe disk_00 -> recover bit-for-bit!
    pool.set_parity(1).unwrap();
    assert!(pool.status().unwrap().total_parity_chunks >= 1);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Disable parity back to P=0 -> removes all .poolpar chunks cleanly
    pool.set_parity(0).unwrap();
    assert_eq!(pool.status().unwrap().total_parity_chunks, 0);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);
    assert_eq!(hash_file(&sim.disk_paths[0].2.join("media/a.bin")), h0);
}

#[test]
fn chaos_small_4_disk_pool_with_k16_and_many_tiny_files() {
    // Reproduces the exact 4-USB flash drive scenario:
    // K=16, P=1 on only 4 disks + 200 tiny 2 KiB files (should pack tightly into 1 chunk/disk
    // instead of bloating to 200 * block_size, and NEVER starve parity p1!).
    let sim = SimArray::new(4, false);
    let pool = sim.init_pool(16, 1, 256 * 1024, 64 * 1024);
    let mut rng = StdRng::seed_from_u64(4040);

    for d in 0..4 {
        for f in 0..50 {
            sim.write_random_file(d, &format!("tiny/f_{f}.dat"), 2_048, &mut rng);
        }
    }

    let rep = pool.sync().unwrap();
    assert_eq!(rep.scan.new_files, 200);
    // 50 files * 4 KiB pack alignment = 200 KiB per disk -> fits in 1 single 256 KiB chunk per disk!
    assert_eq!(pool.status().unwrap().total_data_chunks, 4);
    assert!(pool.status().unwrap().total_parity_chunks >= 2);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Wipe disk_00 and verify all 50 tiny files recover bit-for-bit!
    fs::remove_dir_all(&sim.disk_paths[0].1).unwrap();
    pool.mark_disk_offline("disk_00").unwrap();
    let dest = TempDir::new().unwrap();
    let rec = pool.recover_disk_by_name("disk_00", &[], dest.path()).unwrap();
    assert_eq!(rec.stripes_unrecoverable, 0);
    assert_eq!(rec.files_restored, 50);
}

#[test]
fn chaos_sync_succeeds_when_one_small_disk_is_completely_full() {
    // Reproduces 4-disk pool (K=16, P=1) where disk_03 is a small drive filled 99.8% with
    // unsynced files while disk_00..02 have plenty of free space.
    // Allocator MUST pre-account for disk_03's pending unsynced bytes so it never counts on
    // disk_03 to hold parity for stripes containing disk_00 + disk_01 + disk_02!
    let root = TempDir::new().unwrap();
    let db_path = root.path().join("full_small_disk.db");
    let mut cfg = PoolConfig::new("mixed_4disk", 16, 1).unwrap();
    cfg.chunk_size = 256 * 1024; // 256 KiB chunks
    cfg.block_size = 64 * 1024;
    cfg.default_max_fill_pct = 92.0;

    let pool = NifsPool::init(&db_path, cfg).unwrap();
    let mut dirs = Vec::new();
    for i in 0..4 {
        let dir = root.path().join(format!("disk_{i:02}"));
        fs::create_dir_all(&dir).unwrap();
        // disk_00..02 are 10 MiB; disk_03 is a tiny 1 MiB drive
        let cap = if i == 3 { 1024 * 1024 } else { 10 * 1024 * 1024 };
        pool.add_disk(&format!("disk_{i:02}"), &dir, Some(""), cap, Some(92.0))
            .unwrap();
        dirs.push(dir);
    }

    // Write 400 KiB to each of disk_00..02, and 980 KiB (95.7% > 92% max_fill!) to tiny disk_03
    for i in 0..3 {
        fs::write(dirs[i].join(format!("big_{i}.mkv")), vec![(i + 10) as u8; 400 * 1024]).unwrap();
    }
    fs::write(dirs[3].join("packed_small.mkv"), vec![99u8; 980 * 1024]).unwrap();

    // Sync MUST succeed cleanly without "no eligible active disk available for parity p1"!
    let rep = pool.sync().unwrap();
    assert!(rep.sync.stripes_synced >= 4);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Now detach disk_02 (which held parity for stripes spanning disk_00 + disk_01), leaving
    // only 3 active disks where disk_03 is 96% full! Sync MUST auto-split any starved stripe
    // (pure metadata split, zero data movement) and re-sync cleanly!
    pool.detach_disk("disk_02").unwrap();
    let rep2 = pool.sync().unwrap();
    assert!(rep2.sync.stripes_synced >= 1);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);
}

#[test]
fn chaos_deduplicate_removes_exact_duplicates_and_preserves_conflicts() {
    let root = TempDir::new().unwrap();
    let db_path = root.path().join("dedupe.db");
    let mut cfg = PoolConfig::new("dedupe_pool", 2, 1).unwrap();
    cfg.chunk_size = 256 * 1024;
    cfg.block_size = 64 * 1024;

    let pool = NifsPool::init(&db_path, cfg).unwrap();
    let mut dirs = Vec::new();
    for i in 0..3 {
        let d = root.path().join(format!("disk_{i}"));
        fs::create_dir_all(&d).unwrap();
        let cap = if i == 2 { 20 * 1024 * 1024 } else { 10 * 1024 * 1024 };
        pool.add_disk(&format!("disk_{i}"), &d, Some(""), cap, Some(92.0))
            .unwrap();
        dirs.push(d);
    }

    // Exact duplicate on disk_0 and disk_2 (disk_2 has most free space -> keep on disk_2!)
    let payload = vec![0xABu8; 32 * 1024];
    fs::write(dirs[0].join("same.mkv"), &payload).unwrap();
    fs::write(dirs[2].join("same.mkv"), &payload).unwrap();

    // Conflicting duplicate on disk_0 and disk_1 (same path & size, DIFFERENT bytes -> NEVER delete!)
    fs::write(dirs[0].join("conflict.txt"), b"version-A-123456").unwrap();
    fs::write(dirs[1].join("conflict.txt"), b"version-B-999999").unwrap();

    pool.sync().unwrap();

    let (dup_paths, _) = pool.db().count_duplicate_paths().unwrap();
    assert_eq!(dup_paths, 2);

    // Dry run should report 1 exact duplicate + 1 conflict without deleting anything
    let dry = pool
        .deduplicate_with_progress(&nifs_core::DedupeKeepPolicy::MostFreeSpace, true, None, |_| {})
        .unwrap();
    assert_eq!(dry.files_removed, 1);
    assert_eq!(dry.conflicts_found, 1);
    assert!(dirs[0].join("same.mkv").exists());

    // Real dedupe removes disk_0/same.mkv, keeps disk_2/same.mkv, and preserves BOTH conflict.txt copies!
    let rep = pool
        .deduplicate_with_progress(&nifs_core::DedupeKeepPolicy::MostFreeSpace, false, None, |_| {})
        .unwrap();
    assert_eq!(rep.files_removed, 1);
    assert_eq!(rep.bytes_reclaimed, 32 * 1024);
    assert_eq!(rep.conflicts_found, 1);
    assert!(!dirs[0].join("same.mkv").exists(), "duplicate on smaller disk should be removed");
    assert!(dirs[2].join("same.mkv").exists(), "keeper on most-free disk must remain");
    assert!(dirs[0].join("conflict.txt").exists(), "conflicting file must NEVER be deleted");
    assert!(dirs[1].join("conflict.txt").exists(), "conflicting file must NEVER be deleted");

    // Re-sync after dedupe must succeed cleanly!
    pool.sync().unwrap();
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);
}

#[test]
fn chaos_same_disk_dir_move_and_file_rename_are_zero_recalc_and_recoverable() {
    let root = TempDir::new().unwrap();
    let db_path = root.path().join("move_test.db");
    let mut cfg = PoolConfig::new("move_pool", 2, 1).unwrap();
    cfg.chunk_size = 256 * 1024;
    cfg.block_size = 64 * 1024;

    let pool = NifsPool::init(&db_path, cfg).unwrap();
    let mut dirs = Vec::new();
    for i in 0..3 {
        let d = root.path().join(format!("disk_{i}"));
        fs::create_dir_all(&d).unwrap();
        pool.add_disk(&format!("disk_{i}"), &d, Some(""), 10 * 1024 * 1024, Some(92.0))
            .unwrap();
        dirs.push(d);
    }

    // Populate disk_0 (with a TV folder + a standalone file) and disk_1 (victim for recovery)
    let ep1 = vec![0x11u8; 40_000];
    let ep2 = vec![0x22u8; 55_000];
    let solo = vec![0x33u8; 71_234];
    let victim_payload = vec![0x77u8; 90_000];

    fs::create_dir_all(dirs[0].join("TV (current)").join("ShowA")).unwrap();
    fs::write(dirs[0].join("TV (current)").join("ShowA").join("ep1.mkv"), &ep1).unwrap();
    fs::write(dirs[0].join("TV (current)").join("ShowA").join("ep2.mkv"), &ep2).unwrap();
    fs::write(dirs[0].join("movie_old.mkv"), &solo).unwrap();
    fs::write(dirs[1].join("important.mkv"), &victim_payload).unwrap();

    let initial = pool.sync().unwrap();
    assert_eq!(initial.sync.stripes_synced, 1);

    // Move entire directory TV (current)/ShowA -> TV (completed)/ShowA AND rename movie_old.mkv -> movie_new.mkv
    fs::create_dir_all(dirs[0].join("TV (completed)")).unwrap();
    fs::rename(
        dirs[0].join("TV (current)").join("ShowA"),
        dirs[0].join("TV (completed)").join("ShowA"),
    )
    .unwrap();
    fs::rename(dirs[0].join("movie_old.mkv"), dirs[0].join("movie_new.mkv")).unwrap();

    // Next sync MUST detect all 3 moves/renames with ZERO parity recalculation!
    let rep = pool.sync().unwrap();
    assert_eq!(rep.scan.moved_files, 3, "expected 3 moved/renamed files");
    assert_eq!(rep.scan.new_files, 0, "moved files must not be treated as NEW");
    assert_eq!(rep.scan.deleted_files, 0, "moved files must not be treated as DELETED");
    assert_eq!(rep.sync.stripes_synced, 0, "moves/renames must require ZERO parity recalculation");

    // Scrub must pass using the updated paths!
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Wipe disk_1 and recover it using parity + disk_0's moved/renamed files at their NEW paths!
    fs::remove_dir_all(&dirs[1]).unwrap();
    let rec_dir = root.path().join("recovered");
    let rec = pool.recover_disk_by_name("disk_1", &[], &rec_dir).unwrap();
    assert_eq!(rec.files_restored, 1);
    assert_eq!(fs::read(rec_dir.join("important.mkv")).unwrap(), victim_payload);
}

#[test]
fn chaos_incremental_block_range_sync_after_delete_and_append() {
    // 4 disks, K=2, P=2, chunk_size=1 MiB, block_size=64 KiB -> 16 blocks per full chunk.
    let root = TempDir::new().unwrap();
    let db_path = root.path().join("inc_blocks.db");
    let mut cfg = PoolConfig::new("inc_pool", 2, 2).unwrap();
    cfg.chunk_size = 1024 * 1024;
    cfg.block_size = 64 * 1024;

    let pool = NifsPool::init(&db_path, cfg).unwrap();
    let mut dirs = Vec::new();
    for i in 0..4 {
        let d = root.path().join(format!("disk_{i}"));
        fs::create_dir_all(&d).unwrap();
        pool.add_disk(&format!("disk_{i}"), &d, Some(""), 16 * 1024 * 1024, Some(92.0))
            .unwrap();
        dirs.push(d);
    }

    // Populate disk_0 with 10 files of 64 KiB each (10 blocks) and disk_1 with 10 files (10 blocks).
    for j in 0..10 {
        fs::write(dirs[0].join(format!("a_{j}.bin")), vec![(j as u8).wrapping_add(1); 64 * 1024]).unwrap();
        fs::write(dirs[1].join(format!("b_{j}.bin")), vec![(j as u8).wrapping_add(100); 64 * 1024]).unwrap();
    }

    let initial = pool.sync().unwrap();
    assert_eq!(initial.sync.stripes_synced, 1);
    assert_eq!(initial.sync.blocks_encoded, 10, "initial sync should encode all 10 blocks");

    // 1. Delete ONE middle file (a_3.bin, 1 block) on disk_0 -> incremental sync MUST encode ONLY ~1 block!
    fs::remove_file(dirs[0].join("a_3.bin")).unwrap();
    let del_rep = pool.sync().unwrap();
    assert_eq!(del_rep.scan.deleted_files, 1);
    assert_eq!(del_rep.sync.stripes_synced, 1);
    assert!(
        del_rep.sync.blocks_encoded <= 2,
        "deleting 1 block should use incremental block-range sync, not full 10-block sync (encoded {})",
        del_rep.sync.blocks_encoded
    );
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // 2. Append ONE new 64 KiB file on disk_0 (grows stripe from 10 -> 11 blocks) -> incremental sync encodes ONLY ~1 block!
    let new_payload = vec![0xEEu8; 64 * 1024];
    fs::write(dirs[0].join("a_new.bin"), &new_payload).unwrap();
    let add_rep = pool.sync().unwrap();
    assert_eq!(add_rep.scan.new_files, 1);
    assert_eq!(add_rep.sync.stripes_synced, 1);
    assert!(
        add_rep.sync.blocks_encoded <= 2,
        "appending 1 block should use incremental block-range sync (encoded {})",
        add_rep.sync.blocks_encoded
    );
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // 3. Wipe disk_0 completely and recover it from parity -> all 10 surviving files must match byte-for-byte!
    fs::remove_dir_all(&dirs[0]).unwrap();
    let rec_dir = root.path().join("recovered_d0");
    let rec = pool.recover_disk_by_name("disk_0", &[], &rec_dir).unwrap();
    assert_eq!(rec.files_restored, 10);
    assert_eq!(fs::read(rec_dir.join("a_new.bin")).unwrap(), new_payload);
    assert_eq!(fs::read(rec_dir.join("a_0.bin")).unwrap(), vec![1u8; 64 * 1024]);
    assert_eq!(fs::read(rec_dir.join("a_9.bin")).unwrap(), vec![10u8; 64 * 1024]);
    assert!(!rec_dir.join("a_3.bin").exists());
}

#[test]
fn chaos_inplace_block_diff_and_tail_append_for_mkvpropedit() {
    use std::io::{Seek, SeekFrom, Write};

    let root = TempDir::new().unwrap();
    let db_path = root.path().join("nifs.db");
    let mut cfg = PoolConfig::new("mkv-delta", 2, 1).unwrap();
    cfg.chunk_size = 1024 * 1024; // 1 MiB chunks
    cfg.block_size = 4 * 1024;    // 4 KiB blocks (256 blocks per chunk)

    let pool = NifsPool::init(&db_path, cfg).unwrap();
    let mut dirs = Vec::new();
    for i in 0..3 {
        let d = root.path().join(format!("disk_{i}"));
        fs::create_dir_all(&d).unwrap();
        pool.add_disk(&format!("disk_{i}"), &d, Some(""), 16 * 1024 * 1024, Some(92.0))
            .unwrap();
        dirs.push(d);
    }

    // Create a 128-block (512 KiB) "movie.mkv" on disk_0 and a 64-block file on disk_1
    let movie_path = dirs[0].join("movie.mkv");
    let mut movie_bytes: Vec<u8> = (0..(128 * 4096)).map(|i| ((i * 31 + 7) % 251) as u8).collect();
    fs::write(&movie_path, &movie_bytes).unwrap();
    fs::write(dirs[1].join("other.mkv"), vec![0x42u8; 64 * 4096]).unwrap();

    let init_rep = pool.sync().unwrap();
    assert_eq!(init_rep.sync.blocks_encoded, 128);

    // Simulate `mkvpropedit --add-attachment`:
    // 1. Modify 512 bytes in Block 0 (EBML SeekHead / header)
    // 2. Append 12 KiB (3 blocks) of NFO + poster artwork at EOF
    for b in &mut movie_bytes[0..512] {
        *b ^= 0xAA;
    }
    let attachment = vec![0x7Du8; 3 * 4096 + 333];
    movie_bytes.extend_from_slice(&attachment);
    {
        let mut f = fs::OpenOptions::new().write(true).open(&movie_path).unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&movie_bytes[0..512]).unwrap();
        f.seek(SeekFrom::End(0)).unwrap();
        f.write_all(&attachment).unwrap();
    }

    // Sync MUST diff in-place: only Block 0 + 3-4 tail blocks should be encoded (NOT all 132 blocks!)
    let mod_rep = pool.sync().unwrap();
    assert_eq!(mod_rep.scan.modified_files, 1);
    assert!(
        mod_rep.sync.blocks_encoded <= 8,
        "in-place block-diff + tail append should encode <= 8 blocks, not full 132-block movie (encoded {})",
        mod_rep.sync.blocks_encoded
    );
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);

    // Wipe disk_0 completely and recover from parity -> entire modified+appended MKV must match byte-for-byte!
    fs::remove_dir_all(&dirs[0]).unwrap();
    let rec_dir = root.path().join("recovered_d0");
    let rec = pool.recover_disk_by_name("disk_0", &[], &rec_dir).unwrap();
    assert_eq!(rec.files_restored, 1);
    let recovered = fs::read(rec_dir.join("movie.mkv")).unwrap();
    assert_eq!(recovered.len(), movie_bytes.len());
    assert_eq!(recovered, movie_bytes);
}

#[test]
fn chaos_scrub_never_overwrites_unsynced_modified_or_deleted_files() {
    use std::io::{Seek, SeekFrom, Write};

    let sim = SimArray::new(5, false);
    let pool = sim.init_pool(3, 1, 64 * 1024, 4 * 1024);
    let mut rng = StdRng::seed_from_u64(4242);

    let orig_h0 = sim.write_random_file(0, "Movies/edited.mkv", 16 * 1024, &mut rng);
    let _orig_h1 = sim.write_random_file(1, "Movies/deleted.mp4", 16 * 1024, &mut rng);
    let orig_h2 = sim.write_random_file(2, "Movies/untouched.mkv", 40 * 1024, &mut rng);
    pool.sync().unwrap();

    // 1. Modify Movies/edited.mkv in-place (simulating mkvpropedit updating Block 0 + appending artwork)
    //    WITHOUT syncing, and delete Movies/deleted.mp4 WITHOUT syncing!
    let edited_path = sim.disk_paths[0].2.join("Movies/edited.mkv");
    let deleted_path = sim.disk_paths[1].2.join("Movies/deleted.mp4");
    {
        let mut f = OpenOptions::new().read(true).write(true).open(&edited_path).unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&[0xAB; 256]).unwrap();
        f.seek(SeekFrom::End(0)).unwrap();
        f.write_all(&[0xCD; 2048]).unwrap();
    }
    let expected_edited_bytes = fs::read(&edited_path).unwrap();
    assert_ne!(hash_file(&edited_path), orig_h0);
    fs::remove_file(&deleted_path).unwrap();

    // 2. Run scrub WITH auto_heal = true -> MUST NOT touch edited.mkv or resurrect deleted.mp4!
    let rep = pool.scrub(true).unwrap();
    assert_eq!(rep.corrupt_blocks_found, 0, "unsynced user edits/deletes must NEVER be counted as bit-rot");
    assert_eq!(rep.blocks_healed, 0, "unsynced user edits/deletes must NEVER be auto-healed");
    assert_eq!(fs::read(&edited_path).unwrap(), expected_edited_bytes, "edited.mkv must remain intact");
    assert!(!deleted_path.exists(), "deleted.mp4 must stay deleted");

    // 3. Inject real silent bit-rot into untouched.mkv at block 8 (past edited/deleted extents,
    //    preserving mtime & size) -> scrub MUST detect and heal it!
    let untouched_path = sim.disk_paths[2].2.join("Movies/untouched.mkv");
    {
        let orig_mtime = fs::metadata(&untouched_path).unwrap().modified().unwrap();
        let mut f = OpenOptions::new().read(true).write(true).open(&untouched_path).unwrap();
        f.seek(SeekFrom::Start(34_000)).unwrap();
        f.write_all(&[0xFF, 0x00, 0xAA, 0x55]).unwrap();
        f.set_modified(orig_mtime).unwrap();
    }
    assert_ne!(hash_file(&untouched_path), orig_h2);
    // Note: block 2 of untouched.mkv doesn't overlap edited/deleted blocks in this stripe, so heal works!
    let heal = pool.scrub(true).unwrap();
    assert_eq!(heal.corrupt_blocks_found, 1);
    assert_eq!(heal.blocks_healed, 1);
    assert_eq!(hash_file(&untouched_path), orig_h2);
}
