use std::collections::HashMap;
use std::fs;
use std::io;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

use nifs_core::{DiskRecord, PoolConfig, NifsPool, PARITY_DIR_NAME};
use nifs_vfs::{DirtyJournal, DirtyOp, FsSpace, PlacementPolicy, PoolVfs, VolumeConfig};

fn setup_sim_pool(num_disks: usize, drivepool_layout: bool) -> (TempDir, NifsPool, Vec<DiskRecord>) {
    let root = TempDir::new().unwrap();
    let db_path = root.path().join("nifs.db");
    let mut cfg = PoolConfig::new("vfs-test", 2, 1).unwrap();
    cfg.chunk_size = 32 * 1024;
    cfg.block_size = 4 * 1024;
    let pool = NifsPool::init(&db_path, cfg).unwrap();

    for i in 0..num_disks {
        let name = format!("disk_{i}");
        let mount = root.path().join(&name);
        let data_root = if drivepool_layout {
            mount.join(format!("PoolPart.guid-{i}"))
        } else {
            mount.clone()
        };
        fs::create_dir_all(&data_root).unwrap();
        pool.add_disk(&name, &mount, None, 0, None).unwrap();
    }

    let disks = pool.db().list_disks().unwrap();
    (root, pool, disks)
}

#[test]
fn vfs_merged_drivepool_view_and_exclusion_hiding() {
    let (_root, pool, disks) = setup_sim_pool(3, true);

    // Put files on different disks under the same virtual directory "Movies"
    fs::create_dir_all(disks[0].data_root_abs().join("Movies")).unwrap();
    fs::create_dir_all(disks[1].data_root_abs().join("Movies")).unwrap();
    fs::write(disks[0].data_root_abs().join("Movies/Alien.mkv"), b"alien-bytes").unwrap();
    fs::write(disks[1].data_root_abs().join("Movies/Dune.mkv"), b"dune-bytes").unwrap();

    // Put internal parity & snapraid files that MUST be hidden from VFS
    fs::create_dir_all(disks[0].data_root_abs().join(PARITY_DIR_NAME)).unwrap();
    fs::write(disks[0].data_root_abs().join("snapraid.content"), b"secret").unwrap();

    // Put a non-pooled file OUTSIDE PoolPart on disk_0 -> must also be invisible to VFS
    fs::write(disks[0].mount_path.join("personal_outside_pool.txt"), b"outside").unwrap();

    let vfs = PoolVfs::new(
        VolumeConfig::whole_pool("default", false),
        disks,
        pool.config().excludes.clone(),
        Arc::new(DirtyJournal::new()),
    );

    let top = vfs.read_dir("/").unwrap();
    let top_names: Vec<&str> = top.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(top_names, vec!["Movies"]);

    let movies = vfs.read_dir("/Movies").unwrap();
    let movie_names: Vec<&str> = movies.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(movie_names, vec!["Alien.mkv", "Dune.mkv"]);

    assert_eq!(vfs.read_file("/Movies/Alien.mkv").unwrap(), b"alien-bytes");
    assert_eq!(vfs.read_file("/Movies/Dune.mkv").unwrap(), b"dune-bytes");
}

#[test]
fn vfs_shared_disk_live_free_space_and_placement() {
    let (_root, pool, disks) = setup_sim_pool(3, true);

    // Simulate live OS free space where disk_0 had 1 TB of external non-pool data dropped on it,
    // leaving disk_1 with the most free space.
    let space_map = Arc::new(Mutex::new(HashMap::from([
        (
            disks[0].disk_id,
            FsSpace {
                total_bytes: 10_000_000,
                free_bytes: 1_000_000, // 90% full (only 1 MB free)
                available_bytes: 1_000_000,
            },
        ),
        (
            disks[1].disk_id,
            FsSpace {
                total_bytes: 10_000_000,
                free_bytes: 6_000_000, // 40% full (6 MB free -> winner!)
                available_bytes: 6_000_000,
            },
        ),
        (
            disks[2].disk_id,
            FsSpace {
                total_bytes: 10_000_000,
                free_bytes: 3_000_000, // 70% full (3 MB free)
                available_bytes: 3_000_000,
            },
        ),
    ])));

    let sm_clone = Arc::clone(&space_map);
    let provider = Arc::new(move |d: &DiskRecord| {
        Ok(*sm_clone.lock().unwrap().get(&d.disk_id).unwrap())
    });

    let vfs = PoolVfs::new(
        VolumeConfig::whole_pool("default", false),
        disks.clone(),
        pool.config().excludes.clone(),
        Arc::new(DirtyJournal::new()),
    )
    .with_space_provider(provider);

    // Pool stat reflects sum of live free space (1 + 6 + 3 = 10 MB free out of 30 MB total)
    let st = vfs.stat_volume().unwrap();
    assert_eq!(st.total_bytes, 30_000_000);
    assert_eq!(st.free_bytes, 10_000_000);

    // Writing a new file routes to disk_1 (most free space!)
    let chosen = vfs.write_file("/TV/Show/ep1.mkv", b"episode-1-data").unwrap();
    assert_eq!(chosen, disks[1].disk_id);

    // Now simulate an external non-pool write reducing disk_1's free space to 500 KB!
    space_map.lock().unwrap().get_mut(&disks[1].disk_id).unwrap().available_bytes = 500_000;
    space_map.lock().unwrap().get_mut(&disks[1].disk_id).unwrap().free_bytes = 500_000;

    // Pool free space immediately drops by 5.5 MB, and next write routes to disk_2!
    let st2 = vfs.stat_volume().unwrap();
    assert_eq!(st2.free_bytes, 4_500_000);
    let chosen2 = vfs.write_file("/TV/Show/ep2.mkv", b"episode-2-data").unwrap();
    assert_eq!(chosen2, disks[2].disk_id);
}

#[test]
fn vfs_multi_volume_quotas_and_isolation() {
    let (_root, pool, disks) = setup_sim_pool(3, false);

    let journal = Arc::new(DirtyJournal::new());
    let vol_media = VolumeConfig {
        name: "media".into(),
        subdir_prefix: "_volumes/media".into(),
        quota_bytes: Some(1_000),
        read_only: false,
        placement: PlacementPolicy::MostFreeSpace,
        allowed_disks: None,
        custom_map: None,
    };
    let vol_backups = VolumeConfig {
        name: "backups".into(),
        subdir_prefix: "_volumes/backups".into(),
        quota_bytes: Some(500),
        read_only: false,
        placement: PlacementPolicy::MostFreeSpace,
        allowed_disks: None,
        custom_map: None,
    };

    let vfs_media = PoolVfs::new(vol_media, disks.clone(), pool.config().excludes.clone(), Arc::clone(&journal));
    let vfs_backups = PoolVfs::new(vol_backups, disks, pool.config().excludes.clone(), Arc::clone(&journal));

    // Write 400 bytes to backups (within 500-byte quota) -> OK
    vfs_backups.write_file("/daily.tar", &vec![1u8; 400]).unwrap();
    // Write another 200 bytes to backups (400 + 200 > 500) -> rejected by quota!
    assert!(vfs_backups.write_file("/overflow.tar", &vec![2u8; 200]).is_err());

    // Media volume is isolated and has its own 1000-byte quota -> 800-byte write succeeds!
    vfs_media.write_file("/movie.mkv", &vec![3u8; 800]).unwrap();
    assert_eq!(vfs_media.read_dir("/").unwrap().len(), 1);
    assert_eq!(vfs_backups.read_dir("/").unwrap().len(), 1);

    let b_stat = vfs_backups.stat_volume().unwrap();
    assert_eq!(b_stat.total_bytes, 500);
    assert_eq!(b_stat.used_bytes, 400);
    assert_eq!(b_stat.free_bytes, 100);
}

#[test]
fn vfs_read_only_dry_run_and_same_disk_rename_with_parity_sync() {
    let (_root, pool, disks) = setup_sim_pool(4, true);
    let journal = Arc::new(DirtyJournal::new());

    // Read-only mount rejects writes/renames/deletes
    let ro_vfs = PoolVfs::new(
        VolumeConfig::whole_pool("dry-run", true),
        disks.clone(),
        pool.config().excludes.clone(),
        Arc::clone(&journal),
    );
    let err = ro_vfs.write_file("/test.txt", b"nope").unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

    // Read-write mount: Sonarr-style write -> instant same-disk rename -> real-time journal -> NifsPool parity sync!
    let rw_vfs = PoolVfs::new(
        VolumeConfig::whole_pool("prod", false),
        disks.clone(),
        pool.config().excludes.clone(),
        Arc::clone(&journal),
    );

    let disk_id = rw_vfs.write_file("/Downloads/ep01.mkv", b"hello-sonarr-media-bytes").unwrap();
    rw_vfs.rename("/Downloads/ep01.mkv", "/TV/MyShow/S01E01.mkv").unwrap();

    // Renamed file stayed on the EXACT SAME physical disk (O(1) rename, zero bytes copied!)
    let st = rw_vfs.stat("/TV/MyShow/S01E01.mkv").unwrap();
    assert_eq!(st.disk_id, disk_id);
    assert_eq!(rw_vfs.read_file("/TV/MyShow/S01E01.mkv").unwrap(), b"hello-sonarr-media-bytes");

    // DirtyJournal captured Create + Rename in real time
    let events = journal.drain();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].op, DirtyOp::Create);
    assert!(matches!(events[1].op, DirtyOp::Rename { .. }));

    // Hand off to NIFS parity engine -> sync + scrub passes 100% clean!
    let sync_rep = pool.sync().unwrap();
    assert_eq!(sync_rep.scan.new_files, 1);
    assert_eq!(pool.scrub(false).unwrap().corrupt_blocks_found, 0);
}

#[test]
fn vfs_background_worker_ignores_reads_and_syncs_after_write_quiet_window() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use nifs_core::SchedulerConfig;
    use nifs_vfs::BackgroundWorker;

    let (root, pool, disks) = setup_sim_pool(4, true);
    let db_path = root.path().join("nifs.db");
    let journal = Arc::new(DirtyJournal::new());
    let vfs = PoolVfs::new(
        VolumeConfig::whole_pool("prod", false),
        disks,
        pool.config().excludes.clone(),
        Arc::clone(&journal),
    );

    // Pre-seed one file and sync it cleanly before starting background worker
    vfs.write_file("/Movies/Existing.mkv", b"existing-movie-stream").unwrap();
    let _ = journal.drain();
    pool.sync().unwrap();

    // Start worker with 150ms write-quiet window and 10s scrub interval
    let scfg = SchedulerConfig {
        write_quiet_window: Duration::from_millis(150),
        max_sync_delay: Duration::from_secs(60),
        scrub_interval: Duration::from_secs(60),
        scrub_percent: 100.0,
    };
    let mut worker = BackgroundWorker::spawn(
        db_path,
        Arc::clone(&journal),
        scfg,
        Duration::from_millis(20),
        false,
    );

    // 1. Continuous READ activity (simulating Plex streaming) with NO new writes -> 0 syncs!
    for _ in 0..10 {
        let _ = vfs.read_file("/Movies/Existing.mkv").unwrap();
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(worker.stats().syncs_completed.load(Ordering::SeqCst), 0);

    // 2. Write a new file (simulating Sonarr import) -> triggers auto-sync after 150ms quiet!
    vfs.write_file("/TV/Show/S01E01.mkv", b"new-episode-bytes").unwrap();
    for _ in 0..40 {
        if worker.stats().syncs_completed.load(Ordering::SeqCst) >= 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(worker.stats().syncs_completed.load(Ordering::SeqCst), 1);

    // 3. Another write batch -> triggers second auto-sync cleanly!
    vfs.write_file("/TV/Show/S01E02.mkv", b"second-episode-bytes").unwrap();
    for _ in 0..40 {
        if worker.stats().syncs_completed.load(Ordering::SeqCst) >= 2 {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(worker.stats().syncs_completed.load(Ordering::SeqCst), 2);

    worker.stop_and_join();

    // Verify all 3 files are parity-protected and scrub 100% clean!
    let scrub = pool.scrub(false).unwrap();
    assert_eq!(scrub.corrupt_blocks_found, 0);
    assert!(scrub.blocks_verified > 0);
}

#[test]
fn vfs_parity_reserve_protects_small_disk_and_subtracts_from_stat_volume() {
    let (_root, pool, disks) = setup_sim_pool(2, false);

    // Disk 0 is a small 8 MB drive already 5.6 MB full; at K=3, P=1 (25% parity share) and 92%
    // max fill (7.36 MB ceiling), ~2 MB must stay reserved for parity -> data ceiling is ~5.36 MB,
    // so Disk 0 MUST reject new data writes even under Round-Robin!
    let space_map = HashMap::from([
        (
            disks[0].disk_id,
            FsSpace {
                total_bytes: 8_000_000,
                free_bytes: 2_400_000, // 5.6 MB used -> inside parity reserve!
                available_bytes: 2_400_000,
            },
        ),
        (
            disks[1].disk_id,
            FsSpace {
                total_bytes: 100_000_000,
                free_bytes: 90_000_000,
                available_bytes: 90_000_000,
            },
        ),
    ]);
    let provider = Arc::new(move |d: &DiskRecord| Ok(*space_map.get(&d.disk_id).unwrap()));

    let mut vcfg = VolumeConfig::whole_pool("default", false);
    vcfg.placement = PlacementPolicy::RoundRobin;

    let vfs = PoolVfs::new(
        vcfg,
        disks.clone(),
        pool.config().excludes.clone(),
        Arc::new(DirtyJournal::new()),
    )
    .with_space_provider(provider)
    .with_parity_reserve(3, 1, 256 * 1024, HashMap::new());

    // Round-Robin MUST skip Disk 0 (which is at its parity-reserve floor) and write to Disk 1!
    for i in 0..4 {
        let chosen = vfs
            .write_file(&format!("/test_{i}.bin"), &vec![7u8; 4096])
            .unwrap();
        assert_eq!(chosen, disks[1].disk_id);
    }

    // stat_volume() must subtract parity reserve (not report raw 92.4 MB free!)
    let st = vfs.stat_volume().unwrap();
    assert!(st.free_bytes < 70_000_000, "free_bytes should exclude parity reserve, got {}", st.free_bytes);

    // Even when create_empty_file_with_hint is called with expected_bytes = 0 (unknown size at
    // WinFsp create() time), Round-Robin MUST STILL skip Disk 0 because its data headroom is 0!
    for i in 0..4 {
        let (did, _) = vfs
            .create_empty_file_with_hint(&format!("/zero_hint_{i}.mkv"), 0)
            .unwrap();
        assert_eq!(did, disks[1].disk_id, "full disk must never be picked even for 0-byte create");
    }
}

#[test]
fn vfs_custom_volume_map_includes_and_excludes() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("nifs.db");
    let pool = NifsPool::init(&db_path, PoolConfig::new("custom-map", 2, 1).unwrap()).unwrap();

    let d0 = tmp.path().join("disk0");
    let d1 = tmp.path().join("disk1");
    fs::create_dir_all(d0.join("Media/TV Shows/Breaking Bad")).unwrap();
    fs::create_dir_all(d0.join("Media/TV Shows/Red Shoe Diaries/Season 1")).unwrap();
    fs::create_dir_all(d1.join("Backups/2026/Photos")).unwrap();
    fs::write(d0.join("Media/TV Shows/Breaking Bad/s01e01.mkv"), b"bb").unwrap();
    fs::write(d0.join("Media/TV Shows/Red Shoe Diaries/Season 1/ep1.mkv"), b"secret").unwrap();
    fs::write(d1.join("Backups/2026/Photos/beach.jpg"), b"img").unwrap();

    pool.add_disk("d0", &d0, Some(""), 10_000_000, None).unwrap();
    pool.add_disk("d1", &d1, Some(""), 10_000_000, None).unwrap();

    let map = nifs_vfs::CustomVolumeMap::parse(
        "
        # Comment line
        TV = Media/TV Shows
        Backups/2026/Photos
        !Media/TV Shows/Red Shoe Diaries
        ",
    )
    .unwrap();

    let mut vcfg = VolumeConfig::whole_pool("custom", false);
    vcfg.custom_map = Some(map);

    let vfs = PoolVfs::new(
        vcfg,
        pool.db().list_disks().unwrap(),
        pool.config().excludes.clone(),
        Arc::new(DirtyJournal::new()),
    );

    // Virtual root exposes only the 2 included aliases: TV and Photos
    let root_names: Vec<String> = vfs.read_dir("/").unwrap().into_iter().map(|e| e.name).collect();
    assert_eq!(root_names, vec!["TV", "Photos"]);

    // TV lists Breaking Bad, while Red Shoe Diaries is hidden
    let tv_names: Vec<String> = vfs.read_dir("/TV").unwrap().into_iter().map(|e| e.name).collect();
    assert_eq!(tv_names, vec!["Breaking Bad"]);
    assert!(vfs.stat("/TV/Red Shoe Diaries").is_err());
    assert!(vfs.stat("/TV/Red Shoe Diaries/Season 1/ep1.mkv").is_err());

    // Included files read cleanly through their custom virtual paths
    assert_eq!(vfs.read_file("/TV/Breaking Bad/s01e01.mkv").unwrap(), b"bb");
    assert_eq!(vfs.read_file("/Photos/beach.jpg").unwrap(), b"img");
}

#[test]
fn vfs_max_fill_pct_is_soft_tier1_with_emergency_tier2_overflow() {
    let (_root, pool, disks) = setup_sim_pool(2, false);

    // Both disks are 100 MB (max_fill_pct = 92%). Start with Disk 0 at 95% (above cap)
    // and Disk 1 at 50% (below cap).
    let spaces = Arc::new(std::sync::Mutex::new(HashMap::from([
        (disks[0].disk_id, FsSpace { total_bytes: 100_000_000, free_bytes: 5_000_000, available_bytes: 5_000_000 }),
        (disks[1].disk_id, FsSpace { total_bytes: 100_000_000, free_bytes: 50_000_000, available_bytes: 50_000_000 }),
    ])));
    let spaces_c = Arc::clone(&spaces);
    let provider: nifs_vfs::SpaceProvider = Arc::new(move |d| {
        Ok(*spaces_c.lock().unwrap().get(&d.disk_id).unwrap())
    });

    let mut vcfg = VolumeConfig::whole_pool("default", false);
    vcfg.placement = PlacementPolicy::RoundRobin;
    let vfs = PoolVfs::new(
        vcfg,
        disks.clone(),
        pool.config().excludes.clone(),
        Arc::new(DirtyJournal::new()),
    )
    .with_space_provider(provider);

    // 1. stat_volume() reports ALL writable space including Disk 0's 5 MB emergency reserve (55 MB total)
    assert_eq!(vfs.stat_volume().unwrap().free_bytes, 55_000_000);

    // 2. While Disk 1 is below 92%, Round-Robin MUST avoid Disk 0 (at 95%) completely
    for i in 0..4 {
        let chosen = vfs.write_file(&format!("/t1_{i}.bin"), b"data").unwrap();
        assert_eq!(chosen, disks[1].disk_id, "Tier 1 disk must be preferred over >92% disk");
    }

    // 3. Once BOTH disks are at 95% (above max_fill_pct), Tier 2 emergency overflow allows writes!
    spaces.lock().unwrap().insert(
        disks[1].disk_id,
        FsSpace { total_bytes: 100_000_000, free_bytes: 5_000_000, available_bytes: 5_000_000 },
    );
    assert_eq!(vfs.stat_volume().unwrap().free_bytes, 10_000_000);
    let chosen_overflow = vfs.write_file("/emergency.bin", b"emergency-data").unwrap();
    assert!(chosen_overflow == disks[0].disk_id || chosen_overflow == disks[1].disk_id);
}

#[test]
fn vfs_chunk_batch_sticks_to_one_disk_until_chunk_full_then_rotates() {
    let (_root, pool, disks) = setup_sim_pool(3, false);

    // Three nearly-tied drives: disk_0 (100 MB), disk_1 (99.5 MB), disk_2 (99 MB)
    let spaces = Arc::new(std::sync::Mutex::new(HashMap::from([
        (disks[0].disk_id, FsSpace { total_bytes: 200_000_000, free_bytes: 100_000_000, available_bytes: 100_000_000 }),
        (disks[1].disk_id, FsSpace { total_bytes: 200_000_000, free_bytes: 99_500_000, available_bytes: 99_500_000 }),
        (disks[2].disk_id, FsSpace { total_bytes: 200_000_000, free_bytes: 99_000_000, available_bytes: 99_000_000 }),
    ])));
    let spaces_c = Arc::clone(&spaces);
    let provider: nifs_vfs::SpaceProvider = Arc::new(move |d| {
        Ok(*spaces_c.lock().unwrap().get(&d.disk_id).unwrap())
    });

    let mut vcfg = VolumeConfig::whole_pool("default", false);
    vcfg.placement = PlacementPolicy::ChunkBatch;
    let vfs = PoolVfs::new(
        vcfg,
        disks.clone(),
        pool.config().excludes.clone(),
        Arc::new(DirtyJournal::new()),
    )
    .with_space_provider(provider)
    .with_chunk_batch_size(10_000); // 10 KB chunk batch for fast test

    // First 2 writes (4 KB + 4 KB = 8 KB < 10 KB) MUST stay on disk_0 even if disk_0's free space
    // drops below disk_1's free space!
    let d1 = vfs.write_file("/f1.bin", &vec![1u8; 4_000]).unwrap();
    assert_eq!(d1, disks[0].disk_id);
    {
        let mut s = spaces.lock().unwrap();
        let sp0 = s.get_mut(&disks[0].disk_id).unwrap();
        sp0.free_bytes = 90_000_000;
        sp0.available_bytes = 90_000_000;
    }

    let d2 = vfs.write_file("/f2.bin", &vec![2u8; 4_000]).unwrap();
    assert_eq!(d2, disks[0].disk_id, "must stay on disk_0 while batch < chunk_size");

    // Third write (4 KB) still lands on disk_0 (8 KB < 10 KB at pick time) and pushes batch to 12 KB >= 10 KB
    let d3 = vfs.write_file("/f3.bin", &vec![3u8; 4_000]).unwrap();
    assert_eq!(d3, disks[0].disk_id);

    // Fourth write: chunk batch on disk_0 is now full (>= 10 KB), so it rotates to disk_1 (most free)!
    let d4 = vfs.write_file("/f4.bin", &vec![4u8; 4_000]).unwrap();
    assert_eq!(d4, disks[1].disk_id, "should rotate to next most-free disk after chunk batch fills");
}

#[test]
fn vfs_remove_dir_deletes_across_all_pool_disks() {
    let (_root, pool, disks) = setup_sim_pool(3, false);

    // Create `$RECYCLE.BIN` on all 3 underlying pool disks
    for d in &disks {
        fs::create_dir_all(d.data_root_abs().join("$RECYCLE.BIN")).unwrap();
    }

    let vfs = PoolVfs::new(
        VolumeConfig::whole_pool("default", false),
        disks.clone(),
        pool.config().excludes.clone(),
        Arc::new(DirtyJournal::new()),
    );
    assert_eq!(vfs.existing_dir_paths("/$RECYCLE.BIN").len(), 3);
    // `$RECYCLE.BIN` MUST be visible in VFS read_dir("/") even though it is in PoolConfig::excludes!
    let root_entries = vfs.read_dir("/").unwrap();
    assert!(
        root_entries.iter().any(|e| e.name.eq_ignore_ascii_case("$RECYCLE.BIN")),
        "$RECYCLE.BIN must be visible in VFS root so Windows Recycle Bin can enumerate trashed files"
    );

    vfs.remove_dir("/$RECYCLE.BIN").unwrap();
    assert!(vfs.existing_dir_paths("/$RECYCLE.BIN").is_empty());
    for d in &disks {
        assert!(!d.data_root_abs().join("$RECYCLE.BIN").exists());
    }
}
