use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use nifs_core::{
    poll_smartctl, IdleScheduler, PoolConfig, ScheduledAction, SchedulerConfig, SmartHealth,
    NifsPool,
};
use nifs_vfs::{DirtyJournal, PoolVfs, VolumeConfig};

#[derive(Parser)]
#[command(name = "nifs", version, about = "NIFS distributed chunk parity & disk pooling CLI")]
struct Cli {
    /// Path to the NIFS SQLite metadata database
    #[arg(long, default_value = "nifs.db", global = true)]
    db: PathBuf,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Initialize a new NIFS database
    Init {
        #[arg(long, default_value = "default")]
        name: String,
        /// Data chunks per stripe (K)
        #[arg(short = 'k', long, default_value_t = 16)]
        data_shards: usize,
        /// Parity chunks per stripe (P)
        #[arg(short = 'p', long, default_value_t = 2)]
        parity_shards: usize,
        /// Chunk size in MiB (default: 32768 = 32 GiB)
        #[arg(long, default_value_t = 32768)]
        chunk_mib: u64,
        /// Hash/alignment block size in KiB (default: 1024 = 1 MiB)
        #[arg(long, default_value_t = 1024)]
        block_kib: u64,
    },
    /// Add a physical disk (auto-detects DrivePool PoolPart.* folders)
    AddDisk {
        /// Friendly unique name for this disk (e.g. Disk1)
        name: String,
        /// Mount path (e.g. C:\array\Disk1 or /mnt/disk1)
        mount_path: PathBuf,
        /// Optional explicit relative data root (omit to auto-detect PoolPart.*)
        #[arg(long)]
        data_root: Option<String>,
        /// Disk capacity in GiB (0 = auto/unbounded)
        #[arg(long, default_value_t = 0)]
        capacity_gib: u64,
    },
    /// Show pool summary, disks, and stripe counts
    Status,
    /// Scan for file changes, allocate chunks/stripes, and sync .poolpar parity
    Sync,
    /// Expand global parity redundancy (e.g. P=1 -> P=2 -> P=3)
    ExpandParity {
        /// New target parity level (P)
        new_p: usize,
    },
    /// Verify BLAKE3 block checksums across clean stripes (full or rolling partial)
    Scrub {
        /// Automatically repair corrupt blocks from parity
        #[arg(long)]
        heal: bool,
        /// Rolling scrub: scrub only N oldest-scrubbed stripes
        #[arg(long)]
        max_stripes: Option<usize>,
        /// Rolling scrub: scrub oldest P% of stripes (e.g. --percent 2.0)
        #[arg(long)]
        percent: Option<f64>,
    },
    /// Recover all data files and parity chunks of a failed disk into a destination directory
    Recover {
        /// Name of the failed disk to reconstruct
        disk_name: String,
        /// Destination directory to write recovered files
        dest_dir: PathBuf,
        /// Additional simultaneously offline disk names (if >1 disk failed)
        #[arg(long = "offline")]
        extra_offline: Vec<String>,
    },
    /// Move a single chunk (data or .poolpar) to another disk with zero parity recalc
    MoveChunk {
        chunk_id: i64,
        target_disk: String,
    },
    /// Safely evacuate all data & parity chunks off a disk (zero parity recalc) and retire it
    Drain {
        /// Name of the disk to evacuate and retire
        disk_name: String,
    },
    /// Automatically rebalance chunks across active disks with zero parity recalc
    Rebalance {
        /// Maximum number of chunk moves to perform in this pass
        #[arg(long, default_value_t = 50)]
        max_moves: usize,
        /// Stop once fullest-vs-emptiest spread is within this percentage
        #[arg(long, default_value_t = 5.0)]
        target_spread: f64,
    },
    /// Query SMART health for a physical device via smartctl --json
    Smart {
        /// OS device path (e.g. /dev/sda or /dev/pd0)
        device: String,
        /// Optional pool disk name to auto-drain if SMART health is CRITICAL
        #[arg(long)]
        auto_drain_disk: Option<String>,
    },
    /// Run background idle-aware auto-sync and rolling scrub daemon loop
    Daemon {
        /// Seconds between lightweight change scans
        #[arg(long, default_value_t = 60)]
        poll_secs: u64,
        /// Required quiet/idle seconds before auto-sync triggers
        #[arg(long, default_value_t = 300)]
        idle_secs: u64,
        /// Percentage of pool to scrub per daily rolling scrub
        #[arg(long, default_value_t = 2.0)]
        scrub_percent: f64,
    },
    /// Manage Virtual Volumes (multi-drive splits & quotas on a shared pool)
    Volume {
        #[command(subcommand)]
        action: VolumeCommands,
    },
    /// Inspect merged virtual directory listing through PoolVfs
    VfsLs {
        /// Optional named volume (defaults to whole-pool root)
        #[arg(long)]
        volume: Option<String>,
        /// Virtual path inside the volume (default: "/")
        #[arg(default_value = "/")]
        path: String,
    },
    /// Show live OS aggregated free space and quota for a Virtual Volume
    VfsStat {
        /// Optional named volume (defaults to whole-pool root)
        #[arg(long)]
        volume: Option<String>,
    },
    /// Mount a Virtual Volume to a Windows drive letter (e.g. Y: or Z:) via WinFsp
    Mount {
        /// Drive letter or directory mount point (e.g. Y: or Z:)
        mount_point: String,
        /// Optional named volume (defaults to whole-pool root)
        #[arg(long)]
        volume: Option<String>,
        /// Mount strictly read-only (ideal for dry-run verification before cutover)
        #[arg(long)]
        read_only: bool,
        /// Disable background write-quiet auto-sync & rolling scrub while mounted
        #[arg(long)]
        no_auto_sync: bool,
        /// Seconds of no write activity required before auto-sync starts (default: 300)
        #[arg(long, default_value_t = 300)]
        write_quiet_secs: u64,
        /// Percentage of pool to scrub per daily rolling scrub (default: 2.0)
        #[arg(long, default_value_t = 2.0)]
        scrub_percent: f64,
    },
    /// Run or manage the Windows Service (mounts Z:\ globally at boot for Plex/Sonarr/SMB)
    Service {
        #[command(subcommand)]
        action: ServiceCommands,
    },
    /// StableBit-Scanner-style disk health monitor, 30-day surface scanner & auto-evacuator
    Scanner {
        #[command(subcommand)]
        action: ScannerCommands,
    },
    /// Launch the embedded local Web Dashboard (full pool setup, monitoring & management UI)
    Web {
        /// Interface to bind (use 0.0.0.0 to access from other LAN machines)
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// TCP port (default: 8080)
        #[arg(short, long, default_value_t = 8080)]
        port: u16,
    },
}

#[derive(Subcommand)]
enum ScannerCommands {
    /// Associate an OS device path (e.g. \\.\PhysicalDrive4 or /dev/sdd) with a pool disk
    SetDevice {
        disk_name: String,
        device_path: String,
    },
    /// Show SMART health, temperature, last surface scan date, and active alerts for all disks
    Status,
    /// Run a SMART + surface scan cycle (auto-evacuates CRITICAL disks unless --no-evacuate)
    Scan {
        /// Force surface scan even if scanned within the last 30 days
        #[arg(long)]
        force: bool,
        /// Warn only; do not automatically evacuate CRITICAL disks
        #[arg(long)]
        no_evacuate: bool,
    },
}

#[derive(Subcommand)]
enum ServiceCommands {
    /// Run under Windows Service Control Manager (or console mode with Ctrl+C)
    Run {
        /// Drive letter or mount point (e.g. Z:)
        mount_point: String,
        /// Optional named volume (defaults to whole-pool root)
        #[arg(long)]
        volume: Option<String>,
        /// Mount strictly read-only
        #[arg(long)]
        read_only: bool,
        /// Disable background write-quiet auto-sync & rolling scrub
        #[arg(long)]
        no_auto_sync: bool,
        /// Seconds of no write activity before auto-sync starts (default: 300)
        #[arg(long, default_value_t = 300)]
        write_quiet_secs: u64,
        /// Percentage of pool to scrub per daily rolling scrub (default: 2.0)
        #[arg(long, default_value_t = 2.0)]
        scrub_percent: f64,
        /// Windows Service name (default: NIFS)
        #[arg(long, default_value = "NIFS")]
        service_name: String,
        /// Optional embedded Web UI port while running as a Windows Service (e.g. 8080)
        #[arg(long)]
        web_port: Option<u16>,
    },
    /// Register NIFS as an auto-start Windows Service (run from elevated admin shell)
    Install {
        /// Drive letter or mount point (e.g. Z:)
        mount_point: String,
        /// Optional named volume
        #[arg(long)]
        volume: Option<String>,
        /// Seconds of no write activity before auto-sync starts (default: 300)
        #[arg(long, default_value_t = 300)]
        write_quiet_secs: u64,
        /// Percentage of pool to scrub per daily rolling scrub (default: 2.0)
        #[arg(long, default_value_t = 2.0)]
        scrub_percent: f64,
        /// Windows Service name (default: NIFS)
        #[arg(long, default_value = "NIFS")]
        service_name: String,
        /// Optional embedded Web UI port (e.g. 8080) served by the Windows Service
        #[arg(long, default_value_t = 8080)]
        web_port: u16,
    },
    /// Unregister the NIFS Windows Service (run from elevated admin shell)
    Uninstall {
        /// Windows Service name (default: NIFS)
        #[arg(long, default_value = "NIFS")]
        service_name: String,
    },
}

#[derive(Subcommand)]
enum VolumeCommands {
    /// Create a named Virtual Volume (optionally isolated to a subdir and/or capped by quota)
    Create {
        name: String,
        /// Subdirectory prefix inside each disk's data root (empty = whole pool)
        #[arg(long, default_value = "")]
        subdir: String,
        /// Optional quota cap in GiB (omit for unbounded)
        #[arg(long)]
        quota_gib: Option<u64>,
        /// Mount volume read-only
        #[arg(long)]
        read_only: bool,
        /// Placement policy: MOST_FREE, LOWEST_FILL, ROUND_ROBIN
        #[arg(long, default_value = "MOST_FREE")]
        policy: String,
    },
    /// List configured Virtual Volumes
    List,
    /// Resize or remove a Virtual Volume's quota instantly (zero data movement)
    SetQuota {
        name: String,
        /// New quota in GiB (omit to remove quota)
        #[arg(long)]
        quota_gib: Option<u64>,
    },
}

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

fn run() -> nifs_core::Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Init {
            name,
            data_shards,
            parity_shards,
            chunk_mib,
            block_kib,
        } => {
            let mut cfg = PoolConfig::new(name, data_shards, parity_shards)?;
            cfg.chunk_size = chunk_mib * 1024 * 1024;
            cfg.block_size = block_kib * 1024;
            cfg.validate()?;
            let pool = NifsPool::init(&cli.db, cfg)?;
            println!(
                "Initialized NIFS '{}' (UUID {}) at {} [K={}, P={}, chunk={} MiB, block={} KiB]",
                pool.config().name,
                pool.config().pool_uuid,
                cli.db.display(),
                pool.config().data_shards,
                pool.config().parity_shards,
                chunk_mib,
                block_kib
            );
        }
        Commands::AddDisk {
            name,
            mount_path,
            data_root,
            capacity_gib,
        } => {
            let pool = NifsPool::open(&cli.db)?;
            let cap_bytes = capacity_gib * 1024 * 1024 * 1024;
            let rec = pool.add_disk(&name, &mount_path, data_root.as_deref(), cap_bytes, None)?;
            println!(
                "Added disk '{}' (id={}, uuid={}, data_root='{}')",
                rec.name, rec.disk_id, rec.uuid, rec.data_root_rel
            );
        }
        Commands::Status => {
            let pool = NifsPool::open(&cli.db)?;
            let st = pool.status()?;
            println!(
                "Pool '{}' [K={}, P={}] — {} disks, {} stripes ({} clean, {} dirty), {} data chunks, {} parity chunks",
                st.config.name,
                st.config.data_shards,
                st.config.parity_shards,
                st.disks.len(),
                st.total_stripes,
                st.clean_stripes,
                st.dirty_stripes,
                st.total_data_chunks,
                st.total_parity_chunks
            );
            for d in st.disks {
                println!(
                    "  [{}] {} ({:?}) -> {} (root: '{}')",
                    d.disk_id,
                    d.name,
                    d.state,
                    d.mount_path.display(),
                    d.data_root_rel
                );
            }
        }
        Commands::Sync => {
            let pool = NifsPool::open(&cli.db)?;
            let rep = pool.sync()?;
            println!(
                "Sync complete: {} new, {} modified, {} deleted | {} stripes synced, {} blocks encoded, {} DB backups written",
                rep.scan.new_files,
                rep.scan.modified_files,
                rep.scan.deleted_files,
                rep.sync.stripes_synced,
                rep.sync.blocks_encoded,
                rep.db_backups_written
            );
        }
        Commands::ExpandParity { new_p } => {
            let mut pool = NifsPool::open(&cli.db)?;
            let rep = pool.expand_parity(new_p)?;
            println!(
                "Expanded parity to P={}: {} new .poolpar chunks, {} stripes synced",
                new_p, rep.allocation.new_parity_chunks_created, rep.sync.stripes_synced
            );
        }
        Commands::Scrub {
            heal,
            max_stripes,
            percent,
        } => {
            let pool = NifsPool::open(&cli.db)?;
            let rep = pool.scrub_rolling(max_stripes, percent, heal)?;
            println!(
                "Scrub complete: {} stripes, {} blocks verified, {} corrupt, {} healed, {} unrecoverable",
                rep.stripes_scrubbed,
                rep.blocks_verified,
                rep.corrupt_blocks_found,
                rep.blocks_healed,
                rep.unrecoverable_blocks
            );
            if rep.unrecoverable_blocks > 0 || (rep.corrupt_blocks_found > 0 && !heal) {
                std::process::exit(2);
            }
        }
        Commands::Recover {
            disk_name,
            dest_dir,
            extra_offline,
        } => {
            let pool = NifsPool::open(&cli.db)?;
            let extra_refs: Vec<&str> = extra_offline.iter().map(String::as_str).collect();
            let rep = pool.recover_disk_by_name(&disk_name, &extra_refs, &dest_dir)?;
            println!(
                "Recovery of '{}' -> {}: {} stripes recovered ({} unrecoverable), {} files restored, {} .poolpar restored",
                disk_name,
                dest_dir.display(),
                rep.stripes_recovered,
                rep.stripes_unrecoverable,
                rep.files_restored,
                rep.parity_chunks_restored
            );
        }
        Commands::MoveChunk {
            chunk_id,
            target_disk,
        } => {
            let pool = NifsPool::open(&cli.db)?;
            pool.move_chunk(chunk_id, &target_disk)?;
            println!(
                "Moved chunk {} -> '{}' with zero parity recalculation.",
                chunk_id, target_disk
            );
        }
        Commands::Drain { disk_name } => {
            let pool = NifsPool::open(&cli.db)?;
            let rep = pool.drain_disk(&disk_name)?;
            println!(
                "Drained '{}' (retired={}): {} data chunks, {} .poolpar chunks moved ({} reconstructed from parity)",
                rep.disk_name,
                rep.retired,
                rep.data_chunks_moved,
                rep.parity_chunks_moved,
                rep.chunks_reconstructed_from_parity
            );
        }
        Commands::Rebalance {
            max_moves,
            target_spread,
        } => {
            let pool = NifsPool::open(&cli.db)?;
            let rep = pool.rebalance(max_moves, target_spread)?;
            println!(
                "Rebalance complete: {} moves ({} .poolpar, {} data chunks, {} bytes moved, zero parity recalc)",
                rep.moves_performed,
                rep.parity_chunks_moved,
                rep.data_chunks_moved,
                rep.bytes_moved
            );
        }
        Commands::Smart {
            device,
            auto_drain_disk,
        } => {
            let rep = poll_smartctl(&device)?;
            println!(
                "SMART [{}] {} ({:?}): reallocated={}, pending={}, uncorrectable={}, temp={:?}C",
                rep.health.as_str(),
                rep.device,
                rep.model.as_deref().unwrap_or("unknown"),
                rep.reallocated_sectors,
                rep.pending_sectors,
                rep.offline_uncorrectable,
                rep.temperature_c
            );
            for r in &rep.reasons {
                println!("  - {r}");
            }
            if rep.health == SmartHealth::Critical {
                if let Some(disk_name) = auto_drain_disk {
                    println!("CRITICAL SMART status detected — initiating pre-emptive drain of '{disk_name}'...");
                    let pool = NifsPool::open(&cli.db)?;
                    let drain_rep = pool.drain_disk(&disk_name)?;
                    println!(
                        "Pre-emptive drain complete for '{}': {} data, {} parity chunks evacuated ({} reconstructed).",
                        drain_rep.disk_name,
                        drain_rep.data_chunks_moved,
                        drain_rep.parity_chunks_moved,
                        drain_rep.chunks_reconstructed_from_parity
                    );
                }
            }
        }
        Commands::Daemon {
            poll_secs,
            idle_secs,
            scrub_percent,
        } => {
            let pool = NifsPool::open(&cli.db)?;
            let cfg = SchedulerConfig {
                write_quiet_window: Duration::from_secs(idle_secs),
                scrub_percent,
                ..Default::default()
            };
            let mut sched = IdleScheduler::new(cfg, Instant::now());
            println!(
                "NIFS daemon started (poll={}s, write_quiet={}s, daily scrub={}%). Press Ctrl+C to stop.",
                poll_secs, idle_secs, scrub_percent
            );
            loop {
                let scan = nifs_core::indexer::scan_pool(pool.db(), pool.config())?;
                let changed = scan.new_files + scan.modified_files + scan.deleted_files;
                let now = Instant::now();
                if changed > 0 {
                    sched.record_activity(now, true);
                }
                match sched.next_action(now) {
                    ScheduledAction::Sync => {
                        let rep = pool.sync()?;
                        sched.mark_synced();
                        println!(
                            "[daemon] auto-sync: {} stripes synced, {} blocks encoded",
                            rep.sync.stripes_synced, rep.sync.blocks_encoded
                        );
                    }
                    ScheduledAction::Scrub => {
                        let rep = pool.scrub_rolling(None, Some(scrub_percent), true)?;
                        sched.mark_scrubbed(Instant::now());
                        println!(
                            "[daemon] rolling scrub: {} stripes, {} verified, {} healed",
                            rep.stripes_scrubbed, rep.blocks_verified, rep.blocks_healed
                        );
                    }
                    ScheduledAction::None => {}
                }
                std::thread::sleep(Duration::from_secs(poll_secs));
            }
        }
        Commands::Volume { action } => {
            let pool = NifsPool::open(&cli.db)?;
            match action {
                VolumeCommands::Create {
                    name,
                    subdir,
                    quota_gib,
                    read_only,
                    policy,
                } => {
                    let quota_bytes = quota_gib.map(|g| g * 1024 * 1024 * 1024);
                    let rec = pool
                        .db()
                        .create_volume(&name, &subdir, quota_bytes, read_only, &policy)?;
                    println!(
                        "Created volume '{}' (id={}, subdir='{}', quota={:?} GiB, ro={}, policy={})",
                        rec.name, rec.volume_id, rec.subdir_prefix, quota_gib, rec.read_only, rec.placement_policy
                    );
                }
                VolumeCommands::List => {
                    let vols = pool.db().list_volumes()?;
                    if vols.is_empty() {
                        println!("No named volumes configured (whole-pool default volume active).");
                    } else {
                        for v in vols {
                            let q_str = match v.quota_bytes {
                                Some(b) => format!("{:.2} GiB", b as f64 / (1024.0 * 1024.0 * 1024.0)),
                                None => "unbounded".to_string(),
                            };
                            println!(
                                "  [{}] {} | subdir='{}' | quota={} | ro={} | policy={}",
                                v.volume_id, v.name, v.subdir_prefix, q_str, v.read_only, v.placement_policy
                            );
                        }
                    }
                }
                VolumeCommands::SetQuota { name, quota_gib } => {
                    let quota_bytes = quota_gib.map(|g| g * 1024 * 1024 * 1024);
                    pool.db().set_volume_quota(&name, quota_bytes)?;
                    println!("Updated quota for volume '{}' -> {:?} GiB.", name, quota_gib);
                }
            }
        }
        Commands::VfsLs { volume, path } => {
            let pool = NifsPool::open(&cli.db)?;
            let vcfg = resolve_volume_config(&pool, volume.as_deref())?;
            let vfs = PoolVfs::new(
                vcfg,
                pool.db().list_disks()?,
                pool.config().excludes.clone(),
                Arc::new(DirtyJournal::new()),
            );
            let entries = vfs.read_dir(&path)?;
            for e in entries {
                let kind = if e.is_dir { "DIR " } else { "FILE" };
                println!("  {kind}  {:>12}  {}", e.size_bytes, e.name);
            }
        }
        Commands::VfsStat { volume } => {
            let pool = NifsPool::open(&cli.db)?;
            let vcfg = resolve_volume_config(&pool, volume.as_deref())?;
            let vfs = PoolVfs::new(
                vcfg.clone(),
                pool.db().list_disks()?,
                pool.config().excludes.clone(),
                Arc::new(DirtyJournal::new()),
            );
            let sp = vfs.stat_volume()?;
            let gib = 1024.0 * 1024.0 * 1024.0;
            println!(
                "Volume '{}': total={:.2} GiB, used={:.2} GiB, free={:.2} GiB",
                vcfg.name,
                sp.total_bytes as f64 / gib,
                sp.used_bytes as f64 / gib,
                sp.free_bytes as f64 / gib
            );
        }
        Commands::Mount {
            mount_point,
            volume,
            read_only,
            no_auto_sync,
            write_quiet_secs,
            scrub_percent,
        } => {
            #[cfg(windows)]
            {
                let pool = NifsPool::open(&cli.db)?;
                let mut vcfg = resolve_volume_config(&pool, volume.as_deref())?;
                if read_only {
                    vcfg.read_only = true;
                }
                let journal = Arc::new(DirtyJournal::new());
                let vfs = Arc::new(PoolVfs::new(
                    vcfg.clone(),
                    pool.db().list_disks()?,
                    pool.config().excludes.clone(),
                    Arc::clone(&journal),
                ));

                let mut worker = if !vcfg.read_only && !no_auto_sync {
                    let scfg = SchedulerConfig {
                        write_quiet_window: Duration::from_secs(write_quiet_secs),
                        scrub_percent,
                        ..Default::default()
                    };
                    Some(nifs_vfs::BackgroundWorker::spawn(
                        cli.db.clone(),
                        Arc::clone(&journal),
                        scfg,
                        Duration::from_secs(1),
                        true,
                    ))
                } else {
                    None
                };

                let mut mounted = nifs_vfs::WinFspMount::mount(vfs, &mount_point)?;
                println!(
                    "Mounted NIFS volume '{}' on {} (read_only={}, auto_sync={}). Press Enter to unmount...",
                    vcfg.name,
                    mount_point,
                    vcfg.read_only,
                    worker.is_some()
                );
                let mut line = String::new();
                let _ = std::io::stdin().read_line(&mut line);
                mounted.unmount();
                if let Some(ref mut w) = worker {
                    w.stop_and_join();
                }
                println!("Unmounted {}.", mount_point);
            }
            #[cfg(target_os = "linux")]
            {
                let pool = NifsPool::open(&cli.db)?;
                let mut vcfg = resolve_volume_config(&pool, volume.as_deref())?;
                if volume.is_none() {
                    vcfg.placement = nifs_vfs::PlacementPolicy::from_str(&pool.config().default_placement);
                }
                if read_only {
                    vcfg.read_only = true;
                }
                let journal = Arc::new(DirtyJournal::new());
                let disks = pool.db().list_disks()?;
                let mut existing_parity = std::collections::HashMap::new();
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

                let mut worker = if !vcfg.read_only && !no_auto_sync {
                    let scfg = SchedulerConfig {
                        write_quiet_window: Duration::from_secs(write_quiet_secs),
                        scrub_percent,
                        ..Default::default()
                    };
                    Some(nifs_vfs::BackgroundWorker::spawn(
                        cli.db.clone(),
                        Arc::clone(&journal),
                        scfg,
                        Duration::from_secs(1),
                        true,
                    ))
                } else {
                    None
                };

                let mut mounted = nifs_vfs::FuseMount::mount(vfs, &mount_point)?;
                println!(
                    "Mounted NIFS volume '{}' on {} via FUSE3 (read_only={}, auto_sync={}). Press Enter to unmount...",
                    vcfg.name,
                    mount_point,
                    vcfg.read_only,
                    worker.is_some()
                );
                let mut line = String::new();
                let _ = std::io::stdin().read_line(&mut line);
                mounted.unmount();
                if let Some(ref mut w) = worker {
                    w.stop_and_join();
                }
                println!("Unmounted {}.", mount_point);
            }
            #[cfg(not(any(windows, target_os = "linux")))]
            {
                let _ = (mount_point, volume, read_only, no_auto_sync, write_quiet_secs, scrub_percent);
                eprintln!("Live VFS mounting is supported on Windows (WinFsp) and Linux (FUSE3).");
                std::process::exit(1);
            }
        }
        Commands::Service { action } => {
            #[cfg(windows)]
            match action {
                ServiceCommands::Run {
                    mount_point,
                    volume,
                    read_only,
                    no_auto_sync,
                    write_quiet_secs,
                    scrub_percent,
                    service_name,
                    web_port,
                } => {
                    let db_path = cli.db.clone();
                    let shared_mounts = Arc::new(nifs_web::system::MountManager::new());
                    let _web_handle = if let Some(port) = web_port {
                        Some(nifs_web::WebServerHandle::spawn_with_mounts(
                            db_path.clone(),
                            &format!("0.0.0.0:{port}"),
                            Arc::clone(&shared_mounts),
                        )?)
                    } else {
                        None
                    };
                    let mounts_for_svc = Arc::clone(&shared_mounts);
                    nifs_vfs::run_winfsp_service(&service_name, move || {
                        let pool = NifsPool::open(&db_path)
                            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
                        let mut vcfg = resolve_volume_config(&pool, volume.as_deref())
                            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
                        if volume.is_none() {
                            vcfg.placement = nifs_vfs::PlacementPolicy::from_str(&pool.config().default_placement);
                        }
                        if read_only {
                            vcfg.read_only = true;
                        }
                        let journal = Arc::new(DirtyJournal::new());
                        let disks = pool
                            .db()
                            .list_disks()
                            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
                        let mut existing_parity = std::collections::HashMap::new();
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
                        mounts_for_svc.register_external_mount(
                            &mount_point,
                            &vcfg.name,
                            vcfg.read_only,
                            !vcfg.read_only && !no_auto_sync,
                            Arc::clone(&vfs),
                        );
                        // When the embedded Web UI is enabled (default for service install),
                        // auto-sync is handled centrally by `nifs-web`'s `AutoSyncScheduler`
                        // through `SyncJobManager` (supporting On Inactivity / Daily / Interval,
                        // live progress, HeavyIoGuard, and instant cancellation on Stop-Service).
                        // Only spawn the legacy headless BackgroundWorker if `--web-port` is disabled.
                        let worker = if web_port.is_none() && !vcfg.read_only && !no_auto_sync {
                            let scfg = SchedulerConfig {
                                write_quiet_window: Duration::from_secs(write_quiet_secs),
                                scrub_percent,
                                ..Default::default()
                            };
                            Some(nifs_vfs::BackgroundWorker::spawn(
                                db_path.clone(),
                                Arc::clone(&journal),
                                scfg,
                                Duration::from_secs(1),
                                true,
                            ))
                        } else {
                            None
                        };
                        let mounted = nifs_vfs::WinFspMount::mount(vfs, &mount_point)?;
                        Ok((mounted, worker))
                    })?;
                }
                ServiceCommands::Install {
                    mount_point,
                    volume,
                    write_quiet_secs,
                    scrub_percent,
                    service_name,
                    web_port,
                } => {
                    let exe = std::env::current_exe()?;
                    let abs_db = std::fs::canonicalize(&cli.db).unwrap_or_else(|_| cli.db.clone());
                    let vol_arg = volume
                        .as_deref()
                        .map(|v| format!(" --volume \"{}\"", v))
                        .unwrap_or_default();
                    let bin_path = format!(
                        "\"{}\" --db \"{}\" service run {} --service-name \"{}\" --write-quiet-secs {} --scrub-percent {} --web-port {}{}",
                        exe.display(),
                        abs_db.display(),
                        mount_point,
                        service_name,
                        write_quiet_secs,
                        scrub_percent,
                        web_port,
                        vol_arg
                    );
                    let status = std::process::Command::new("sc.exe")
                        .args([
                            "create",
                            &service_name,
                            "start=",
                            "auto",
                            "depend=",
                            "WinFsp.Launcher",
                            "binPath=",
                            &bin_path,
                        ])
                        .status()?;
                    if !status.success() {
                        eprintln!("sc.exe create failed (make sure you ran this from an elevated Administrator terminal).");
                        std::process::exit(1);
                    }
                    println!(
                        "Installed Windows Service '{}' (auto-start, global mount {}). Start it with: sc.exe start {}",
                        service_name, mount_point, service_name
                    );
                }
                ServiceCommands::Uninstall { service_name } => {
                    let _ = std::process::Command::new("sc.exe")
                        .args(["stop", &service_name])
                        .status();
                    let status = std::process::Command::new("sc.exe")
                        .args(["delete", &service_name])
                        .status()?;
                    if !status.success() {
                        eprintln!("sc.exe delete failed (run from an elevated Administrator terminal).");
                        std::process::exit(1);
                    }
                    println!("Uninstalled Windows Service '{}'.", service_name);
                }
            }
            #[cfg(target_os = "linux")]
            match action {
                ServiceCommands::Run {
                    mount_point,
                    volume,
                    read_only,
                    no_auto_sync,
                    write_quiet_secs,
                    scrub_percent,
                    service_name: _,
                    web_port,
                } => {
                    let db_path = cli.db.clone();
                    let pool = NifsPool::open(&db_path)?;
                    let mut vcfg = resolve_volume_config(&pool, volume.as_deref())?;
                    if volume.is_none() {
                        vcfg.placement = nifs_vfs::PlacementPolicy::from_str(&pool.config().default_placement);
                    }
                    if read_only {
                        vcfg.read_only = true;
                    }
                    let journal = Arc::new(DirtyJournal::new());
                    let disks = pool.db().list_disks()?;
                    let mut existing_parity = std::collections::HashMap::new();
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
                    let shared_mounts = Arc::new(nifs_web::system::MountManager::new());
                    shared_mounts.register_external_mount(
                        &mount_point,
                        &vcfg.name,
                        vcfg.read_only,
                        !vcfg.read_only && !no_auto_sync,
                        Arc::clone(&vfs),
                    );
                    let _web_handle = if let Some(port) = web_port {
                        Some(nifs_web::WebServerHandle::spawn_with_mounts(
                            db_path.clone(),
                            &format!("0.0.0.0:{port}"),
                            Arc::clone(&shared_mounts),
                        )?)
                    } else {
                        None
                    };
                    let _worker = if web_port.is_none() && !vcfg.read_only && !no_auto_sync {
                        let scfg = SchedulerConfig {
                            write_quiet_window: Duration::from_secs(write_quiet_secs),
                            scrub_percent,
                            ..Default::default()
                        };
                        Some(nifs_vfs::BackgroundWorker::spawn(
                            db_path.clone(),
                            Arc::clone(&journal),
                            scfg,
                            Duration::from_secs(1),
                            true,
                        ))
                    } else {
                        None
                    };
                    let _mounted = nifs_vfs::FuseMount::mount(vfs, &mount_point)?;
                    println!("NIFS systemd service mounted on {} (web port {:?}).", mount_point, web_port);
                    loop {
                        std::thread::sleep(Duration::from_secs(60));
                    }
                }
                ServiceCommands::Install {
                    mount_point,
                    volume,
                    write_quiet_secs,
                    scrub_percent,
                    service_name,
                    web_port,
                } => {
                    let unit_name = service_name.to_lowercase();
                    let exe = std::env::current_exe()?;
                    let abs_db = std::fs::canonicalize(&cli.db).unwrap_or_else(|_| cli.db.clone());
                    let vol_arg = volume
                        .as_deref()
                        .map(|v| format!(" --volume \"{}\"", v))
                        .unwrap_or_default();
                    let unit = format!(
                        "[Unit]\nDescription=NIFS Pooled Storage & Distributed Parity Service\nAfter=local-fs.target network-online.target\n\n[Service]\nType=simple\nExecStart=\"{}\" --db \"{}\" service run \"{}\" --write-quiet-secs {} --scrub-percent {} --web-port {}{}\nRestart=on-failure\nRestartSec=5\n\n[Install]\nWantedBy=multi-user.target\n",
                        exe.display(),
                        abs_db.display(),
                        mount_point,
                        write_quiet_secs,
                        scrub_percent,
                        web_port,
                        vol_arg
                    );
                    let unit_path = format!("/etc/systemd/system/{unit_name}.service");
                    std::fs::write(&unit_path, unit)?;
                    let _ = std::process::Command::new("systemctl").args(["daemon-reload"]).status();
                    let _ = std::process::Command::new("systemctl").args(["enable", &unit_name]).status();
                    println!(
                        "Installed systemd service '{}' at {}. Start it with: sudo systemctl start {}",
                        unit_name, unit_path, unit_name
                    );
                }
                ServiceCommands::Uninstall { service_name } => {
                    let unit_name = service_name.to_lowercase();
                    let _ = std::process::Command::new("systemctl").args(["stop", &unit_name]).status();
                    let _ = std::process::Command::new("systemctl").args(["disable", &unit_name]).status();
                    let unit_path = format!("/etc/systemd/system/{unit_name}.service");
                    let _ = std::fs::remove_file(&unit_path);
                    let _ = std::process::Command::new("systemctl").args(["daemon-reload"]).status();
                    println!("Uninstalled systemd service '{}'.", unit_name);
                }
            }
            #[cfg(not(any(windows, target_os = "linux")))]
            {
                let _ = action;
                eprintln!("Service commands are supported on Windows (WinFsp) and Linux (systemd).");
                std::process::exit(1);
            }
        }
        Commands::Scanner { action } => {
            let pool = NifsPool::open(&cli.db)?;
            match action {
                ScannerCommands::SetDevice {
                    disk_name,
                    device_path,
                } => {
                    pool.set_disk_device(&disk_name, &device_path)?;
                    println!("Mapped '{}' -> device '{}'", disk_name, device_path);
                }
                ScannerCommands::Status => {
                    let disks = pool.db().list_disks()?;
                    println!("Disk Health & 30-Day Surface Scan Status:");
                    for d in disks {
                        let h = pool.db().get_disk_health(d.disk_id)?;
                        match h {
                            Some(hr) => println!(
                                "  {} ({:?}) | SMART={} | temp={:?}C | realloc={} | pending={} | bad_sectors={} | dev={}",
                                d.name,
                                d.state,
                                hr.smart_health,
                                hr.temperature_c,
                                hr.reallocated_sectors,
                                hr.pending_sectors,
                                hr.surface_bad_sectors,
                                hr.device_path.as_deref().unwrap_or("-")
                            ),
                            None => println!("  {} ({:?}) | not yet scanned", d.name, d.state),
                        }
                    }
                    let alerts = pool.db().list_alerts(true)?;
                    if !alerts.is_empty() {
                        println!("\nActive Alerts ({}):", alerts.len());
                        for a in alerts {
                            println!("  [{}] {}", a.severity, a.message);
                        }
                    }
                }
                ScannerCommands::Scan { force, no_evacuate } => {
                    let policy = nifs_core::ScannerPolicy {
                        auto_evacuate_on_critical: !no_evacuate,
                        ..Default::default()
                    };
                    let reports = pool.run_scanner(&policy, force)?;
                    for r in reports {
                        let surf = r
                            .surface_scan
                            .as_ref()
                            .map(|s| format!("{} bytes ({}, {} bad)", s.bytes_read, s.mode, s.unreadable_blocks))
                            .unwrap_or_else(|| "skipped (not due)".to_string());
                        println!(
                            "  {} | action={:?} | SMART={:?} | surface={}",
                            r.disk_name, r.action, r.smart_health, surf
                        );
                        if let Some(dr) = r.drain_report {
                            println!(
                                "    -> AUTO-EVACUATED & RETIRED: {} data, {} .poolpar chunks moved ({} reconstructed)",
                                dr.data_chunks_moved, dr.parity_chunks_moved, dr.chunks_reconstructed_from_parity
                            );
                        }
                    }
                }
            }
        }
        Commands::Web { host, port } => {
            let bind = format!("{host}:{port}");
            nifs_web::serve_web(cli.db.clone(), &bind)?;
        }
    }

    Ok(())
}

fn resolve_volume_config(
    pool: &NifsPool,
    name: Option<&str>,
) -> nifs_core::Result<VolumeConfig> {
    match name {
        Some(n) => {
            let rec = pool
                .db()
                .get_volume_by_name(n)?
                .ok_or_else(|| nifs_core::NifsError::Config(format!("unknown volume: {n}")))?;
            Ok(VolumeConfig::from_record(&rec))
        }
        None => Ok(VolumeConfig::whole_pool("default", false)),
    }
}
