use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use nifs_core::{IdleScheduler, ScheduledAction, ScannerPolicy, SchedulerConfig, NifsPool};

use crate::journal::DirtyJournal;

#[derive(Debug, Default)]
pub struct WorkerStats {
    pub syncs_completed: AtomicU64,
    pub sync_retries: AtomicU64,
    pub scrubs_completed: AtomicU64,
    pub scanner_cycles_completed: AtomicU64,
}

/// Background worker that attaches to a mounted `PoolVfs`'s `DirtyJournal` and runs:
/// - Write-quiet automatic incremental parity syncs (ignoring read activity like Plex streaming)
/// - Automatic retry/queueing if new writes arrive *during* a sync
/// - Periodic rolling BLAKE3 scrubs with auto-heal
pub struct BackgroundWorker {
    stop: Arc<AtomicBool>,
    stats: Arc<WorkerStats>,
    handle: Option<JoinHandle<()>>,
}

impl BackgroundWorker {
    pub fn spawn(
        db_path: PathBuf,
        journal: Arc<DirtyJournal>,
        cfg: SchedulerConfig,
        tick_interval: Duration,
        verbose: bool,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(WorkerStats::default());

        let stop_bg = Arc::clone(&stop);
        let stats_bg = Arc::clone(&stats);

        let handle = thread::spawn(move || {
            let start = Instant::now();
            let mut sched = IdleScheduler::new(cfg.clone(), start);
            let mut last_scanner_run = start;
            let scanner_interval = Duration::from_secs(4 * 3600); // Poll SMART + due 30-day scans every 4h
            let scanner_policy = ScannerPolicy::default();
            // Align initial synced generation if no events are currently queued at startup
            let init_gen = journal.generation();
            if journal.pending_count() == 0 && init_gen > 0 {
                sched.observe_writes(init_gen, None, start);
                sched.mark_synced();
            }

            while !stop_bg.load(Ordering::Relaxed) {
                let now = Instant::now();
                sched.observe_writes(journal.generation(), journal.last_write_at(), now);

                match sched.next_action(now) {
                    ScheduledAction::Sync => {
                        // If a Web UI or CLI parity sync is already actively encoding stripes,
                        // yield and retry after the next quiet window instead of colliding.
                        if pool_has_stripe_state(&db_path, true) {
                            thread::sleep(tick_interval);
                            continue;
                        }
                        let snap_gen = sched.begin_sync();
                        let (_events, drained_gen) = journal.drain_with_generation();
                        let target_gen = snap_gen.max(drained_gen);

                        match NifsPool::open(&db_path).and_then(|pool| pool.sync()) {
                            Ok(rep) => {
                                stats_bg.syncs_completed.fetch_add(1, Ordering::SeqCst);
                                let latest_gen = journal.generation();
                                if latest_gen == target_gen {
                                    journal.clear_live_deltas();
                                }
                                let latest_at = journal.last_write_at();
                                sched.finish_sync(target_gen, latest_gen, latest_at, Instant::now());
                                if verbose {
                                    let queued_note = if latest_gen > target_gen {
                                        " (new writes arrived during sync; queued for next quiet window)"
                                    } else {
                                        ""
                                    };
                                    println!(
                                        "[auto-sync] {} stripes synced, {} blocks encoded{}",
                                        rep.sync.stripes_synced,
                                        rep.sync.blocks_encoded,
                                        queued_note
                                    );
                                }
                            }
                            Err(e) => {
                                // Do NOT fail or drop dirty state if a file was actively modified/locked
                                // mid-sync: keep it queued to retry on the next write-quiet window!
                                stats_bg.sync_retries.fetch_add(1, Ordering::SeqCst);
                                let latest_gen = journal.generation().max(target_gen);
                                let retry_at = Instant::now();
                                sched.finish_sync(
                                    target_gen.saturating_sub(1),
                                    latest_gen,
                                    Some(retry_at),
                                    retry_at,
                                );
                                if verbose {
                                    eprintln!(
                                        "[auto-sync] deferred due to concurrent activity ({e}); will retry after next quiet window"
                                    );
                                }
                            }
                        }
                    }
                    ScheduledAction::Scrub => {
                        // Parity sync ALWAYS takes precedence over background scrubs!
                        if pool_has_stripe_state(&db_path, false) {
                            thread::sleep(tick_interval);
                            continue;
                        }
                        match NifsPool::open(&db_path)
                            .and_then(|pool| pool.scrub_rolling(None, Some(cfg.scrub_percent), true))
                        {
                            Ok(rep) => {
                                stats_bg.scrubs_completed.fetch_add(1, Ordering::SeqCst);
                                sched.mark_scrubbed(Instant::now());
                                if verbose {
                                    println!(
                                        "[auto-scrub] {} stripes, {} blocks verified, {} corrupt, {} healed",
                                        rep.stripes_scrubbed,
                                        rep.blocks_verified,
                                        rep.corrupt_blocks_found,
                                        rep.blocks_healed
                                    );
                                }
                            }
                            Err(e) => {
                                if verbose {
                                    eprintln!("[auto-scrub] deferred ({e})");
                                }
                            }
                        }
                    }
                    ScheduledAction::None => {
                        if now.saturating_duration_since(last_scanner_run) >= scanner_interval
                            && !sched.has_pending_writes()
                            && !pool_has_stripe_state(&db_path, false)
                        {
                            if let Ok(Ok(reports)) =
                                NifsPool::open(&db_path).map(|p| p.run_scanner(&scanner_policy, false))
                            {
                                stats_bg.scanner_cycles_completed.fetch_add(1, Ordering::SeqCst);
                                if verbose {
                                    for r in reports {
                                        if let Some(dr) = r.drain_report {
                                            eprintln!(
                                                "[auto-scanner] CRITICAL on '{}': auto-evacuated {} data, {} .poolpar chunks!",
                                                r.disk_name, dr.data_chunks_moved, dr.parity_chunks_moved
                                            );
                                        }
                                    }
                                }
                            }
                            last_scanner_run = Instant::now();
                        }
                    }
                }

                thread::sleep(tick_interval);
            }
        });

        Self {
            stop,
            stats,
            handle: Some(handle),
        }
    }

    pub fn stats(&self) -> &Arc<WorkerStats> {
        &self.stats
    }

    pub fn stop_and_join(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for BackgroundWorker {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

/// Checks SQLite for in-flight (`SYNCING`) or pending (`DIRTY`) stripes so background scrubs,
/// surface scans, and auto-syncs always yield 100% of disk I/O to an active parity sync.
fn pool_has_stripe_state(db_path: &std::path::Path, syncing_only: bool) -> bool {
    let Ok(pool) = NifsPool::open(db_path) else {
        return false;
    };
    let Ok(stripes) = pool.db().list_stripes() else {
        return false;
    };
    stripes.iter().any(|s| {
        if syncing_only {
            s.state == nifs_core::StripeState::Syncing
        } else {
            s.state == nifs_core::StripeState::Syncing || s.state == nifs_core::StripeState::Dirty
        }
    })
}
