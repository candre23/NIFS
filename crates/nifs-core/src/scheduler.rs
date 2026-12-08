use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// Required period of NO WRITE ACTIVITY before an automatic snapshot sync starts.
    /// Read activity (e.g. Plex streaming) does NOT reset this timer.
    pub write_quiet_window: Duration,
    /// Maximum time dirty writes can wait before forcing a sync even during continuous writes.
    pub max_sync_delay: Duration,
    /// How often to run a rolling partial scrub (e.g. every 24h).
    pub scrub_interval: Duration,
    /// Percentage of the pool to scrub per rolling scrub pass (e.g. 2.0 = full pool every 50 days).
    pub scrub_percent: f64,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            write_quiet_window: Duration::from_secs(300),   // 5 min of no writes
            max_sync_delay: Duration::from_secs(6 * 3600),  // 6 hour max lag
            scrub_interval: Duration::from_secs(24 * 3600), // daily rolling scrub
            scrub_percent: 2.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduledAction {
    None,
    Sync,
    Scrub,
}

/// Deterministic write-quiet scheduler state machine.
///
/// Guarantees:
/// 1. Never triggers a sync if there are no unsynced writes (`current_gen == synced_gen`).
/// 2. Ignores read activity — only writes bump `current_gen` and `last_write_at`.
/// 3. If new writes arrive *during* an active sync (`current_gen > sync_started_gen`),
///    they are automatically queued for the next write-quiet window rather than lost or failing.
pub struct IdleScheduler {
    cfg: SchedulerConfig,
    synced_gen: u64,
    current_gen: u64,
    dirty_since: Option<Instant>,
    last_write_at: Option<Instant>,
    last_scrub: Instant,
    sync_in_progress_gen: Option<u64>,
}

impl IdleScheduler {
    pub fn new(cfg: SchedulerConfig, now: Instant) -> Self {
        Self {
            cfg,
            synced_gen: 0,
            current_gen: 0,
            dirty_since: None,
            last_write_at: None,
            last_scrub: now,
            sync_in_progress_gen: None,
        }
    }

    pub fn config(&self) -> &SchedulerConfig {
        &self.cfg
    }

    /// Observe the latest write generation and last write timestamp from `DirtyJournal`
    /// (or a scan). Reads never change `write_gen`.
    pub fn observe_writes(&mut self, write_gen: u64, last_write_at: Option<Instant>, now: Instant) {
        if write_gen > self.current_gen {
            self.current_gen = write_gen;
            let write_ts = last_write_at.unwrap_or(now);
            self.last_write_at = Some(write_ts);
            if self.dirty_since.is_none() {
                self.dirty_since = Some(write_ts);
            }
        }
    }

    /// Convenience helper for scan-only daemon mode (without VFS).
    pub fn record_activity(&mut self, now: Instant, has_dirty_changes: bool) {
        if has_dirty_changes {
            let next = self.current_gen + 1;
            self.observe_writes(next, Some(now), now);
        }
    }

    pub fn has_pending_writes(&self) -> bool {
        self.current_gen > self.synced_gen
    }

    /// Called right when a sync begins, capturing the generation snapshot being synced.
    pub fn begin_sync(&mut self) -> u64 {
        let gen = self.current_gen;
        self.sync_in_progress_gen = Some(gen);
        gen
    }

    /// Called when a sync completes. If `latest_gen > synced_snapshot_gen`, new writes
    /// arrived during sync — we advance `synced_gen` to `synced_snapshot_gen` and keep
    /// the new writes queued for the next write-quiet window!
    pub fn finish_sync(
        &mut self,
        synced_snapshot_gen: u64,
        latest_gen: u64,
        latest_write_at: Option<Instant>,
        now: Instant,
    ) {
        self.sync_in_progress_gen = None;
        self.synced_gen = synced_snapshot_gen;
        if latest_gen > self.current_gen {
            self.current_gen = latest_gen;
            self.last_write_at = latest_write_at.or(Some(now));
        }

        if self.current_gen > self.synced_gen {
            // New writes arrived while syncing -> reset dirty_since to the new write time
            // so we wait cleanly for the next write-quiet window!
            self.dirty_since = self.last_write_at.or(Some(now));
        } else {
            self.dirty_since = None;
        }
    }

    /// Convenience helper when all current writes were synced with no concurrent arrivals.
    pub fn mark_synced(&mut self) {
        self.sync_in_progress_gen = None;
        self.synced_gen = self.current_gen;
        self.dirty_since = None;
    }

    pub fn mark_scrubbed(&mut self, now: Instant) {
        self.last_scrub = now;
    }

    /// Evaluates whether a Sync or rolling Scrub should run right now.
    pub fn next_action(&self, now: Instant) -> ScheduledAction {
        if self.sync_in_progress_gen.is_some() {
            return ScheduledAction::None;
        }

        let quiet_for = match self.last_write_at {
            Some(t) => now.saturating_duration_since(t),
            None => self.cfg.write_quiet_window, // No writes ever -> considered write-quiet
        };

        // 1. Only sync if there are actual unsynced writes
        if self.has_pending_writes() {
            let dirty_for = self
                .dirty_since
                .map(|d| now.saturating_duration_since(d))
                .unwrap_or(Duration::ZERO);
            if quiet_for >= self.cfg.write_quiet_window || dirty_for >= self.cfg.max_sync_delay {
                return ScheduledAction::Sync;
            }
            // Don't start a scrub while writes are actively happening
            return ScheduledAction::None;
        }

        // 2. When synced and write-quiet, run periodic rolling scrub
        let since_scrub = now.saturating_duration_since(self.last_scrub);
        if quiet_for >= self.cfg.write_quiet_window && since_scrub >= self.cfg.scrub_interval {
            return ScheduledAction::Scrub;
        }

        ScheduledAction::None
    }
}

/// Simple local calendar timestamp `(year, month, day, hour, minute)` for daily schedule matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalClock {
    pub year: i32,
    pub month: u32,
    pub day: u32,
    pub hour: u8,
    pub minute: u8,
}

impl LocalClock {
    pub fn ymd(&self) -> (i32, u32, u32) {
        (self.year, self.month, self.day)
    }

    pub fn minutes_of_day(&self) -> u32 {
        (self.hour as u32) * 60 + (self.minute as u32)
    }

    /// Reads the host OS's current local date/time without spawning any external process.
    pub fn now_local() -> Self {
        #[cfg(unix)]
        {
            let mut t: libc::time_t = 0;
            let mut tm: libc::tm = unsafe { std::mem::zeroed() };
            unsafe {
                libc::time(&mut t);
                libc::localtime_r(&t, &mut tm);
            }
            Self {
                year: tm.tm_year + 1900,
                month: (tm.tm_mon + 1).max(1) as u32,
                day: tm.tm_mday.max(1) as u32,
                hour: tm.tm_hour.clamp(0, 23) as u8,
                minute: tm.tm_min.clamp(0, 59) as u8,
            }
        }
        #[cfg(windows)]
        {
            #[repr(C)]
            struct SystemTime {
                w_year: u16,
                w_month: u16,
                w_day_of_week: u16,
                w_day: u16,
                w_hour: u16,
                w_minute: u16,
                w_second: u16,
                w_milliseconds: u16,
            }
            extern "system" {
                fn GetLocalTime(lp_system_time: *mut SystemTime);
            }
            let mut st = SystemTime {
                w_year: 2026,
                w_month: 1,
                w_day_of_week: 0,
                w_day: 1,
                w_hour: 0,
                w_minute: 0,
                w_second: 0,
                w_milliseconds: 0,
            };
            unsafe { GetLocalTime(&mut st) };
            Self {
                year: st.w_year as i32,
                month: st.w_month as u32,
                day: st.w_day as u32,
                hour: st.w_hour.min(23) as u8,
                minute: st.w_minute.min(59) as u8,
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            Self {
                year: 2026,
                month: 1,
                day: 1,
                hour: 0,
                minute: 0,
            }
        }
    }
}

/// Evaluates all configurable automatic parity sync schemes:
/// - `INACTIVITY`: trigger after `inactivity_minutes` of write-idle time since the last write.
/// - `THRESHOLD_OR_DAILY`: trigger once written bytes since the last sync reach `threshold_gib`
///   AND writes have been idle for 5 minutes (so active multi-file copies finish first), OR once
///   per day at local `daily_hour:daily_minute` if any smaller writes occurred.
/// - `DAILY`: trigger at most once per day at local `daily_hour:daily_minute` — only if writes occurred;
///   if no writes occurred at the scheduled time, skip and wait for tomorrow's scheduled time.
/// - `INTERVAL`: trigger every `interval_hours:interval_minutes` after the last sync completes —
///   only if writes occurred; if no writes occurred when the interval elapses, advance to the next full interval.
/// - `MANUAL`: never auto-trigger.
pub struct AutoSyncEvaluator {
    last_cfg: Option<crate::config::AutoSyncConfig>,
    last_daily_evaluated_day: Option<(i32, u32, u32)>,
    next_interval_due: Option<Instant>,
}

impl Default for AutoSyncEvaluator {
    fn default() -> Self {
        Self::new()
    }
}

impl AutoSyncEvaluator {
    pub fn new() -> Self {
        Self {
            last_cfg: None,
            last_daily_evaluated_day: None,
            next_interval_due: None,
        }
    }

    /// Call whenever a parity sync completes (automatic or manual) so the `INTERVAL` scheme
    /// measures the next time increment from the sync's completion time.
    pub fn notify_sync_completed(&mut self, cfg: &crate::config::AutoSyncConfig, now: Instant) {
        if cfg.scheme.eq_ignore_ascii_case("INTERVAL") {
            self.next_interval_due = Some(now + Duration::from_secs(cfg.interval_secs()));
        }
    }

    /// Evaluates whether an automatic sync should start right now.
    pub fn should_start_sync(
        &mut self,
        cfg: &crate::config::AutoSyncConfig,
        has_writes: bool,
        bytes_written_since_sync: u64,
        last_write_at: Option<Instant>,
        sync_running: bool,
        now: Instant,
        local: LocalClock,
    ) -> bool {
        // Detect config changes (or initial startup) and anchor schedules cleanly
        let cfg_changed = self.last_cfg.as_ref() != Some(cfg);
        if cfg_changed {
            self.last_cfg = Some(cfg.clone());
            let target_mins = (cfg.daily_hour as u32) * 60 + (cfg.daily_minute as u32);
            if cfg.scheme.eq_ignore_ascii_case("DAILY")
                || cfg.scheme.eq_ignore_ascii_case("THRESHOLD_OR_DAILY")
            {
                // If booting or changing config after today's scheduled minute already passed,
                // mark today evaluated so we don't fire unexpectedly mid-day.
                if local.minutes_of_day() > target_mins {
                    self.last_daily_evaluated_day = Some(local.ymd());
                } else {
                    self.last_daily_evaluated_day = None;
                }
            } else {
                self.last_daily_evaluated_day = None;
            }
            if cfg.scheme.eq_ignore_ascii_case("INTERVAL") {
                self.next_interval_due = Some(now + Duration::from_secs(cfg.interval_secs()));
            } else {
                self.next_interval_due = None;
            }
        }

        if sync_running {
            return false;
        }

        match cfg.scheme.trim().to_ascii_uppercase().as_str() {
            "MANUAL" | "OFF" | "DISABLED" => false,
            "DAILY" => {
                let today = local.ymd();
                let target_mins = (cfg.daily_hour as u32) * 60 + (cfg.daily_minute as u32);
                if self.last_daily_evaluated_day != Some(today)
                    && local.minutes_of_day() >= target_mins
                {
                    // Mark today's window evaluated regardless of whether writes exist,
                    // so if clean now, no sync fires until tomorrow's scheduled time.
                    self.last_daily_evaluated_day = Some(today);
                    has_writes
                } else {
                    false
                }
            }
            "THRESHOLD_OR_DAILY" => {
                const THRESHOLD_SETTLE_SECS: u64 = 5 * 60;
                let today = local.ymd();
                let target_mins = (cfg.daily_hour as u32) * 60 + (cfg.daily_minute as u32);
                // 1. Once written bytes since last sync hit the GiB threshold, wait for 5 minutes
                //    of write-idle so active copies (e.g. a 50 GB transfer) finish before syncing.
                if has_writes && bytes_written_since_sync >= cfg.threshold_bytes() {
                    let settled = match last_write_at {
                        Some(lw) => {
                            now.saturating_duration_since(lw)
                                >= Duration::from_secs(THRESHOLD_SETTLE_SECS)
                        }
                        None => true,
                    };
                    if settled {
                        return true;
                    }
                }
                // 2. Otherwise trigger once per day at the scheduled local time if ANY writes occurred
                if self.last_daily_evaluated_day != Some(today)
                    && local.minutes_of_day() >= target_mins
                {
                    self.last_daily_evaluated_day = Some(today);
                    has_writes
                } else {
                    false
                }
            }
            "INTERVAL" => {
                let interval = Duration::from_secs(cfg.interval_secs());
                let due = match self.next_interval_due {
                    Some(d) => d,
                    None => {
                        self.next_interval_due = Some(now + interval);
                        return false;
                    }
                };
                if now >= due {
                    if has_writes {
                        // Clear due time until this sync completes and calls notify_sync_completed
                        self.next_interval_due = None;
                        true
                    } else {
                        // No writes when interval elapsed -> wait a full next interval
                        self.next_interval_due = Some(now + interval);
                        false
                    }
                } else {
                    false
                }
            }
            _ => {
                // Default: "INACTIVITY"
                if !has_writes {
                    return false;
                }
                let quiet_req = Duration::from_secs((cfg.inactivity_minutes as u64) * 60);
                match last_write_at {
                    Some(lw) => now.saturating_duration_since(lw) >= quiet_req,
                    None => true,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scheduler_never_syncs_when_clean_and_queues_writes_during_sync() {
        let t0 = Instant::now();
        let cfg = SchedulerConfig {
            write_quiet_window: Duration::from_secs(60),
            max_sync_delay: Duration::from_secs(300),
            scrub_interval: Duration::from_secs(3600),
            scrub_percent: 2.0,
        };
        let mut sched = IdleScheduler::new(cfg, t0);

        // No writes -> NEVER triggers sync, even after long idle time
        assert_eq!(sched.next_action(t0 + Duration::from_secs(600)), ScheduledAction::None);

        // Write #1 at t0 -> not quiet yet at t0 + 30s
        sched.observe_writes(1, Some(t0), t0);
        assert_eq!(sched.next_action(t0 + Duration::from_secs(30)), ScheduledAction::None);

        // Quiet for 60s -> triggers Sync!
        assert_eq!(sched.next_action(t0 + Duration::from_secs(60)), ScheduledAction::Sync);

        // Begin sync for gen=1; while syncing, Write #2 arrives at t0 + 70s!
        let snap = sched.begin_sync();
        assert_eq!(snap, 1);
        assert_eq!(sched.next_action(t0 + Duration::from_secs(70)), ScheduledAction::None);

        // Sync finishes at t0 + 80s, observing that gen=2 arrived at t0 + 70s
        sched.finish_sync(snap, 2, Some(t0 + Duration::from_secs(70)), t0 + Duration::from_secs(80));
        assert!(sched.has_pending_writes());

        // Not quiet for 60s yet since Write #2 (t0 + 70s -> t0 + 100s is only 30s quiet)
        assert_eq!(sched.next_action(t0 + Duration::from_secs(100)), ScheduledAction::None);

        // 60s after Write #2 (t0 + 130s) -> triggers next Sync cleanly!
        assert_eq!(sched.next_action(t0 + Duration::from_secs(130)), ScheduledAction::Sync);
        let snap2 = sched.begin_sync();
        sched.finish_sync(snap2, 2, Some(t0 + Duration::from_secs(70)), t0 + Duration::from_secs(135));
        assert!(!sched.has_pending_writes());

        // After all writes are synced and scrub_interval passes, rolling Scrub triggers
        assert_eq!(sched.next_action(t0 + Duration::from_secs(3700)), ScheduledAction::Scrub);
    }

    #[test]
    fn auto_sync_evaluator_all_three_schemes_respect_no_writes_rule() {
        use crate::config::AutoSyncConfig;
        let t0 = Instant::now();
        let morning = LocalClock { year: 2026, month: 12, day: 3, hour: 2, minute: 50 };
        let at_3am = LocalClock { year: 2026, month: 12, day: 3, hour: 3, minute: 0 };
        let later_same_day = LocalClock { year: 2026, month: 12, day: 3, hour: 15, minute: 0 };
        let next_day_3am = LocalClock { year: 2026, month: 12, day: 4, hour: 3, minute: 0 };

        // 1. INACTIVITY: never syncs with no writes; waits full inactivity_minutes after last write
        let mut ev = AutoSyncEvaluator::new();
        let cfg_inact = AutoSyncConfig {
            scheme: "INACTIVITY".into(),
            inactivity_minutes: 10,
            ..Default::default()
        };
        assert!(!ev.should_start_sync(&cfg_inact, false, 0, None, false, t0, morning));
        assert!(!ev.should_start_sync(&cfg_inact, true, 1024, Some(t0), false, t0 + Duration::from_secs(599), morning));
        assert!(ev.should_start_sync(&cfg_inact, true, 1024, Some(t0), false, t0 + Duration::from_secs(600), morning));

        // 2. DAILY: if no writes at 03:00, skips today and does NOT fire later that afternoon even if writes arrive!
        let mut ev_d = AutoSyncEvaluator::new();
        let cfg_daily = AutoSyncConfig {
            scheme: "DAILY".into(),
            daily_hour: 3,
            daily_minute: 0,
            ..Default::default()
        };
        assert!(!ev_d.should_start_sync(&cfg_daily, false, 0, None, false, t0, morning));
        assert!(!ev_d.should_start_sync(&cfg_daily, false, 0, None, false, t0 + Duration::from_secs(600), at_3am));
        // Writes arrive at 3:00 PM same day -> MUST wait until tomorrow 03:00!
        assert!(!ev_d.should_start_sync(&cfg_daily, true, 1024, Some(t0), false, t0 + Duration::from_secs(43200), later_same_day));
        // Tomorrow 03:00 with writes -> fires!
        assert!(ev_d.should_start_sync(&cfg_daily, true, 1024, Some(t0), false, t0 + Duration::from_secs(86400), next_day_3am));
        // Second check same day -> does not double-fire
        assert!(!ev_d.should_start_sync(&cfg_daily, true, 1024, Some(t0), false, t0 + Duration::from_secs(86460), next_day_3am));

        // 3. INTERVAL: if no writes when interval elapses, waits a full next interval before checking again
        let mut ev_i = AutoSyncEvaluator::new();
        let cfg_int = AutoSyncConfig {
            scheme: "INTERVAL".into(),
            interval_hours: 1,
            interval_minutes: 30, // 5400s
            ..Default::default()
        };
        assert!(!ev_i.should_start_sync(&cfg_int, false, 0, None, false, t0, morning));
        // At +5400s with NO writes -> skips and advances next due to +10800s!
        assert!(!ev_i.should_start_sync(&cfg_int, false, 0, None, false, t0 + Duration::from_secs(5400), morning));
        // Writes arrive at +5500s -> must NOT fire yet, must wait until +10800s!
        assert!(!ev_i.should_start_sync(&cfg_int, true, 1024, Some(t0 + Duration::from_secs(5500)), false, t0 + Duration::from_secs(5500), morning));
        // At +10800s with writes -> fires!
        assert!(ev_i.should_start_sync(&cfg_int, true, 1024, Some(t0 + Duration::from_secs(5500)), false, t0 + Duration::from_secs(10800), morning));
        // Sync completes at +11000s -> next interval due at +16400s
        ev_i.notify_sync_completed(&cfg_int, t0 + Duration::from_secs(11000));
        assert!(!ev_i.should_start_sync(&cfg_int, true, 1024, Some(t0 + Duration::from_secs(11100)), false, t0 + Duration::from_secs(16399), morning));
        assert!(ev_i.should_start_sync(&cfg_int, true, 1024, Some(t0 + Duration::from_secs(11100)), false, t0 + Duration::from_secs(16400), morning));

        // 4. THRESHOLD_OR_DAILY: ignores <20 GiB mid-day, waits 5 min write-idle after >=20 GiB, or fires at 03:00 if any writes exist
        let mut ev_t = AutoSyncEvaluator::new();
        let cfg_td = AutoSyncConfig {
            scheme: "THRESHOLD_OR_DAILY".into(),
            threshold_gib: 20,
            daily_hour: 3,
            daily_minute: 0,
            ..Default::default()
        };
        const GIB: u64 = 1024 * 1024 * 1024;
        // 0 writes at 03:00 -> skips today
        assert!(!ev_t.should_start_sync(&cfg_td, false, 0, None, false, t0, morning));
        assert!(!ev_t.should_start_sync(&cfg_td, false, 0, None, false, t0 + Duration::from_secs(600), at_3am));
        // 5 GiB written at 3:00 PM -> under 20 GiB threshold and today's 03:00 already passed -> wait!
        let write_ts = t0 + Duration::from_secs(43200);
        assert!(!ev_t.should_start_sync(&cfg_td, true, 5 * GIB, Some(write_ts), false, write_ts, later_same_day));
        // Hits 20 GiB written while still actively writing (only 2 min since last write) -> must wait!
        assert!(!ev_t.should_start_sync(&cfg_td, true, 20 * GIB, Some(write_ts), false, write_ts + Duration::from_secs(120), later_same_day));
        // 5 minutes after last write with >=20 GiB written -> triggers!
        assert!(ev_t.should_start_sync(&cfg_td, true, 20 * GIB, Some(write_ts), false, write_ts + Duration::from_secs(300), later_same_day));
        // Next day at 03:00 with only 2 GiB written -> daily catch-up triggers!
        assert!(ev_t.should_start_sync(&cfg_td, true, 2 * GIB, Some(t0), false, t0 + Duration::from_secs(86400), next_day_3am));
    }
}
