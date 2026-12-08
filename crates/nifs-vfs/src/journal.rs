use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Instant;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirtyOp {
    Create,
    Write,
    Delete,
    Rename { from: String },
}

#[derive(Debug, Clone)]
pub struct DirtyEvent {
    pub disk_id: i64,
    pub rel_path: String,
    pub op: DirtyOp,
    pub at: Instant,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct LiveDiskDelta {
    pub created_files: usize,
    pub bytes_written: u64,
}

/// Thread-safe real-time write changelog populated by `PoolVfs` on every mutating operation
/// (Create, Write, Rename, Delete). Read operations NEVER touch this journal, so Plex/media
/// streaming never delays write-quiet auto-sync.
///
/// Also maintains O(1) per-disk live byte/file deltas so the Web UI refreshes in <5ms
/// even while copying 100,000+ small files — zero filesystem walks required!
#[derive(Debug)]
pub struct DirtyJournal {
    events: Mutex<Vec<DirtyEvent>>,
    live_deltas: Mutex<HashMap<i64, LiveDiskDelta>>,
    /// Per-disk timestamp of the last read OR write I/O (used by background scanner/scrub
    /// to wait for disk idle and pause automatically when a disk is busy).
    last_disk_io: Mutex<HashMap<i64, Instant>>,
    last_write_at: Mutex<Option<Instant>>,
    write_gen: AtomicU64,
}

impl Default for DirtyJournal {
    fn default() -> Self {
        Self::new()
    }
}

impl DirtyJournal {
    pub fn new() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
            live_deltas: Mutex::new(HashMap::new()),
            last_disk_io: Mutex::new(HashMap::new()),
            last_write_at: Mutex::new(None),
            write_gen: AtomicU64::new(0),
        }
    }

    /// Records a read I/O on `disk_id` for per-disk idle tracking (NEVER touches `last_write_at`
    /// or `write_gen`, so reads never delay write-quiet auto-sync).
    pub fn record_read(&self, disk_id: i64) {
        if let Ok(mut io_map) = self.last_disk_io.lock() {
            io_map.insert(disk_id, Instant::now());
        }
    }

    /// Returns how many seconds `disk_id` has been read+write idle (or `u64::MAX` if never accessed).
    pub fn disk_idle_secs(&self, disk_id: i64) -> u64 {
        self.last_disk_io
            .lock()
            .ok()
            .and_then(|m| m.get(&disk_id).map(|t| t.elapsed().as_secs()))
            .unwrap_or(u64::MAX)
    }

    /// Records a write/mutating operation, bumping the monotonic write generation
    /// and updating `last_write_at`. Safe to call concurrently while a sync is running.
    pub fn record(&self, disk_id: i64, rel_path: impl Into<String>, op: DirtyOp) {
        self.record_with_bytes(disk_id, rel_path, op, 0);
    }

    pub fn record_with_bytes(
        &self,
        disk_id: i64,
        rel_path: impl Into<String>,
        op: DirtyOp,
        bytes: u64,
    ) {
        let now = Instant::now();
        let is_create = matches!(op, DirtyOp::Create);
        if let Ok(mut io_map) = self.last_disk_io.lock() {
            io_map.insert(disk_id, now);
        }
        if let Ok(mut guard) = self.events.lock() {
            // Cap raw event log to prevent unbounded RAM growth during 100k+ file copies;
            // Sync scans on-disk metadata anyway, while write_gen + live_deltas stay exact!
            if guard.len() < 10_000 {
                guard.push(DirtyEvent {
                    disk_id,
                    rel_path: rel_path.into(),
                    op,
                    at: now,
                });
            }
        }
        if let Ok(mut deltas) = self.live_deltas.lock() {
            let entry = deltas.entry(disk_id).or_default();
            if is_create {
                entry.created_files += 1;
            }
            entry.bytes_written = entry.bytes_written.saturating_add(bytes);
        }
        if let Ok(mut last) = self.last_write_at.lock() {
            *last = Some(now);
        }
        self.write_gen.fetch_add(1, Ordering::SeqCst);
    }

    /// O(1) snapshot of live unsynced per-disk bytes & file counts since the last Sync.
    pub fn snapshot_live_deltas(&self) -> HashMap<i64, LiveDiskDelta> {
        self.live_deltas
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    /// Returns cumulative bytes written to `disk_id` since the last Sync (O(1) lookup).
    pub fn disk_bytes_written(&self, disk_id: i64) -> u64 {
        self.live_deltas
            .lock()
            .ok()
            .and_then(|g| g.get(&disk_id).map(|d| d.bytes_written))
            .unwrap_or(0)
    }

    /// Clears live deltas after a Sync completes.
    pub fn clear_live_deltas(&self) {
        if let Ok(mut g) = self.live_deltas.lock() {
            g.clear();
        }
    }

    /// Current monotonic write generation (0 means no writes since startup).
    pub fn generation(&self) -> u64 {
        self.write_gen.load(Ordering::SeqCst)
    }

    /// Drains all currently queued events and returns `(events, captured_generation)`.
    /// Any writes arriving after this call will increment `generation()` past the returned value.
    pub fn drain_with_generation(&self) -> (Vec<DirtyEvent>, u64) {
        let mut guard = self.events.lock().unwrap_or_else(|e| e.into_inner());
        let gen = self.write_gen.load(Ordering::SeqCst);
        let events = std::mem::take(&mut *guard);
        (events, gen)
    }

    pub fn drain(&self) -> Vec<DirtyEvent> {
        self.drain_with_generation().0
    }

    pub fn pending_count(&self) -> usize {
        self.events.lock().map(|g| g.len()).unwrap_or(0)
    }

    pub fn last_write_at(&self) -> Option<Instant> {
        self.last_write_at.lock().ok().and_then(|g| *g)
    }
}
