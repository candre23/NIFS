use rusqlite::{params, Connection, OptionalExtension};
use std::path::{Path, PathBuf};
use uuid::Uuid;

use crate::config::PoolConfig;
use crate::error::{Result, NifsError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskState {
    Active,
    Draining,
    Offline,
    Retired,
}

impl DiskState {
    pub fn as_str(&self) -> &'static str {
        match self {
            DiskState::Active => "ACTIVE",
            DiskState::Draining => "DRAINING",
            DiskState::Offline => "OFFLINE",
            DiskState::Retired => "RETIRED",
        }
    }

    pub fn from_str(s: &str) -> Result<Self> {
        match s {
            "ACTIVE" => Ok(DiskState::Active),
            "DRAINING" => Ok(DiskState::Draining),
            "OFFLINE" => Ok(DiskState::Offline),
            "RETIRED" => Ok(DiskState::Retired),
            other => Err(NifsError::Config(format!("unknown disk state: {other}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StripeState {
    Clean,
    Dirty,
    Syncing,
    Degraded,
}

impl StripeState {
    pub fn as_str(&self) -> &'static str {
        match self {
            StripeState::Clean => "CLEAN",
            StripeState::Dirty => "DIRTY",
            StripeState::Syncing => "SYNCING",
            StripeState::Degraded => "DEGRADED",
        }
    }

    pub fn from_str(s: &str) -> Result<Self> {
        match s {
            "CLEAN" => Ok(StripeState::Clean),
            "DIRTY" => Ok(StripeState::Dirty),
            "SYNCING" => Ok(StripeState::Syncing),
            "DEGRADED" => Ok(StripeState::Degraded),
            other => Err(NifsError::Config(format!("unknown stripe state: {other}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkKind {
    Data,
    Parity,
}

impl ChunkKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ChunkKind::Data => "DATA",
            ChunkKind::Parity => "PARITY",
        }
    }

    pub fn from_str(s: &str) -> Result<Self> {
        match s {
            "DATA" => Ok(ChunkKind::Data),
            "PARITY" => Ok(ChunkKind::Parity),
            other => Err(NifsError::Config(format!("unknown chunk kind: {other}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileState {
    Clean,
    New,
    Modified,
    Deleted,
}

impl FileState {
    pub fn as_str(&self) -> &'static str {
        match self {
            FileState::Clean => "CLEAN",
            FileState::New => "NEW",
            FileState::Modified => "MODIFIED",
            FileState::Deleted => "DELETED",
        }
    }

    pub fn from_str(s: &str) -> Result<Self> {
        match s {
            "CLEAN" => Ok(FileState::Clean),
            "NEW" => Ok(FileState::New),
            "MODIFIED" => Ok(FileState::Modified),
            "DELETED" => Ok(FileState::Deleted),
            other => Err(NifsError::Config(format!("unknown file state: {other}"))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DiskRecord {
    pub disk_id: i64,
    pub uuid: Uuid,
    pub name: String,
    pub mount_path: PathBuf,
    pub data_root_rel: String,
    pub capacity_bytes: u64,
    pub max_fill_pct: f64,
    pub state: DiskState,
}

impl DiskRecord {
    pub fn data_root_abs(&self) -> PathBuf {
        if self.data_root_rel.is_empty() {
            self.mount_path.clone()
        } else {
            self.mount_path.join(&self.data_root_rel)
        }
    }
}

#[derive(Debug, Clone)]
pub struct StripeRecord {
    pub stripe_id: i64,
    pub data_shards: usize,
    pub parity_shards: usize,
    pub chunk_size: u64,
    pub block_size: u64,
    pub state: StripeState,
}

#[derive(Debug, Clone)]
pub struct ChunkRecord {
    pub chunk_id: i64,
    pub stripe_id: i64,
    pub slot_index: usize,
    pub kind: ChunkKind,
    pub disk_id: i64,
    pub parity_rel_path: Option<String>,
    pub used_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct FileRecord {
    pub file_id: i64,
    pub disk_id: i64,
    pub rel_path: String,
    pub size_bytes: u64,
    pub mtime_ns: i64,
    pub state: FileState,
}

#[derive(Debug, Clone)]
pub struct ExtentRecord {
    pub extent_id: i64,
    pub file_id: i64,
    pub file_offset: u64,
    pub chunk_id: i64,
    pub chunk_offset: u64,
    pub length_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct VolumeRecord {
    pub volume_id: i64,
    pub name: String,
    pub subdir_prefix: String,
    pub quota_bytes: Option<u64>,
    pub read_only: bool,
    pub placement_policy: String,
}

#[derive(Debug, Clone)]
pub struct DiskHealthRecord {
    pub disk_id: i64,
    pub device_path: Option<String>,
    pub smart_health: String,
    pub temperature_c: Option<i64>,
    pub power_on_hours: Option<u64>,
    pub reallocated_sectors: u64,
    pub pending_sectors: u64,
    pub offline_uncorrectable: u64,
    pub last_smart_at: Option<i64>,
    pub last_surface_scan_at: Option<i64>,
    pub surface_bad_sectors: u64,
    pub surface_scan_progress_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct DiskHealthAckRecord {
    pub ack_id: i64,
    pub disk_id: i64,
    pub acked_at: i64,
    pub reason: String,
    pub reallocated_sectors: u64,
    pub pending_sectors: u64,
    pub offline_uncorrectable: u64,
    pub surface_bad_sectors: u64,
}

#[derive(Debug, Clone)]
pub struct AlertRecord {
    pub alert_id: i64,
    pub disk_id: Option<i64>,
    pub severity: String,
    pub message: String,
    pub created_at: i64,
    pub acknowledged: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DiskFileSummary {
    pub indexed_file_bytes: u64,
    pub unsynced_files: usize,
    pub unsynced_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DiskChunkSummary {
    pub data_chunks: usize,
    pub parity_chunks: usize,
    pub synced_data_bytes: u64,
    pub parity_bytes: u64,
}

pub struct MetadataDb {
    conn: Connection,
}

impl MetadataDb {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_secs(120))?;
        conn.pragma_update(None, "foreign_keys", "ON")?;

        // Check via pure read-only queries whether schema + WAL + migrations are already applied.
        // Skipping DDL on subsequent opens prevents readers (like Web UI /api/state) from taking
        // a SQLite write lock while a background sync or scan holds a write transaction!
        let has_event_logs: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='event_logs'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let has_dirty_ranges: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='stripe_dirty_ranges'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let has_health_acks: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='disk_health_acks'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let (has_poh_col, has_scan_prog_col): (bool, bool) = if has_event_logs > 0 {
            let mut stmt = conn.prepare("PRAGMA table_info(disk_health)")?;
            let cols: Vec<String> = stmt
                .query_map([], |r| r.get::<_, String>(1))?
                .filter_map(|x| x.ok())
                .collect();
            (
                cols.iter().any(|c| c == "power_on_hours"),
                cols.iter().any(|c| c == "surface_scan_progress_bytes"),
            )
        } else {
            (false, false)
        };

        let db = Self { conn };
        if has_event_logs == 0
            || has_dirty_ranges == 0
            || has_health_acks == 0
            || !has_poh_col
            || !has_scan_prog_col
        {
            db.conn.pragma_update(None, "journal_mode", "WAL")?;
            db.conn.pragma_update(None, "synchronous", "NORMAL")?;
            db.init_schema()?;
            if !has_poh_col {
                let _ = db
                    .conn
                    .execute("ALTER TABLE disk_health ADD COLUMN power_on_hours INTEGER", []);
            }
            if !has_scan_prog_col {
                let _ = db.conn.execute(
                    "ALTER TABLE disk_health ADD COLUMN surface_scan_progress_bytes INTEGER NOT NULL DEFAULT 0",
                    [],
                );
            }
        }
        Ok(db)
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    fn init_schema(&self) -> Result<()> {
        self.conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS pool_meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS disks (
                disk_id        INTEGER PRIMARY KEY AUTOINCREMENT,
                uuid           TEXT NOT NULL UNIQUE,
                name           TEXT NOT NULL UNIQUE,
                mount_path     TEXT NOT NULL,
                data_root_rel  TEXT NOT NULL,
                capacity_bytes INTEGER NOT NULL,
                max_fill_pct   REAL NOT NULL,
                state          TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS stripes (
                stripe_id       INTEGER PRIMARY KEY AUTOINCREMENT,
                data_shards     INTEGER NOT NULL,
                parity_shards   INTEGER NOT NULL,
                chunk_size      INTEGER NOT NULL,
                block_size      INTEGER NOT NULL,
                state           TEXT NOT NULL,
                last_synced_at  INTEGER,
                last_scrubbed_at INTEGER
            );

            CREATE TABLE IF NOT EXISTS stripe_dirty_ranges (
                stripe_id       INTEGER NOT NULL REFERENCES stripes(stripe_id) ON DELETE CASCADE,
                start_block     INTEGER NOT NULL,
                end_block       INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_stripe_dirty_ranges_stripe ON stripe_dirty_ranges(stripe_id);

            CREATE TABLE IF NOT EXISTS chunks (
                chunk_id        INTEGER PRIMARY KEY AUTOINCREMENT,
                stripe_id       INTEGER NOT NULL REFERENCES stripes(stripe_id) ON DELETE CASCADE,
                slot_index      INTEGER NOT NULL,
                kind            TEXT NOT NULL,
                disk_id         INTEGER NOT NULL REFERENCES disks(disk_id),
                parity_rel_path TEXT,
                used_bytes      INTEGER NOT NULL DEFAULT 0,
                UNIQUE(stripe_id, slot_index),
                UNIQUE(stripe_id, disk_id)
            );

            CREATE TABLE IF NOT EXISTS files (
                file_id    INTEGER PRIMARY KEY AUTOINCREMENT,
                disk_id    INTEGER NOT NULL REFERENCES disks(disk_id),
                rel_path   TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                mtime_ns   INTEGER NOT NULL,
                state      TEXT NOT NULL,
                UNIQUE(disk_id, rel_path)
            );

            CREATE TABLE IF NOT EXISTS file_extents (
                extent_id    INTEGER PRIMARY KEY AUTOINCREMENT,
                file_id      INTEGER NOT NULL REFERENCES files(file_id) ON DELETE CASCADE,
                file_offset  INTEGER NOT NULL,
                chunk_id     INTEGER NOT NULL REFERENCES chunks(chunk_id) ON DELETE CASCADE,
                chunk_offset INTEGER NOT NULL,
                length_bytes INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS block_hashes (
                chunk_id    INTEGER NOT NULL REFERENCES chunks(chunk_id) ON DELETE CASCADE,
                block_index INTEGER NOT NULL,
                blake3_hash BLOB NOT NULL,
                PRIMARY KEY (chunk_id, block_index)
            );

            CREATE TABLE IF NOT EXISTS volumes (
                volume_id        INTEGER PRIMARY KEY AUTOINCREMENT,
                name             TEXT NOT NULL UNIQUE,
                subdir_prefix    TEXT NOT NULL DEFAULT '',
                quota_bytes      INTEGER,
                read_only        INTEGER NOT NULL DEFAULT 0,
                placement_policy TEXT NOT NULL DEFAULT 'MOST_FREE'
            );

            CREATE TABLE IF NOT EXISTS disk_health (
                disk_id               INTEGER PRIMARY KEY REFERENCES disks(disk_id) ON DELETE CASCADE,
                device_path           TEXT,
                smart_health          TEXT NOT NULL DEFAULT 'UNKNOWN',
                temperature_c         INTEGER,
                power_on_hours        INTEGER,
                reallocated_sectors   INTEGER NOT NULL DEFAULT 0,
                pending_sectors       INTEGER NOT NULL DEFAULT 0,
                offline_uncorrectable INTEGER NOT NULL DEFAULT 0,
                last_smart_at         INTEGER,
                last_surface_scan_at        INTEGER,
                surface_bad_sectors         INTEGER NOT NULL DEFAULT 0,
                surface_scan_progress_bytes INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS disk_health_acks (
                ack_id                INTEGER PRIMARY KEY AUTOINCREMENT,
                disk_id               INTEGER NOT NULL REFERENCES disks(disk_id) ON DELETE CASCADE,
                acked_at              INTEGER NOT NULL,
                reason                TEXT NOT NULL,
                reallocated_sectors   INTEGER NOT NULL DEFAULT 0,
                pending_sectors       INTEGER NOT NULL DEFAULT 0,
                offline_uncorrectable INTEGER NOT NULL DEFAULT 0,
                surface_bad_sectors   INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS alerts (
                alert_id     INTEGER PRIMARY KEY AUTOINCREMENT,
                disk_id      INTEGER REFERENCES disks(disk_id) ON DELETE SET NULL,
                severity     TEXT NOT NULL,
                message      TEXT NOT NULL,
                created_at   INTEGER NOT NULL,
                acknowledged INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS event_logs (
                log_id       INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at   INTEGER NOT NULL,
                level        TEXT NOT NULL,
                category     TEXT NOT NULL,
                message      TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_files_rel_path ON files(rel_path);

            CREATE INDEX IF NOT EXISTS idx_chunks_disk ON chunks(disk_id);
            CREATE INDEX IF NOT EXISTS idx_extents_chunk ON file_extents(chunk_id, chunk_offset);
            CREATE INDEX IF NOT EXISTS idx_extents_file ON file_extents(file_id);
            CREATE INDEX IF NOT EXISTS idx_files_state ON files(state);
            ",
        )?;
        Ok(())
    }

    pub fn save_config(&self, cfg: &PoolConfig) -> Result<()> {
        let json = serde_json::to_string(cfg)?;
        self.conn.execute(
            "INSERT INTO pool_meta(key, value) VALUES ('config', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![json],
        )?;
        Ok(())
    }

    pub fn load_config(&self) -> Result<Option<PoolConfig>> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM pool_meta WHERE key = 'config'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        match raw {
            Some(s) => Ok(Some(serde_json::from_str(&s)?)),
            None => Ok(None),
        }
    }

    pub fn insert_disk(
        &self,
        uuid: Uuid,
        name: &str,
        mount_path: &Path,
        data_root_rel: &str,
        capacity_bytes: u64,
        max_fill_pct: f64,
    ) -> Result<DiskRecord> {
        self.conn.execute(
            "INSERT INTO disks (uuid, name, mount_path, data_root_rel, capacity_bytes, max_fill_pct, state)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                uuid.to_string(),
                name,
                mount_path.to_string_lossy().as_ref(),
                data_root_rel,
                capacity_bytes as i64,
                max_fill_pct,
                DiskState::Active.as_str(),
            ],
        )?;
        let id = self.conn.last_insert_rowid();
        Ok(DiskRecord {
            disk_id: id,
            uuid,
            name: name.to_string(),
            mount_path: mount_path.to_path_buf(),
            data_root_rel: data_root_rel.to_string(),
            capacity_bytes,
            max_fill_pct,
            state: DiskState::Active,
        })
    }

    pub fn list_disks(&self) -> Result<Vec<DiskRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT disk_id, uuid, name, mount_path, data_root_rel, capacity_bytes, max_fill_pct, state
             FROM disks ORDER BY disk_id",
        )?;
        let rows = stmt.query_map([], |r| {
            let uuid_s: String = r.get(1)?;
            let mount_s: String = r.get(3)?;
            let state_s: String = r.get(7)?;
            Ok((
                r.get::<_, i64>(0)?,
                uuid_s,
                r.get::<_, String>(2)?,
                mount_s,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)? as u64,
                r.get::<_, f64>(6)?,
                state_s,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (disk_id, uuid_s, name, mount_s, data_root_rel, capacity_bytes, max_fill_pct, state_s) = row?;
            let uuid = Uuid::parse_str(&uuid_s)
                .map_err(|e| NifsError::Disk(format!("invalid disk uuid {uuid_s}: {e}")))?;
            out.push(DiskRecord {
                disk_id,
                uuid,
                name,
                mount_path: PathBuf::from(mount_s),
                data_root_rel,
                capacity_bytes,
                max_fill_pct,
                state: DiskState::from_str(&state_s)?,
            });
        }
        Ok(out)
    }

    pub fn get_disk_by_name(&self, name: &str) -> Result<Option<DiskRecord>> {
        Ok(self.list_disks()?.into_iter().find(|d| d.name == name))
    }

    pub fn set_disk_state(&self, disk_id: i64, state: DiskState) -> Result<()> {
        self.conn.execute(
            "UPDATE disks SET state = ?1 WHERE disk_id = ?2",
            params![state.as_str(), disk_id],
        )?;
        Ok(())
    }

    pub fn create_stripe(
        &self,
        data_shards: usize,
        parity_shards: usize,
        chunk_size: u64,
        block_size: u64,
    ) -> Result<StripeRecord> {
        self.conn.execute(
            "INSERT INTO stripes (data_shards, parity_shards, chunk_size, block_size, state)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                data_shards as i64,
                parity_shards as i64,
                chunk_size as i64,
                block_size as i64,
                StripeState::Dirty.as_str(),
            ],
        )?;
        let stripe_id = self.conn.last_insert_rowid();
        Ok(StripeRecord {
            stripe_id,
            data_shards,
            parity_shards,
            chunk_size,
            block_size,
            state: StripeState::Dirty,
        })
    }

    pub fn list_stripes(&self) -> Result<Vec<StripeRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT stripe_id, data_shards, parity_shards, chunk_size, block_size, state
             FROM stripes ORDER BY stripe_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)? as usize,
                r.get::<_, i64>(2)? as usize,
                r.get::<_, i64>(3)? as u64,
                r.get::<_, i64>(4)? as u64,
                r.get::<_, String>(5)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (stripe_id, data_shards, parity_shards, chunk_size, block_size, state_s) = row?;
            out.push(StripeRecord {
                stripe_id,
                data_shards,
                parity_shards,
                chunk_size,
                block_size,
                state: StripeState::from_str(&state_s)?,
            });
        }
        Ok(out)
    }

    /// Lists CLEAN stripes ordered by oldest `last_scrubbed_at` first (never-scrubbed first)
    /// for rolling partial scrubs.
    pub fn list_clean_stripes_for_scrub(&self) -> Result<Vec<StripeRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT stripe_id, data_shards, parity_shards, chunk_size, block_size, state
             FROM stripes
             WHERE state = 'CLEAN'
             ORDER BY COALESCE(last_scrubbed_at, 0) ASC, stripe_id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)? as usize,
                r.get::<_, i64>(2)? as usize,
                r.get::<_, i64>(3)? as u64,
                r.get::<_, i64>(4)? as u64,
                r.get::<_, String>(5)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (stripe_id, data_shards, parity_shards, chunk_size, block_size, state_s) = row?;
            out.push(StripeRecord {
                stripe_id,
                data_shards,
                parity_shards,
                chunk_size,
                block_size,
                state: StripeState::from_str(&state_s)?,
            });
        }
        Ok(out)
    }

    pub fn set_stripe_state(&self, stripe_id: i64, state: StripeState) -> Result<()> {
        self.conn.execute(
            "UPDATE stripes SET state = ?1 WHERE stripe_id = ?2",
            params![state.as_str(), stripe_id],
        )?;
        Ok(())
    }

    pub fn mark_stripe_synced(&self, stripe_id: i64, unix_ts: i64) -> Result<()> {
        self.conn.execute(
            "DELETE FROM stripe_dirty_ranges WHERE stripe_id = ?1",
            params![stripe_id],
        )?;
        self.conn.execute(
            "UPDATE stripes SET state = 'CLEAN', last_synced_at = ?1 WHERE stripe_id = ?2",
            params![unix_ts, stripe_id],
        )?;
        Ok(())
    }

    /// Marks `[start_block, end_block)` dirty on `stripe_id` for fast incremental partial-stripe sync.
    /// Safety invariant: if `stripe_id` is ALREADY `DIRTY` with 0 recorded ranges (full-stripe dirty)
    /// or `SYNCING`, we NEVER downgrade it to a partial range — it stays full-stripe dirty.
    pub fn mark_stripe_range_dirty(
        &self,
        stripe_id: i64,
        start_block: u64,
        end_block: u64,
    ) -> Result<()> {
        if end_block <= start_block {
            return Ok(());
        }
        let state_str: Option<String> = self
            .conn
            .query_row(
                "SELECT state FROM stripes WHERE stripe_id = ?1",
                params![stripe_id],
                |r| r.get(0),
            )
            .optional()?;
        match state_str.as_deref() {
            Some("CLEAN") => {
                self.conn.execute(
                    "DELETE FROM stripe_dirty_ranges WHERE stripe_id = ?1",
                    params![stripe_id],
                )?;
                self.conn.execute(
                    "UPDATE stripes SET state = 'DIRTY' WHERE stripe_id = ?1",
                    params![stripe_id],
                )?;
                self.conn.execute(
                    "INSERT INTO stripe_dirty_ranges (stripe_id, start_block, end_block) VALUES (?1, ?2, ?3)",
                    params![stripe_id, start_block as i64, end_block as i64],
                )?;
            }
            Some("DIRTY") => {
                let existing: i64 = self.conn.query_row(
                    "SELECT COUNT(*) FROM stripe_dirty_ranges WHERE stripe_id = ?1",
                    params![stripe_id],
                    |r| r.get(0),
                )?;
                if existing > 0 {
                    self.conn.execute(
                        "INSERT INTO stripe_dirty_ranges (stripe_id, start_block, end_block) VALUES (?1, ?2, ?3)",
                        params![stripe_id, start_block as i64, end_block as i64],
                    )?;
                }
                // If existing == 0, stripe is already marked full-dirty; keep it full-dirty!
            }
            _ => {}
        }
        Ok(())
    }

    /// Forces a full-stripe parity recompute on `stripe_id` (clears any partial dirty ranges).
    pub fn mark_stripe_full_dirty(&self, stripe_id: i64) -> Result<()> {
        self.conn.execute(
            "DELETE FROM stripe_dirty_ranges WHERE stripe_id = ?1",
            params![stripe_id],
        )?;
        self.conn.execute(
            "UPDATE stripes SET state = 'DIRTY' WHERE stripe_id = ?1",
            params![stripe_id],
        )?;
        Ok(())
    }

    /// Returns merged, sorted dirty block ranges `[start, end)` clamped to `num_blocks`,
    /// or `Ok(None)` if this stripe requires a full-stripe parity recompute.
    pub fn get_stripe_dirty_ranges(
        &self,
        stripe_id: i64,
        num_blocks: u64,
    ) -> Result<Option<Vec<(u64, u64)>>> {
        let mut stmt = self.conn.prepare(
            "SELECT start_block, end_block
             FROM stripe_dirty_ranges
             WHERE stripe_id = ?1
             ORDER BY start_block ASC, end_block ASC",
        )?;
        let raw: Vec<(u64, u64)> = stmt
            .query_map(params![stripe_id], |r| {
                Ok((
                    r.get::<_, i64>(0)?.max(0) as u64,
                    r.get::<_, i64>(1)?.max(0) as u64,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if raw.is_empty() {
            return Ok(None);
        }
        let mut merged: Vec<(u64, u64)> = Vec::new();
        for (s, e) in raw {
            let s = s.min(num_blocks);
            let e = e.min(num_blocks);
            if e <= s {
                continue;
            }
            if let Some(last) = merged.last_mut() {
                if s <= last.1 {
                    last.1 = last.1.max(e);
                    continue;
                }
            }
            merged.push((s, e));
        }
        Ok(Some(merged))
    }

    pub fn mark_stripe_scrubbed(&self, stripe_id: i64, unix_ts: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE stripes SET last_scrubbed_at = ?1 WHERE stripe_id = ?2",
            params![unix_ts, stripe_id],
        )?;
        Ok(())
    }

    pub fn update_stripe_parity_shards(&self, stripe_id: i64, parity_shards: usize) -> Result<()> {
        self.conn.execute(
            "DELETE FROM stripe_dirty_ranges WHERE stripe_id = ?1",
            params![stripe_id],
        )?;
        self.conn.execute(
            "UPDATE stripes SET parity_shards = ?1, state = 'DIRTY' WHERE stripe_id = ?2",
            params![parity_shards as i64, stripe_id],
        )?;
        Ok(())
    }

    pub fn insert_chunk(
        &self,
        stripe_id: i64,
        slot_index: usize,
        kind: ChunkKind,
        disk_id: i64,
        parity_rel_path: Option<&str>,
    ) -> Result<ChunkRecord> {
        self.conn.execute(
            "INSERT INTO chunks (stripe_id, slot_index, kind, disk_id, parity_rel_path, used_bytes)
             VALUES (?1, ?2, ?3, ?4, ?5, 0)",
            params![
                stripe_id,
                slot_index as i64,
                kind.as_str(),
                disk_id,
                parity_rel_path,
            ],
        )?;
        let chunk_id = self.conn.last_insert_rowid();
        Ok(ChunkRecord {
            chunk_id,
            stripe_id,
            slot_index,
            kind,
            disk_id,
            parity_rel_path: parity_rel_path.map(str::to_string),
            used_bytes: 0,
        })
    }

    pub fn list_chunks_for_stripe(&self, stripe_id: i64) -> Result<Vec<ChunkRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT chunk_id, stripe_id, slot_index, kind, disk_id, parity_rel_path, used_bytes
             FROM chunks WHERE stripe_id = ?1 ORDER BY slot_index",
        )?;
        let rows = stmt.query_map(params![stripe_id], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)? as usize,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, i64>(6)? as u64,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (chunk_id, stripe_id, slot_index, kind_s, disk_id, parity_rel_path, used_bytes) = row?;
            out.push(ChunkRecord {
                chunk_id,
                stripe_id,
                slot_index,
                kind: ChunkKind::from_str(&kind_s)?,
                disk_id,
                parity_rel_path,
                used_bytes,
            });
        }
        Ok(out)
    }

    pub fn list_chunks_for_disk(&self, disk_id: i64) -> Result<Vec<ChunkRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT chunk_id, stripe_id, slot_index, kind, disk_id, parity_rel_path, used_bytes
             FROM chunks WHERE disk_id = ?1 ORDER BY stripe_id, slot_index",
        )?;
        let rows = stmt.query_map(params![disk_id], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)? as usize,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, i64>(6)? as u64,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (chunk_id, stripe_id, slot_index, kind_s, disk_id, parity_rel_path, used_bytes) = row?;
            out.push(ChunkRecord {
                chunk_id,
                stripe_id,
                slot_index,
                kind: ChunkKind::from_str(&kind_s)?,
                disk_id,
                parity_rel_path,
                used_bytes,
            });
        }
        Ok(out)
    }

    pub fn update_chunk_used_bytes(&self, chunk_id: i64, used_bytes: u64) -> Result<()> {
        self.conn.execute(
            "UPDATE chunks SET used_bytes = ?1 WHERE chunk_id = ?2",
            params![used_bytes as i64, chunk_id],
        )?;
        Ok(())
    }

    pub fn update_chunk_disk(&self, chunk_id: i64, new_disk_id: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE chunks SET disk_id = ?1 WHERE chunk_id = ?2",
            params![new_disk_id, chunk_id],
        )?;
        Ok(())
    }

    pub fn disk_allocated_bytes(&self, disk_id: i64) -> Result<u64> {
        let total: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(used_bytes), 0) FROM chunks WHERE disk_id = ?1",
            params![disk_id],
            |r| r.get(0),
        )?;
        Ok(total as u64)
    }

    pub fn upsert_file(
        &self,
        disk_id: i64,
        rel_path: &str,
        size_bytes: u64,
        mtime_ns: i64,
        state: FileState,
    ) -> Result<i64> {
        self.conn.execute(
            "INSERT INTO files (disk_id, rel_path, size_bytes, mtime_ns, state)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(disk_id, rel_path) DO UPDATE SET
               size_bytes = excluded.size_bytes,
               mtime_ns = excluded.mtime_ns,
               state = excluded.state",
            params![disk_id, rel_path, size_bytes as i64, mtime_ns, state.as_str()],
        )?;
        let id: i64 = self.conn.query_row(
            "SELECT file_id FROM files WHERE disk_id = ?1 AND rel_path = ?2",
            params![disk_id, rel_path],
            |r| r.get(0),
        )?;
        Ok(id)
    }

    pub fn list_files_for_disk(&self, disk_id: i64) -> Result<Vec<FileRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT file_id, disk_id, rel_path, size_bytes, mtime_ns, state
             FROM files WHERE disk_id = ?1 ORDER BY file_id",
        )?;
        let rows = stmt.query_map(params![disk_id], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)? as u64,
                r.get::<_, i64>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (file_id, disk_id, rel_path, size_bytes, mtime_ns, state_s) = row?;
            out.push(FileRecord {
                file_id,
                disk_id,
                rel_path,
                size_bytes,
                mtime_ns,
                state: FileState::from_str(&state_s)?,
            });
        }
        Ok(out)
    }

    /// Fast single-query per-disk file byte & unsynced count summary (avoids loading millions of rows).
    pub fn summarize_files_by_disk(&self) -> Result<std::collections::HashMap<i64, DiskFileSummary>> {
        let mut stmt = self.conn.prepare(
            "SELECT disk_id,
                    COALESCE(SUM(CASE WHEN state != 'DELETED' THEN size_bytes ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN state IN ('NEW', 'MODIFIED') THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN state IN ('NEW', 'MODIFIED') THEN size_bytes ELSE 0 END), 0)
             FROM files
             GROUP BY disk_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                DiskFileSummary {
                    indexed_file_bytes: r.get::<_, i64>(1)?.max(0) as u64,
                    unsynced_files: r.get::<_, i64>(2)?.max(0) as usize,
                    unsynced_bytes: r.get::<_, i64>(3)?.max(0) as u64,
                },
            ))
        })?;
        let mut map = std::collections::HashMap::new();
        for row in rows {
            let (did, summary) = row?;
            map.insert(did, summary);
        }
        Ok(map)
    }

    /// Fast single-query per-disk chunk count & byte summary.
    pub fn summarize_chunks_by_disk(&self) -> Result<std::collections::HashMap<i64, DiskChunkSummary>> {
        let mut stmt = self.conn.prepare(
            "SELECT disk_id,
                    COALESCE(SUM(CASE WHEN kind = 'DATA' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN kind = 'PARITY' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN kind = 'DATA' THEN used_bytes ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN kind = 'PARITY' THEN used_bytes ELSE 0 END), 0)
             FROM chunks
             GROUP BY disk_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                DiskChunkSummary {
                    data_chunks: r.get::<_, i64>(1)?.max(0) as usize,
                    parity_chunks: r.get::<_, i64>(2)?.max(0) as usize,
                    synced_data_bytes: r.get::<_, i64>(3)?.max(0) as u64,
                    parity_bytes: r.get::<_, i64>(4)?.max(0) as u64,
                },
            ))
        })?;
        let mut map = std::collections::HashMap::new();
        for row in rows {
            let (did, summary) = row?;
            map.insert(did, summary);
        }
        Ok(map)
    }

    /// Lists only files matching the given states (uses `idx_files_state` instead of full table scans).
    pub fn list_files_by_states(&self, states: &[FileState]) -> Result<Vec<FileRecord>> {
        if states.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders: Vec<String> = (1..=states.len()).map(|i| format!("?{i}")).collect();
        let sql = format!(
            "SELECT file_id, disk_id, rel_path, size_bytes, mtime_ns, state
             FROM files WHERE state IN ({}) ORDER BY disk_id, file_id",
            placeholders.join(",")
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let state_strs: Vec<&str> = states.iter().map(|s| s.as_str()).collect();
        let rows = stmt.query_map(rusqlite::params_from_iter(state_strs), |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)? as u64,
                r.get::<_, i64>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (file_id, disk_id, rel_path, size_bytes, mtime_ns, state_s) = row?;
            out.push(FileRecord {
                file_id,
                disk_id,
                rel_path,
                size_bytes,
                mtime_ns,
                state: FileState::from_str(&state_s)?,
            });
        }
        Ok(out)
    }

    /// Lists MODIFIED files plus NEW files that do NOT yet have any extents allocated in `file_extents`.
    /// When resuming an interrupted sync, already-allocated NEW files are skipped in O(1)!
    pub fn list_unallocated_new_and_modified_files(&self) -> Result<Vec<FileRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT f.file_id, f.disk_id, f.rel_path, f.size_bytes, f.mtime_ns, f.state
             FROM files f
             WHERE f.state = 'MODIFIED'
                OR (f.state = 'NEW' AND NOT EXISTS (
                    SELECT 1 FROM file_extents e WHERE e.file_id = f.file_id
                ))
             ORDER BY f.disk_id, f.file_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)? as u64,
                r.get::<_, i64>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (file_id, disk_id, rel_path, size_bytes, mtime_ns, state_s) = row?;
            out.push(FileRecord {
                file_id,
                disk_id,
                rel_path,
                size_bytes,
                mtime_ns,
                state: FileState::from_str(&state_s)?,
            });
        }
        Ok(out)
    }

    pub fn get_file(&self, file_id: i64) -> Result<Option<FileRecord>> {
        let row = self
            .conn
            .query_row(
                "SELECT file_id, disk_id, rel_path, size_bytes, mtime_ns, state
                 FROM files WHERE file_id = ?1",
                params![file_id],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)? as u64,
                        r.get::<_, i64>(4)?,
                        r.get::<_, String>(5)?,
                    ))
                },
            )
            .optional()?;
        match row {
            Some((file_id, disk_id, rel_path, size_bytes, mtime_ns, state_s)) => Ok(Some(FileRecord {
                file_id,
                disk_id,
                rel_path,
                size_bytes,
                mtime_ns,
                state: FileState::from_str(&state_s)?,
            })),
            None => Ok(None),
        }
    }

    pub fn set_file_state(&self, file_id: i64, state: FileState) -> Result<()> {
        self.conn.execute(
            "UPDATE files SET state = ?1 WHERE file_id = ?2",
            params![state.as_str(), file_id],
        )?;
        Ok(())
    }

    /// Updates a file's relative path in-place on the same disk (zero-recalc move/rename).
    /// Preserves `file_id`, `state`, and all `file_extents` without invalidating parity.
    pub fn rename_file_path(&self, file_id: i64, new_rel_path: &str) -> Result<()> {
        let mut stmt = self
            .conn
            .prepare_cached("UPDATE files SET rel_path = ?1 WHERE file_id = ?2")?;
        stmt.execute(params![new_rel_path, file_id])?;
        Ok(())
    }

    pub fn delete_file_record(&self, file_id: i64) -> Result<()> {
        self.conn.execute("DELETE FROM files WHERE file_id = ?1", params![file_id])?;
        Ok(())
    }

    pub fn insert_extent(
        &self,
        file_id: i64,
        file_offset: u64,
        chunk_id: i64,
        chunk_offset: u64,
        length_bytes: u64,
    ) -> Result<i64> {
        self.conn.execute(
            "INSERT INTO file_extents (file_id, file_offset, chunk_id, chunk_offset, length_bytes)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                file_id,
                file_offset as i64,
                chunk_id,
                chunk_offset as i64,
                length_bytes as i64,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Deletes all extents for `file_id`, returning `(stripe_id, chunk_offset, length_bytes)`
    /// for each removed extent so the allocator can record exact dirty block ranges.
    pub fn delete_extents_for_file_with_ranges(&self, file_id: i64) -> Result<Vec<(i64, u64, u64)>> {
        let mut stmt = self.conn.prepare(
            "SELECT c.stripe_id, fe.chunk_offset, fe.length_bytes
             FROM file_extents fe
             JOIN chunks c ON c.chunk_id = fe.chunk_id
             WHERE fe.file_id = ?1",
        )?;
        let rows: Vec<(i64, u64, u64)> = stmt
            .query_map(params![file_id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?.max(0) as u64,
                    r.get::<_, i64>(2)?.max(0) as u64,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        self.conn.execute(
            "DELETE FROM file_extents WHERE file_id = ?1",
            params![file_id],
        )?;
        Ok(rows)
    }

    /// Removes DATA chunks that have zero `file_extents`, recalculates `used_bytes` for
    /// partially-emptied DATA chunks, and deletes any stripes that have zero DATA chunks left
    /// (returning the `(disk_id, parity_rel_path)` of any `.poolpar` files to unlink on disk).
    pub fn prune_empty_chunks_and_stripes(&self) -> Result<(usize, Vec<(i64, String)>)> {
        // 1. Delete DATA chunks that no longer have any file extents
        self.conn.execute(
            "DELETE FROM chunks
             WHERE kind = 'DATA'
               AND NOT EXISTS (
                   SELECT 1 FROM file_extents fe WHERE fe.chunk_id = chunks.chunk_id
               )",
            [],
        )?;

        // 2. Collect any .poolpar files belonging to stripes that now have zero DATA chunks
        let mut stmt = self.conn.prepare(
            "SELECT c.disk_id, c.parity_rel_path
             FROM chunks c
             WHERE c.kind = 'PARITY'
               AND c.parity_rel_path IS NOT NULL
               AND NOT EXISTS (
                   SELECT 1 FROM chunks d
                   WHERE d.stripe_id = c.stripe_id AND d.kind = 'DATA'
               )",
        )?;
        let parity_files: Vec<(i64, String)> = stmt
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        // 3. Delete stripes that have zero DATA chunks left (ON DELETE CASCADE removes their PARITY chunks)
        let pruned_stripes = self.conn.execute(
            "DELETE FROM stripes
             WHERE NOT EXISTS (
                 SELECT 1 FROM chunks c
                 WHERE c.stripe_id = stripes.stripe_id AND c.kind = 'DATA'
             )",
            [],
        )?;

        Ok((pruned_stripes, parity_files))
    }

    /// Atomically clears all stripe, chunk, extent, and block-hash metadata and marks all
    /// non-deleted files as `NEW` so the next Sync allocates and computes parity cleanly from
    /// scratch. Leaves disks, pool config, volumes, health, alerts, and logs completely intact.
    /// Returns `(stripes_cleared, parity_chunks_cleared)`.
    pub fn reset_all_parity_metadata(&self) -> Result<(usize, usize)> {
        self.conn.execute_batch("BEGIN IMMEDIATE")?;
        let res: Result<(usize, usize)> = (|| {
            let stripes_cleared: i64 =
                self.conn
                    .query_row("SELECT COUNT(*) FROM stripes", [], |r| r.get(0))?;
            let parity_chunks_cleared: i64 = self.conn.query_row(
                "SELECT COUNT(*) FROM chunks WHERE kind = 'PARITY'",
                [],
                |r| r.get(0),
            )?;
            self.conn.execute("DELETE FROM block_hashes", [])?;
            self.conn.execute("DELETE FROM file_extents", [])?;
            self.conn.execute("DELETE FROM chunks", [])?;
            self.conn.execute("DELETE FROM stripes", [])?;
            self.conn.execute(
                "UPDATE files SET state = 'NEW' WHERE state != 'DELETED'",
                [],
            )?;
            Ok((stripes_cleared.max(0) as usize, parity_chunks_cleared.max(0) as usize))
        })();
        match res {
            Ok(counts) => {
                self.conn.execute_batch("COMMIT")?;
                Ok(counts)
            }
            Err(e) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    pub fn list_extents_for_chunk(&self, chunk_id: i64) -> Result<Vec<ExtentRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT extent_id, file_id, file_offset, chunk_id, chunk_offset, length_bytes
             FROM file_extents WHERE chunk_id = ?1 ORDER BY chunk_offset",
        )?;
        let rows = stmt.query_map(params![chunk_id], |r| {
            Ok(ExtentRecord {
                extent_id: r.get(0)?,
                file_id: r.get(1)?,
                file_offset: r.get::<_, i64>(2)? as u64,
                chunk_id: r.get(3)?,
                chunk_offset: r.get::<_, i64>(4)? as u64,
                length_bytes: r.get::<_, i64>(5)? as u64,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn list_extents_for_file(&self, file_id: i64) -> Result<Vec<ExtentRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT extent_id, file_id, file_offset, chunk_id, chunk_offset, length_bytes
             FROM file_extents WHERE file_id = ?1 ORDER BY file_offset",
        )?;
        let rows = stmt.query_map(params![file_id], |r| {
            Ok(ExtentRecord {
                extent_id: r.get(0)?,
                file_id: r.get(1)?,
                file_offset: r.get::<_, i64>(2)? as u64,
                chunk_id: r.get(3)?,
                chunk_offset: r.get::<_, i64>(4)? as u64,
                length_bytes: r.get::<_, i64>(5)? as u64,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Lists a file's extents along with each extent's parent `stripe_id`, ordered by `file_offset`.
    pub fn list_extents_with_stripe_for_file(
        &self,
        file_id: i64,
    ) -> Result<Vec<(ExtentRecord, i64)>> {
        let mut stmt = self.conn.prepare(
            "SELECT e.extent_id, e.file_id, e.file_offset, e.chunk_id, e.chunk_offset,
                    e.length_bytes, c.stripe_id
             FROM file_extents e
             JOIN chunks c ON c.chunk_id = e.chunk_id
             WHERE e.file_id = ?1
             ORDER BY e.file_offset",
        )?;
        let rows = stmt.query_map(params![file_id], |r| {
            Ok((
                ExtentRecord {
                    extent_id: r.get(0)?,
                    file_id: r.get(1)?,
                    file_offset: r.get::<_, i64>(2)? as u64,
                    chunk_id: r.get(3)?,
                    chunk_offset: r.get::<_, i64>(4)? as u64,
                    length_bytes: r.get::<_, i64>(5)? as u64,
                },
                r.get::<_, i64>(6)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn update_extent_length(&self, extent_id: i64, new_length: u64) -> Result<()> {
        self.conn.execute(
            "UPDATE file_extents SET length_bytes = ?1 WHERE extent_id = ?2",
            params![new_length as i64, extent_id],
        )?;
        Ok(())
    }

    pub fn delete_extent_by_id(&self, extent_id: i64) -> Result<()> {
        self.conn.execute(
            "DELETE FROM file_extents WHERE extent_id = ?1",
            params![extent_id],
        )?;
        Ok(())
    }

    /// Searches non-deleted indexed files by exact `rel_path`, `%/rel_path` suffix, or substring.
    pub fn find_files_matching(
        &self,
        candidate: &str,
        limit: usize,
    ) -> Result<Vec<(i64, i64, String, u64, String)>> {
        let suffix_pat = format!("%/{candidate}");
        let like_pat = format!("%{candidate}%");
        let mut stmt = self.conn.prepare(
            "SELECT file_id, disk_id, rel_path, size_bytes, state
             FROM files
             WHERE state != 'DELETED'
               AND (LOWER(rel_path) = LOWER(?1)
                    OR LOWER(rel_path) LIKE LOWER(?2)
                    OR LOWER(rel_path) LIKE LOWER(?3))
             ORDER BY CASE
                        WHEN LOWER(rel_path) = LOWER(?1) THEN 0
                        WHEN LOWER(rel_path) LIKE LOWER(?2) THEN 1
                        ELSE 2
                      END,
                      rel_path
             LIMIT ?4",
        )?;
        let rows = stmt.query_map(
            params![candidate, suffix_pat, like_pat, limit.max(1) as i64],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?.max(0) as u64,
                    r.get::<_, String>(4)?,
                ))
            },
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Looks up a file's state and distinct parity `stripe_id`s on `disk_id` by case-insensitive `rel_path`.
    pub fn lookup_file_state_and_stripes(
        &self,
        disk_id: i64,
        rel_path: &str,
    ) -> (String, Vec<i64>) {
        let row: Option<(i64, String)> = self
            .conn
            .query_row(
                "SELECT file_id, state FROM files WHERE disk_id = ?1 AND LOWER(rel_path) = LOWER(?2) LIMIT 1",
                params![disk_id, rel_path],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .ok();
        match row {
            Some((fid, st)) => {
                let sids = self
                    .list_extents_with_stripe_for_file(fid)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(_, sid)| sid)
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                (st, sids)
            }
            None => ("UNSYNCED".to_string(), Vec::new()),
        }
    }

    /// Writes block hashes in bounded transactions (25,000 rows per batch) using a cached prepared
    /// statement so large 64 GiB stripes never hold the SQLite write lock long enough to starve
    /// concurrent Web UI / background writers.
    pub fn upsert_block_hashes_batched(&self, hashes: &[(i64, u64, [u8; 32])]) -> Result<()> {
        for batch in hashes.chunks(25_000) {
            self.conn.execute_batch("BEGIN IMMEDIATE")?;
            let res: Result<()> = (|| {
                let mut stmt = self.conn.prepare_cached(
                    "INSERT INTO block_hashes (chunk_id, block_index, blake3_hash)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(chunk_id, block_index) DO UPDATE SET blake3_hash = excluded.blake3_hash",
                )?;
                for (cid, bidx, hash) in batch {
                    stmt.execute(params![*cid, *bidx as i64, hash.as_slice()])?;
                }
                Ok(())
            })();
            match res {
                Ok(()) => self.conn.execute_batch("COMMIT")?,
                Err(e) => {
                    let _ = self.conn.execute_batch("ROLLBACK");
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    /// Marks a list of files CLEAN in batched transactions (avoids tens of thousands of individual
    /// autocommit transactions when a stripe contains many small files).
    pub fn mark_files_clean_batched(&self, file_ids: &[i64]) -> Result<()> {
        for batch in file_ids.chunks(25_000) {
            self.conn.execute_batch("BEGIN IMMEDIATE")?;
            let res: Result<()> = (|| {
                let mut stmt = self.conn.prepare_cached(
                    "UPDATE files SET state = 'CLEAN' WHERE file_id = ?1",
                )?;
                for fid in batch {
                    stmt.execute(params![*fid])?;
                }
                Ok(())
            })();
            match res {
                Ok(()) => self.conn.execute_batch("COMMIT")?,
                Err(e) => {
                    let _ = self.conn.execute_batch("ROLLBACK");
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    pub fn get_block_hash(&self, chunk_id: i64, block_index: u64) -> Result<Option<[u8; 32]>> {
        let raw: Option<Vec<u8>> = self
            .conn
            .query_row(
                "SELECT blake3_hash FROM block_hashes WHERE chunk_id = ?1 AND block_index = ?2",
                params![chunk_id, block_index as i64],
                |r| r.get(0),
            )
            .optional()?;
        match raw {
            Some(v) if v.len() == 32 => {
                let mut arr = [0u8; 32];
                arr.copy_from_slice(&v);
                Ok(Some(arr))
            }
            _ => Ok(None),
        }
    }

    /// Loads all stored BLAKE3 block hashes for a single chunk in one SQLite query,
    /// avoiding hundreds of thousands of per-block queries during stripe scrubs.
    pub fn list_block_hashes_for_chunk(&self, chunk_id: i64) -> Result<std::collections::HashMap<u64, [u8; 32]>> {
        let mut stmt = self.conn.prepare(
            "SELECT block_index, blake3_hash FROM block_hashes WHERE chunk_id = ?1",
        )?;
        let mut map = std::collections::HashMap::new();
        let rows = stmt.query_map(params![chunk_id], |r| {
            let bidx: i64 = r.get(0)?;
            let raw: Vec<u8> = r.get(1)?;
            Ok((bidx, raw))
        })?;
        for row in rows {
            let (bidx, raw) = row?;
            if bidx >= 0 && raw.len() == 32 {
                let mut arr = [0u8; 32];
                arr.copy_from_slice(&raw);
                map.insert(bidx as u64, arr);
            }
        }
        Ok(map)
    }

    pub fn create_volume(
        &self,
        name: &str,
        subdir_prefix: &str,
        quota_bytes: Option<u64>,
        read_only: bool,
        placement_policy: &str,
    ) -> Result<VolumeRecord> {
        self.conn.execute(
            "INSERT INTO volumes (name, subdir_prefix, quota_bytes, read_only, placement_policy)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                name,
                subdir_prefix,
                quota_bytes.map(|q| q as i64),
                if read_only { 1i64 } else { 0i64 },
                placement_policy,
            ],
        )?;
        let id = self.conn.last_insert_rowid();
        Ok(VolumeRecord {
            volume_id: id,
            name: name.to_string(),
            subdir_prefix: subdir_prefix.to_string(),
            quota_bytes,
            read_only,
            placement_policy: placement_policy.to_string(),
        })
    }

    pub fn list_volumes(&self) -> Result<Vec<VolumeRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT volume_id, name, subdir_prefix, quota_bytes, read_only, placement_policy
             FROM volumes ORDER BY volume_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(VolumeRecord {
                volume_id: r.get(0)?,
                name: r.get(1)?,
                subdir_prefix: r.get(2)?,
                quota_bytes: r.get::<_, Option<i64>>(3)?.map(|v| v as u64),
                read_only: r.get::<_, i64>(4)? != 0,
                placement_policy: r.get(5)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn get_volume_by_name(&self, name: &str) -> Result<Option<VolumeRecord>> {
        Ok(self.list_volumes()?.into_iter().find(|v| v.name == name))
    }

    pub fn set_volume_quota(&self, name: &str, quota_bytes: Option<u64>) -> Result<()> {
        let changed = self.conn.execute(
            "UPDATE volumes SET quota_bytes = ?1 WHERE name = ?2",
            params![quota_bytes.map(|q| q as i64), name],
        )?;
        if changed == 0 {
            return Err(NifsError::Config(format!("unknown volume: {name}")));
        }
        Ok(())
    }

    pub fn set_disk_device_path(&self, disk_id: i64, device_path: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO disk_health (disk_id, device_path) VALUES (?1, ?2)
             ON CONFLICT(disk_id) DO UPDATE SET device_path = excluded.device_path",
            params![disk_id, device_path],
        )?;
        Ok(())
    }

    pub fn get_disk_health(&self, disk_id: i64) -> Result<Option<DiskHealthRecord>> {
        self.conn
            .query_row(
                "SELECT disk_id, device_path, smart_health, temperature_c, power_on_hours,
                        reallocated_sectors, pending_sectors, offline_uncorrectable,
                        last_smart_at, last_surface_scan_at, surface_bad_sectors,
                        surface_scan_progress_bytes
                 FROM disk_health WHERE disk_id = ?1",
                params![disk_id],
                |r| {
                    Ok(DiskHealthRecord {
                        disk_id: r.get(0)?,
                        device_path: r.get(1)?,
                        smart_health: r.get(2)?,
                        temperature_c: r.get(3)?,
                        power_on_hours: r.get::<_, Option<i64>>(4)?.map(|v| v as u64),
                        reallocated_sectors: r.get::<_, i64>(5)? as u64,
                        pending_sectors: r.get::<_, i64>(6)? as u64,
                        offline_uncorrectable: r.get::<_, i64>(7)? as u64,
                        last_smart_at: r.get(8)?,
                        last_surface_scan_at: r.get(9)?,
                        surface_bad_sectors: r.get::<_, i64>(10)? as u64,
                        surface_scan_progress_bytes: r.get::<_, i64>(11).unwrap_or(0).max(0) as u64,
                    })
                },
            )
            .optional()
            .map_err(Into::into)
    }

    /// Loads all `disk_health` rows in a single query.
    pub fn list_all_disk_health(&self) -> Result<std::collections::HashMap<i64, DiskHealthRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT disk_id, device_path, smart_health, temperature_c, power_on_hours,
                    reallocated_sectors, pending_sectors, offline_uncorrectable,
                    last_smart_at, last_surface_scan_at, surface_bad_sectors,
                    surface_scan_progress_bytes
             FROM disk_health",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(DiskHealthRecord {
                disk_id: r.get(0)?,
                device_path: r.get(1)?,
                smart_health: r.get(2)?,
                temperature_c: r.get(3)?,
                power_on_hours: r.get::<_, Option<i64>>(4)?.map(|v| v as u64),
                reallocated_sectors: r.get::<_, i64>(5)? as u64,
                pending_sectors: r.get::<_, i64>(6)? as u64,
                offline_uncorrectable: r.get::<_, i64>(7)? as u64,
                last_smart_at: r.get(8)?,
                last_surface_scan_at: r.get(9)?,
                surface_bad_sectors: r.get::<_, i64>(10)? as u64,
                surface_scan_progress_bytes: r.get::<_, i64>(11).unwrap_or(0).max(0) as u64,
            })
        })?;
        let mut map = std::collections::HashMap::new();
        for row in rows {
            let rec = row?;
            map.insert(rec.disk_id, rec);
        }
        Ok(map)
    }

    pub fn upsert_smart_health(
        &self,
        disk_id: i64,
        smart_health: &str,
        temperature_c: Option<i64>,
        power_on_hours: Option<u64>,
        reallocated: u64,
        pending: u64,
        offline_uncorrectable: u64,
        ts: i64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO disk_health (
                disk_id, smart_health, temperature_c, power_on_hours,
                reallocated_sectors, pending_sectors, offline_uncorrectable, last_smart_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(disk_id) DO UPDATE SET
                smart_health = excluded.smart_health,
                temperature_c = excluded.temperature_c,
                power_on_hours = COALESCE(excluded.power_on_hours, disk_health.power_on_hours),
                reallocated_sectors = excluded.reallocated_sectors,
                pending_sectors = excluded.pending_sectors,
                offline_uncorrectable = excluded.offline_uncorrectable,
                last_smart_at = excluded.last_smart_at",
            params![
                disk_id,
                smart_health,
                temperature_c,
                power_on_hours.map(|h| h as i64),
                reallocated as i64,
                pending as i64,
                offline_uncorrectable as i64,
                ts,
            ],
        )?;
        Ok(())
    }

    pub fn record_surface_scan(&self, disk_id: i64, bad_sectors: u64, ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO disk_health (disk_id, last_surface_scan_at, surface_bad_sectors, surface_scan_progress_bytes)
             VALUES (?1, ?2, ?3, 0)
             ON CONFLICT(disk_id) DO UPDATE SET
                last_surface_scan_at = excluded.last_surface_scan_at,
                surface_bad_sectors = excluded.surface_bad_sectors,
                surface_scan_progress_bytes = 0",
            params![disk_id, ts, bad_sectors as i64],
        )?;
        Ok(())
    }

    /// Persists an in-progress surface scan byte offset so paused or interrupted scans resume
    /// cleanly from their last checkpoint instead of restarting at 0%.
    pub fn update_surface_scan_progress(
        &self,
        disk_id: i64,
        progress_bytes: u64,
        bad_sectors: u64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO disk_health (disk_id, surface_bad_sectors, surface_scan_progress_bytes)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(disk_id) DO UPDATE SET
                surface_bad_sectors = excluded.surface_bad_sectors,
                surface_scan_progress_bytes = excluded.surface_scan_progress_bytes",
            params![disk_id, bad_sectors as i64, progress_bytes as i64],
        )?;
        Ok(())
    }

    /// Records a user acknowledgement / ignore baseline for a disk's current health warnings.
    /// Any future worsening above these counters automatically re-triggers the warning badge.
    pub fn add_disk_health_ack(
        &self,
        disk_id: i64,
        acked_at: i64,
        reason: &str,
        reallocated: u64,
        pending: u64,
        offline_unc: u64,
        surface_bad: u64,
    ) -> Result<i64> {
        self.conn.execute(
            "INSERT INTO disk_health_acks (
                disk_id, acked_at, reason, reallocated_sectors, pending_sectors,
                offline_uncorrectable, surface_bad_sectors
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                disk_id,
                acked_at,
                reason,
                reallocated as i64,
                pending as i64,
                offline_unc as i64,
                surface_bad as i64,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Returns all acknowledgement history rows for all disks (newest first per disk).
    pub fn list_all_disk_health_acks(
        &self,
    ) -> Result<std::collections::HashMap<i64, Vec<DiskHealthAckRecord>>> {
        let mut stmt = self.conn.prepare(
            "SELECT ack_id, disk_id, acked_at, reason, reallocated_sectors,
                    pending_sectors, offline_uncorrectable, surface_bad_sectors
             FROM disk_health_acks
             ORDER BY acked_at DESC, ack_id DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(DiskHealthAckRecord {
                ack_id: r.get(0)?,
                disk_id: r.get(1)?,
                acked_at: r.get(2)?,
                reason: r.get(3)?,
                reallocated_sectors: r.get::<_, i64>(4)? as u64,
                pending_sectors: r.get::<_, i64>(5)? as u64,
                offline_uncorrectable: r.get::<_, i64>(6)? as u64,
                surface_bad_sectors: r.get::<_, i64>(7)? as u64,
            })
        })?;
        let mut map: std::collections::HashMap<i64, Vec<DiskHealthAckRecord>> =
            std::collections::HashMap::new();
        for row in rows {
            let rec = row?;
            map.entry(rec.disk_id).or_default().push(rec);
        }
        Ok(map)
    }

    pub fn add_alert(&self, disk_id: Option<i64>, severity: &str, message: &str, ts: i64) -> Result<i64> {
        self.conn.execute(
            "INSERT INTO alerts (disk_id, severity, message, created_at, acknowledged)
             VALUES (?1, ?2, ?3, ?4, 0)",
            params![disk_id, severity, message, ts],
        )?;
        let id = self.conn.last_insert_rowid();
        if let Ok(Some(cfg)) = self.load_config() {
            crate::notify::spawn_alert_notification(
                cfg.notifications,
                cfg.name,
                severity.to_string(),
                message.to_string(),
            );
        }
        Ok(id)
    }

    /// Returns true if an alert with the exact same `(disk_id, severity, message)` already exists
    /// (whether currently open OR previously acknowledged). Used to prevent static SMART warnings
    /// (e.g. a stable `Reallocated_Sector_Ct = 3` that the user acknowledged) from re-firing on
    /// every poll, while still firing immediately if the count increases or a new issue appears.
    pub fn has_alert_with_exact_message(
        &self,
        disk_id: Option<i64>,
        severity: &str,
        message: &str,
    ) -> Result<bool> {
        let found: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM alerts
                 WHERE disk_id IS ?1 AND severity = ?2 AND message = ?3
                 LIMIT 1",
                params![disk_id, severity, message],
                |r| r.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    pub fn list_alerts(&self, unacknowledged_only: bool) -> Result<Vec<AlertRecord>> {
        let sql = if unacknowledged_only {
            "SELECT alert_id, disk_id, severity, message, created_at, acknowledged
             FROM alerts WHERE acknowledged = 0 ORDER BY alert_id DESC"
        } else {
            "SELECT alert_id, disk_id, severity, message, created_at, acknowledged
             FROM alerts ORDER BY alert_id DESC LIMIT 100"
        };
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt.query_map([], |r| {
            Ok(AlertRecord {
                alert_id: r.get(0)?,
                disk_id: r.get(1)?,
                severity: r.get(2)?,
                message: r.get(3)?,
                created_at: r.get(4)?,
                acknowledged: r.get::<_, i64>(5)? != 0,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn acknowledge_alert(&self, alert_id: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE alerts SET acknowledged = 1 WHERE alert_id = ?1",
            params![alert_id],
        )?;
        Ok(())
    }

    pub fn acknowledge_all_alerts(&self) -> Result<()> {
        self.conn.execute("UPDATE alerts SET acknowledged = 1", [])?;
        Ok(())
    }

    pub fn append_log(
        &self,
        level: &str,
        category: &str,
        message: &str,
        max_entries: usize,
    ) -> Result<i64> {
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|t| t.as_secs() as i64)
            .unwrap_or(0);
        self.conn.execute(
            "INSERT INTO event_logs (created_at, level, category, message)
             VALUES (?1, ?2, ?3, ?4)",
            params![ts, level, category, message],
        )?;
        let id = self.conn.last_insert_rowid();
        self.trim_logs(max_entries)?;
        Ok(id)
    }

    pub fn trim_logs(&self, max_entries: usize) -> Result<()> {
        let cap = max_entries.max(10) as i64;
        self.conn.execute(
            "DELETE FROM event_logs WHERE log_id NOT IN (
                SELECT log_id FROM event_logs ORDER BY log_id DESC LIMIT ?1
             )",
            params![cap],
        )?;
        Ok(())
    }

    pub fn list_logs(&self, limit: usize) -> Result<Vec<EventLogRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT log_id, created_at, level, category, message
             FROM event_logs ORDER BY log_id DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit.max(1) as i64], |r| {
            Ok(EventLogRecord {
                log_id: r.get(0)?,
                created_at: r.get(1)?,
                level: r.get(2)?,
                category: r.get(3)?,
                message: r.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn clear_logs(&self) -> Result<()> {
        self.conn.execute("DELETE FROM event_logs", [])?;
        Ok(())
    }

    /// Returns `(scrubbed_stripes, total_stripes)` per disk since `since_ts` in a single SQL query.
    pub fn disk_scrub_coverage_all_since(
        &self,
        since_ts: i64,
    ) -> Result<std::collections::HashMap<i64, (usize, usize)>> {
        let mut stmt = self.conn.prepare(
            "SELECT c.disk_id,
                    COUNT(DISTINCT s.stripe_id),
                    COALESCE(SUM(CASE WHEN s.last_scrubbed_at IS NOT NULL AND s.last_scrubbed_at >= ?1 THEN 1 ELSE 0 END), 0)
             FROM chunks c
             JOIN stripes s ON s.stripe_id = c.stripe_id
             GROUP BY c.disk_id",
        )?;
        let rows = stmt.query_map(params![since_ts], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                (r.get::<_, i64>(2)?.max(0) as usize, r.get::<_, i64>(1)?.max(0) as usize),
            ))
        })?;
        let mut map = std::collections::HashMap::new();
        for row in rows {
            let (did, pair) = row?;
            map.insert(did, pair);
        }
        Ok(map)
    }

    /// Returns `(duplicate_rel_path_count, extra_duplicate_bytes)` across all non-deleted files
    /// that exist at the same relative path on 2+ disks.
    pub fn count_duplicate_paths(&self) -> Result<(usize, u64)> {
        let (cnt, extra): (i64, i64) = self.conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(total_sz - max_sz), 0)
             FROM (
                SELECT rel_path, COUNT(*) AS c, SUM(size_bytes) AS total_sz, MAX(size_bytes) AS max_sz
                FROM files
                WHERE state != 'DELETED'
                GROUP BY rel_path
                HAVING c > 1
             )",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok((cnt as usize, extra.max(0) as u64))
    }

    /// Lists all non-deleted file records whose `rel_path` appears on 2+ disks, ordered by `rel_path`.
    pub fn list_duplicate_files(&self) -> Result<Vec<FileRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT file_id, disk_id, rel_path, size_bytes, mtime_ns, state
             FROM files
             WHERE state != 'DELETED'
               AND rel_path IN (
                   SELECT rel_path FROM files
                   WHERE state != 'DELETED'
                   GROUP BY rel_path
                   HAVING COUNT(*) > 1
               )
             ORDER BY rel_path, disk_id",
        )?;
        let rows = stmt.query_map([], |r| {
            let state_str: String = r.get(5)?;
            Ok(FileRecord {
                file_id: r.get(0)?,
                disk_id: r.get(1)?,
                rel_path: r.get(2)?,
                size_bytes: r.get::<_, i64>(3)? as u64,
                mtime_ns: r.get(4)?,
                state: FileState::from_str(&state_str).unwrap_or(FileState::New),
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Exports a self-contained, single-file SQLite backup to `dest_file` atomically via `.tmp`.
    ///
    /// - When `include_block_hashes` is `false` (recommended default), exports all pool metadata
    ///   (`pool_meta`, `disks`, `stripes`, `chunks`, `files`, `file_extents`, `volumes`,
    ///   `disk_health`, `alerts`) while omitting the multi-GB `block_hashes` scrub table and
    ///   `event_logs`. The resulting file has the exact `nifs.db` schema, is typically ~10–100 MiB,
    ///   writes in seconds, and is 100% sufficient to mount the pool and rebuild up to P failed
    ///   disks from `.poolpar` parity.
    /// - When `include_block_hashes` is `true`, performs a full online SQLite backup including
    ///   `block_hashes` and `event_logs`.
    pub fn export_backup_to_file(&self, dest_file: &Path, include_block_hashes: bool) -> Result<u64> {
        if let Some(parent) = dest_file.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp_path = PathBuf::from(format!("{}.tmp", dest_file.to_string_lossy()));
        let _ = std::fs::remove_file(&tmp_path);
        let _ = std::fs::remove_file(format!("{}-wal", tmp_path.to_string_lossy()));
        let _ = std::fs::remove_file(format!("{}-shm", tmp_path.to_string_lossy()));

        if include_block_hashes {
            let mut dst = Connection::open(&tmp_path)?;
            {
                let backup = rusqlite::backup::Backup::new(&self.conn, &mut dst)?;
                backup.run_to_completion(4096, std::time::Duration::from_millis(5), None)?;
            }
            let _ = dst.pragma_update(None, "journal_mode", "DELETE");
            drop(dst);
        } else {
            // Initialize exact NIFS schema in the staging file (in DELETE journal mode so it's 1 file)
            {
                let dst = MetadataDb::open(&tmp_path)?;
                let _ = dst.conn.pragma_update(None, "journal_mode", "DELETE");
            }
            let tmp_str = tmp_path.to_string_lossy().to_string();
            self.conn.execute("ATTACH DATABASE ?1 AS nifs_bak", params![tmp_str])?;
            let copy_res = (|| -> Result<()> {
                self.conn.execute_batch(
                    "
                    BEGIN DEFERRED;
                    INSERT INTO nifs_bak.pool_meta    SELECT * FROM main.pool_meta;
                    INSERT INTO nifs_bak.disks        SELECT * FROM main.disks;
                    INSERT INTO nifs_bak.stripes      SELECT * FROM main.stripes;
                    INSERT INTO nifs_bak.chunks       SELECT * FROM main.chunks;
                    INSERT INTO nifs_bak.files        SELECT * FROM main.files;
                    INSERT INTO nifs_bak.file_extents SELECT * FROM main.file_extents;
                    INSERT INTO nifs_bak.volumes      SELECT * FROM main.volumes;
                    INSERT INTO nifs_bak.disk_health  SELECT * FROM main.disk_health;
                    INSERT INTO nifs_bak.alerts       SELECT * FROM main.alerts;
                    COMMIT;
                    ",
                )?;
                Ok(())
            })();
            let _ = self.conn.execute("DETACH DATABASE nifs_bak", []);
            if let Err(e) = copy_res {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(e);
            }
        }

        // Remove any leftover sidecars on tmp and atomically swap into place
        let _ = std::fs::remove_file(format!("{}-wal", tmp_path.to_string_lossy()));
        let _ = std::fs::remove_file(format!("{}-shm", tmp_path.to_string_lossy()));
        if dest_file.exists() {
            std::fs::remove_file(dest_file)?;
        }
        std::fs::rename(&tmp_path, dest_file)?;
        let sz = std::fs::metadata(dest_file).map(|m| m.len()).unwrap_or(0);
        Ok(sz)
    }

    /// Runs all configured database backup copies **one at a time, sequentially**, updating
    /// `nifs-backup.db` in each configured directory. Returns `(succeeded, errors, bytes_per_copy)`.
    pub fn run_configured_backups(&self) -> Result<(usize, Vec<String>, u64)> {
        let Some(mut cfg) = self.load_config()? else {
            return Err(NifsError::Config("pool is not initialized".into()));
        };
        let target_copies = cfg.effective_db_backup_copies();
        if target_copies == 0 {
            return Ok((0, Vec::new(), 0));
        }

        let dirs: Vec<String> = cfg
            .db_backups
            .paths
            .iter()
            .take(target_copies)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        if dirs.is_empty() {
            return Ok((0, Vec::new(), 0));
        }

        let include_hashes = cfg.db_backups.include_block_hashes;
        let mut succeeded = 0usize;
        let mut errors = Vec::new();
        let mut first_good_file: Option<PathBuf> = None;
        let mut copy_bytes = 0u64;

        for (idx, dir_str) in dirs.iter().enumerate() {
            let dest_dir = PathBuf::from(dir_str);
            let dest_file = dest_dir.join("nifs-backup.db");

            let res: Result<u64> = if let Some(ref src_file) = first_good_file {
                // Reuse the already-exported consistent snapshot for subsequent copies (one at a time)
                (|| -> Result<u64> {
                    std::fs::create_dir_all(&dest_dir)?;
                    let tmp_path = dest_dir.join("nifs-backup.db.tmp");
                    let _ = std::fs::remove_file(&tmp_path);
                    std::fs::copy(src_file, &tmp_path)?;
                    if dest_file.exists() {
                        std::fs::remove_file(&dest_file)?;
                    }
                    std::fs::rename(&tmp_path, &dest_file)?;
                    Ok(std::fs::metadata(&dest_file).map(|m| m.len()).unwrap_or(copy_bytes))
                })()
            } else {
                self.export_backup_to_file(&dest_file, include_hashes)
            };

            match res {
                Ok(sz) => {
                    succeeded += 1;
                    copy_bytes = sz;
                    if first_good_file.is_none() {
                        first_good_file = Some(dest_file);
                    }
                }
                Err(e) => {
                    errors.push(format!("Copy #{} ({}): {}", idx + 1, dir_str, e));
                }
            }
        }

        let now_ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|t| t.as_secs() as i64)
            .unwrap_or(0);
        let size_mib = (copy_bytes as f64) / (1024.0 * 1024.0);
        let mode_str = if include_hashes { "full" } else { "compact recovery" };
        cfg.db_backups.last_backup_at = Some(now_ts);
        cfg.db_backups.last_backup_status = if errors.is_empty() {
            format!(
                "{}/{} {} copies updated ({:.1} MiB each)",
                succeeded,
                dirs.len(),
                mode_str,
                size_mib
            )
        } else {
            format!(
                "{}/{} copies updated ({:.1} MiB); {} failed: {}",
                succeeded,
                dirs.len(),
                size_mib,
                errors.len(),
                errors.join("; ")
            )
        };
        let _ = self.save_config(&cfg);

        Ok((succeeded, errors, copy_bytes))
    }

    /// Validates a backup `.db` file and restores it directly into this live database via
    /// SQLite's online Backup API. Returns a human-readable summary of the restored pool.
    pub fn restore_from_backup_file(&mut self, backup_file: &Path) -> Result<String> {
        if !backup_file.exists() {
            return Err(NifsError::Config(format!(
                "backup file does not exist: {}",
                backup_file.display()
            )));
        }
        let src_conn = Connection::open_with_flags(
            backup_file,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;

        // Validate that this is genuinely a NIFS metadata database before touching the live DB
        let raw_cfg: String = src_conn
            .query_row(
                "SELECT value FROM pool_meta WHERE key = 'config'",
                [],
                |r| r.get(0),
            )
            .map_err(|_| {
                NifsError::Config(
                    "selected file is not a valid NIFS database (missing pool_meta config)".into(),
                )
            })?;
        let parsed_cfg: PoolConfig = serde_json::from_str(&raw_cfg).map_err(|e| {
            NifsError::Config(format!("invalid NIFS pool config in backup file: {e}"))
        })?;
        let disk_count: i64 = src_conn
            .query_row("SELECT COUNT(*) FROM disks", [], |r| r.get(0))
            .unwrap_or(0);
        let stripe_count: i64 = src_conn
            .query_row("SELECT COUNT(*) FROM stripes", [], |r| r.get(0))
            .unwrap_or(0);
        let file_count: i64 = src_conn
            .query_row("SELECT COUNT(*) FROM files WHERE state != 'DELETED'", [], |r| r.get(0))
            .unwrap_or(0);

        {
            let backup = rusqlite::backup::Backup::new(&src_conn, &mut self.conn)?;
            backup.run_to_completion(4096, std::time::Duration::from_millis(5), None)?;
        }
        let _ = self.conn.pragma_update(None, "journal_mode", "WAL");
        let _ = self.conn.pragma_update(None, "synchronous", "NORMAL");

        Ok(format!(
            "Restored pool '{}' (K={}, P={}) from '{}' — {} disks, {} files, {} stripes.",
            parsed_cfg.name,
            parsed_cfg.data_shards,
            parsed_cfg.parity_shards,
            backup_file.display(),
            disk_count,
            file_count,
            stripe_count
        ))
    }
}

#[derive(Debug, Clone)]
pub struct EventLogRecord {
    pub log_id: i64,
    pub created_at: i64,
    pub level: String,
    pub category: String,
    pub message: String,
}
