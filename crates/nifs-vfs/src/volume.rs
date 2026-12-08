use serde::{Deserialize, Serialize};
use nifs_core::db::VolumeRecord;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlacementPolicy {
    /// Route new files to the active disk with the largest live OS free bytes.
    MostFreeSpace,
    /// Route new files to the active disk with the lowest live OS fill percentage.
    LowestFillPct,
    /// Distribute new files evenly across eligible active disks.
    RoundRobin,
    /// Fill one full chunk (e.g. 32 GiB) on the disk with the most free space before rotating
    /// to the next disk — balances capacity across drives while minimizing dirty parity stripes.
    ChunkBatch,
}

impl PlacementPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            PlacementPolicy::MostFreeSpace => "MOST_FREE",
            PlacementPolicy::LowestFillPct => "LOWEST_FILL",
            PlacementPolicy::RoundRobin => "ROUND_ROBIN",
            PlacementPolicy::ChunkBatch => "CHUNK_BATCH",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s.to_ascii_uppercase().as_str() {
            "LOWEST_FILL" => PlacementPolicy::LowestFillPct,
            "ROUND_ROBIN" => PlacementPolicy::RoundRobin,
            "CHUNK_BATCH" | "MINIMIZE_SYNC" => PlacementPolicy::ChunkBatch,
            _ => PlacementPolicy::MostFreeSpace,
        }
    }

    pub fn to_u8(self) -> u8 {
        match self {
            PlacementPolicy::MostFreeSpace => 0,
            PlacementPolicy::LowestFillPct => 1,
            PlacementPolicy::RoundRobin => 2,
            PlacementPolicy::ChunkBatch => 3,
        }
    }

    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => PlacementPolicy::LowestFillPct,
            2 => PlacementPolicy::RoundRobin,
            3 => PlacementPolicy::ChunkBatch,
            _ => PlacementPolicy::MostFreeSpace,
        }
    }
}

/// Plain-text custom folder mount map allowing a virtual drive to expose an arbitrary set of
/// pool directories (at any nesting depth) with optional subfolder exclusions.
///
/// Format (one rule per line; blank lines and `#` comments ignored):
/// - Include with alias:    `Movies = Media/Movies`
/// - Include using basename: `Media/TV Shows`
/// - Exclude folder+tree:   `!Media/TV Shows/Red Shoe Diaries`  (or `exclude Media/TV Shows/Red Shoe Diaries`)
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CustomVolumeMap {
    /// `(virtual_top_name, normalized_pool_source_path)` pairs.
    pub includes: Vec<(String, String)>,
    /// Normalized pool-relative folder prefixes to exclude (along with all their subfolders/files).
    pub excludes: Vec<String>,
}

impl CustomVolumeMap {
    fn clean_rel(raw: &str) -> String {
        raw.trim()
            .trim_matches('"')
            .replace('\\', "/")
            .trim_matches('/')
            .to_string()
    }

    pub fn parse(content: &str) -> std::io::Result<Self> {
        let mut includes = Vec::new();
        let mut excludes = Vec::new();
        for (line_no, raw_line) in content.lines().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with("//") {
                continue;
            }
            if let Some(rest) = line.strip_prefix('!') {
                let p = Self::clean_rel(rest);
                if !p.is_empty() {
                    excludes.push(p);
                }
                continue;
            }
            if line.len() > 8 && line[..8].eq_ignore_ascii_case("exclude ") {
                let p = Self::clean_rel(&line[8..]);
                if !p.is_empty() {
                    excludes.push(p);
                }
                continue;
            }
            let effective = if line.len() > 8 && line[..8].eq_ignore_ascii_case("include ") {
                line[8..].trim()
            } else {
                line
            };
            let (alias, src) = if let Some((lhs, rhs)) = effective.split_once('=') {
                (Self::clean_rel(lhs), Self::clean_rel(rhs))
            } else {
                let s = Self::clean_rel(effective);
                let base = s.rsplit('/').next().unwrap_or(&s).to_string();
                (base, s)
            };
            if alias.is_empty() || alias.contains('/') || src.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "Invalid custom volume map entry on line {}: '{}'",
                        line_no + 1,
                        raw_line
                    ),
                ));
            }
            includes.push((alias, src));
        }
        if includes.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Custom volume config file must contain at least one included folder.",
            ));
        }
        Ok(Self { includes, excludes })
    }

    pub fn from_file(path: &std::path::Path) -> std::io::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        Self::parse(&text)
    }

    /// Serializes this custom volume map back into clean plain-text `.nifsmap` format
    /// so users can view, edit, or export any active custom volume configuration.
    pub fn to_text(&self) -> String {
        let mut out = String::from("# NIFS Custom Volume Mount Map\n");
        for (alias, src) in &self.includes {
            let base = src.rsplit('/').next().unwrap_or(src);
            if alias == base {
                out.push_str(&format!("{src}\n"));
            } else {
                out.push_str(&format!("{alias} = {src}\n"));
            }
        }
        if !self.excludes.is_empty() {
            out.push('\n');
            for ex in &self.excludes {
                out.push_str(&format!("!{ex}\n"));
            }
        }
        out
    }

    /// Returns true if `pool_rel` equals an excluded folder or is inside an excluded folder.
    pub fn is_excluded(&self, pool_rel: &str) -> bool {
        let norm = Self::clean_rel(pool_rel);
        for ex in &self.excludes {
            #[cfg(windows)]
            let matches = norm.eq_ignore_ascii_case(ex)
                || (norm.len() > ex.len()
                    && norm.as_bytes()[ex.len()] == b'/'
                    && norm[..ex.len()].eq_ignore_ascii_case(ex));
            #[cfg(not(windows))]
            let matches = norm == *ex
                || (norm.len() > ex.len()
                    && norm.as_bytes()[ex.len()] == b'/'
                    && &norm[..ex.len()] == ex.as_str());
            if matches {
                return true;
            }
        }
        false
    }

    /// Resolves a normalized virtual path (e.g. `TV/Season 1/ep1.mkv`) to the underlying
    /// pool-relative path (e.g. `Media/TV Shows/Season 1/ep1.mkv`), returning `None` for the
    /// virtual root `""` and `Err(NotFound)` if not matched or excluded.
    pub fn resolve_vpath(&self, norm_vpath: &str) -> std::io::Result<Option<String>> {
        if norm_vpath.is_empty() {
            return Ok(None);
        }
        let (top, rest) = match norm_vpath.split_once('/') {
            Some((a, b)) => (a, b),
            None => (norm_vpath, ""),
        };
        let found = self.includes.iter().find(|(alias, _)| {
            #[cfg(windows)]
            {
                alias.eq_ignore_ascii_case(top)
            }
            #[cfg(not(windows))]
            {
                alias == top
            }
        });
        let Some((_, src)) = found else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("path not included in custom volume: {norm_vpath}"),
            ));
        };
        let pool_rel = if rest.is_empty() {
            src.clone()
        } else {
            format!("{src}/{rest}")
        };
        if self.is_excluded(&pool_rel) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("path excluded from custom volume: {norm_vpath}"),
            ));
        }
        Ok(Some(pool_rel))
    }
}

/// Configuration for a single Virtual Volume backed by a shared NIFS.
/// A pool can expose one whole-pool volume (`subdir_prefix = ""`, `quota_bytes = None`),
/// a single-subdir volume, or a custom multi-folder volume (`custom_map = Some(...)`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolumeConfig {
    pub name: String,
    /// Subdirectory prefix inside each disk's `data_root` (empty string = whole pool).
    pub subdir_prefix: String,
    /// Optional capacity cap in bytes (e.g., 40 TB virtual drive on a 120 TB pool).
    pub quota_bytes: Option<u64>,
    /// Mount in strict read-only mode (ideal for dry-run verification before cutover).
    pub read_only: bool,
    pub placement: PlacementPolicy,
    /// Optional subset of disk names this volume is allowed to write to (None = all active disks).
    pub allowed_disks: Option<Vec<String>>,
    /// Optional multi-folder include/exclude mount map loaded from a plain-text config file.
    #[serde(default)]
    pub custom_map: Option<CustomVolumeMap>,
}

impl VolumeConfig {
    /// Default whole-pool volume (like DrivePool on Z:\).
    pub fn whole_pool(name: impl Into<String>, read_only: bool) -> Self {
        Self {
            name: name.into(),
            subdir_prefix: String::new(),
            quota_bytes: None,
            read_only,
            placement: PlacementPolicy::MostFreeSpace,
            allowed_disks: None,
            custom_map: None,
        }
    }

    pub fn from_record(rec: &VolumeRecord) -> Self {
        Self {
            name: rec.name.clone(),
            subdir_prefix: rec.subdir_prefix.clone(),
            quota_bytes: rec.quota_bytes,
            read_only: rec.read_only,
            placement: PlacementPolicy::from_str(&rec.placement_policy),
            allowed_disks: None,
            custom_map: None,
        }
    }
}
