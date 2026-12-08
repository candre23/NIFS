use std::path::PathBuf;
use thiserror::Error;

pub type Result<T> = std::result::Result<T, NifsError>;

#[derive(Debug, Error)]
pub enum NifsError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("directory walk error: {0}")]
    WalkDir(#[from] walkdir::Error),

    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Reed-Solomon codec error: {0}")]
    ReedSolomon(String),

    #[error("invalid configuration: {0}")]
    Config(String),

    #[error("disk error: {0}")]
    Disk(String),

    #[error("allocation failed: {0}")]
    Allocation(String),

    #[error("recovery failed: {0}")]
    Recovery(String),

    #[error("path not found: {0}")]
    PathNotFound(PathBuf),

    #[error("file modified, deleted, or locked during sync: {0}")]
    FileChangedDuringSync(String),
}
