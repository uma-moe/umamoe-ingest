use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thiserror::Error;

pub const WORK_DIR_ENV: &str = "COMPANION_WORK_DIR";
pub const WORK_DIR_SENTINEL: &str = ".umapyon-work-dir";
pub const WORK_DIR_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
pub const WORK_DIR_SKIP_COOLDOWN: Duration = Duration::from_secs(30);
pub const WORK_DIR_TMP_MAX_AGE: Duration = Duration::from_secs(3600);
pub const WORK_DIR_TMP_SWEEP_INTERVAL: Duration = Duration::from_secs(3600);
pub const WORK_DIR_ZSTD_LEVEL: i32 = 3;
pub const REPLAY_ZSTD_CONTENT_TYPE: &str = "application/zstd";
pub const SETUP_FORMAT_ZSTD: i16 = 1;
pub const MAX_SETUP_UNPACKED_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum WorkDirError {
    #[error("working folder is not configured")]
    NotConfigured,
    #[error("working folder is temporarily skipped")]
    Skipped,
    #[error("invalid working folder path")]
    InvalidPath,
    #[error("working folder sentinel missing")]
    MissingSentinel,
    #[error("working folder timed out")]
    TimedOut,
    #[error("working folder io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("working folder task failed: {0}")]
    Join(String),
}

#[derive(Debug, Default)]
pub(crate) struct WorkDirCircuit {
    pub(crate) unavailable_until: Option<Instant>,
    pub(crate) was_unavailable: bool,
}

#[derive(Clone, Debug)]
pub struct WorkDir {
    pub(crate) root: Option<PathBuf>,
    pub(crate) circuit: Arc<Mutex<WorkDirCircuit>>,
    pub(crate) timeout: Duration,
    pub(crate) cooldown: Duration,
}
