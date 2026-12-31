use thiserror::Error;

pub(crate) const DEFAULT_RUNS_BUCKET: &str = "umamoe-runs";
pub(crate) const DEFAULT_REPLAYS_BUCKET: &str = "umamoe-replays";
pub(crate) const DEFAULT_SHARES_BUCKET: &str = "umamoe-shares";
pub(crate) const MAX_R2_UNPACKED_BYTES: usize = 64 * 1024 * 1024;

pub type ListedR2Object = (String, Option<chrono::DateTime<chrono::Utc>>);

#[derive(Debug, Error)]
pub enum R2Error {
    #[error("R2 configuration invalid: {0}")]
    InvalidConfig(String),
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("R2 returned HTTP {status}: {body}")]
    Upstream { status: u16, body: String },
    #[error("Compression error: {0}")]
    Compression(#[from] std::io::Error),
    #[error("Header encoding error: {0}")]
    InvalidHeader(String),
}

#[derive(Clone, Debug)]
pub struct R2Config {
    pub endpoint: String,
    pub host: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub runs_bucket: String,
    pub replays_bucket: String,
    pub shares_bucket: String,
    pub crashes_bucket: String,
}
