use chrono::{DateTime, NaiveDate, Utc};
use serde_json::Value;
use uuid::Uuid;

pub const LOGS_PER_ROUND: i64 = 32;
pub const LOGS_AT_ONCE: usize = 4;
pub const TURN_FETCHES_AT_ONCE: usize = 16;
pub const PACK_LOOP_PAUSE_SECS: u64 = 5;
pub const PACK_AFTER_RENAME_WAIT_SECS: u64 = 5;
pub const PACK_RETRY_DELAY_MINUTES: i64 = 30;
pub const ARCHIVE_ZSTD_LEVEL: i32 = 11;
pub const IDLE_CAREER_SWEEP_INTERVAL_SECS: u64 = 3600;
pub const ZSTD_CONTENT_TYPE: &str = "application/zstd";
pub const CAREER_COMPACTION_TASK_NAME: &str = "career_compaction";
pub const COMPACTION_FAILURE_MISSING_TURNS: &str = "missing_turns";
pub const COMPACTION_FAILURE_REASON_MAX_CHARS: usize = 512;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ClaimedCareerLog {
    pub run_id: Uuid,
    pub account_id: String,
    pub region: String,
    pub scenario_id: i32,
    pub run_mode: String,
    pub status: String,
    pub card_id: Option<i32>,
    pub trained_chara_id: Option<i64>,
    pub has_turn_log: bool,
    pub turn_count: i16,
    pub last_turn: Option<i16>,
    pub rank_score: Option<i32>,
    pub luck_score: Option<f64>,
    pub speed: Option<i16>,
    pub stamina: Option<i16>,
    pub power: Option<i16>,
    pub guts: Option<i16>,
    pub wit: Option<i16>,
    pub deck_card_ids: Vec<i32>,
    pub deck_limit_breaks: Option<Vec<i16>>,
    pub talent_level: Option<i16>,
    pub fans: Option<i64>,
    pub races_run: Option<i16>,
    pub unspent_sp: Option<i32>,
    pub blue_type: Option<String>,
    pub blue_stars: Option<i16>,
    pub pink_type: Option<String>,
    pub pink_stars: Option<i16>,
    pub green_stars: Option<i16>,
    pub white_count: Option<i16>,
    pub sparks_3star: Option<i16>,
    pub factor_ids: Option<Vec<i32>>,
    pub factor_levels: Option<Vec<i16>>,
    pub extra: Option<Value>,
    pub saved_turns: Vec<i16>,
    pub file_format: i16,
    pub file_month: Option<NaiveDate>,
    pub share_id: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub pack_due: DateTime<Utc>,
}

#[derive(Debug)]
pub(crate) struct TurnEntry {
    pub captured_at: Option<DateTime<Utc>>,
    pub source_rank: usize,
    pub doc: Value,
}

pub(crate) type FetchedTurnObject = (usize, String, Value);

#[derive(Debug, thiserror::Error)]
pub(crate) enum PackSourceError {
    #[error("{0}")]
    Permanent(String),
    #[error(transparent)]
    Transient(#[from] anyhow::Error),
}
