use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

pub const ENABLE_CAREER_RACE_INGEST_ENV: &str = "ENABLE_CAREER_RACE_INGEST";
pub const CAREER_RACES_FILE_PREFIX: &str = "career-races";
pub const CAREER_RACE_FRAME_TARGET_RACES: usize = 400;
pub const CAREER_RACE_READY_BATCH_COUNT: usize = 1000;
pub const CAREER_RACE_READY_MAX_WAIT_HOURS: i64 = 24;
pub const CAREER_RACE_IDLE_DAYS: i64 = 7;
pub const CAREER_RACE_UNKNOWN_SET_WINDOW_HOURS: i64 = 12;
pub const CAREER_RACE_PACK_INTERVAL_SECS: u64 = 60;
pub const CAREER_RACE_DIRTY_REWRITE_INTERVAL_SECS: u64 = 86_400;
pub const CAREER_RACE_ARCHIVE_ZSTD_LEVEL: i32 = 11;
pub const CAREER_RACE_ZSTD_CONTENT_TYPE: &str = "application/zstd";
pub const CAREER_RACE_UNPACKED_LIMIT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct CareerRacePackThresholds {
    pub ready_batch_count: usize,
    pub ready_max_wait_hours: i64,
    pub idle_days: i64,
    pub frame_target_races: usize,
}

impl Default for CareerRacePackThresholds {
    fn default() -> Self {
        Self {
            ready_batch_count: CAREER_RACE_READY_BATCH_COUNT,
            ready_max_wait_hours: CAREER_RACE_READY_MAX_WAIT_HOURS,
            idle_days: CAREER_RACE_IDLE_DAYS,
            frame_target_races: CAREER_RACE_FRAME_TARGET_RACES,
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct WaitingCareerRaceRow {
    pub replay_id: Uuid,
    pub account_id: String,
    pub run_id: Option<Uuid>,
    pub region: String,
    pub turn: Option<i16>,
    pub race_id: Option<i32>,
    pub recorded_at: DateTime<Utc>,
    pub signed: bool,
    pub sim_status: String,
    pub sim_engine_build: Option<String>,
    pub recording_key: Option<String>,
    pub setup: Option<Vec<u8>>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ExistingCareerRaceSet {
    pub set_id: Uuid,
    pub account_id: String,
    pub region: String,
    pub recorded_at: DateTime<Utc>,
    pub signed: bool,
    pub replay_ids: Vec<Uuid>,
    pub turns: Vec<i16>,
    pub race_ids: Vec<i32>,
    pub ranks: Vec<i16>,
    pub file_id: i32,
    pub block_offset: i64,
    pub block_bytes: i32,
    pub file_key: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DirtyCareerRaceFile {
    pub file_id: i32,
    pub file_key: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct RemainingCareerRaceSet {
    pub set_id: Uuid,
    pub account_id: String,
    pub replay_ids: Vec<Uuid>,
    pub block_offset: i64,
    pub block_bytes: i32,
}

#[derive(Debug, Clone)]
pub(crate) struct ReadyCareerCandidate {
    pub max_recorded: DateTime<Utc>,
    pub existing: Option<ExistingCareerRaceSet>,
    pub is_career_known: bool,
    pub rows: Vec<WaitingCareerRaceRow>,
}

pub(crate) enum CareerRecordingTarget {
    None,
    WorkDir,
    R2,
}

pub struct EncodedCareerRaceArchive {
    pub file_bytes: i64,
    pub placements: Vec<(i64, i32)>,
}

#[derive(Debug, Clone)]
pub struct PlannedCareerRaceSet {
    pub set_id: Uuid,
    pub account_id: String,
    pub is_career_known: bool,
    pub region: String,
    pub recorded_at: DateTime<Utc>,
    pub signed: bool,
    pub replay_ids: Vec<Uuid>,
    pub turns: Vec<i16>,
    pub race_ids: Vec<i32>,
    pub ranks: Vec<i16>,
    pub lines: Vec<Value>,
    pub waiting_replay_ids_to_delete: Vec<Uuid>,
    pub old_file_id: Option<i32>,
    pub is_update: bool,
}
