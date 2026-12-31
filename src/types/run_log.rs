use chrono::{DateTime, Utc};
use uuid::Uuid;

pub const LOGS_PER_ROUND: i64 = 32;
pub const LOGS_AT_ONCE: usize = 4;
pub const MERGE_PAUSE: u64 = 5;

/// A finished career whose turns are not in one file yet.
#[derive(Debug, sqlx::FromRow)]
pub struct FinishedLog {
    pub run_id: Uuid,
    pub account_id: String,
    pub region: String,
    pub scenario_id: i32,
    pub saved_turns: Vec<i16>,
    pub last_turn: Option<i32>,
    pub r2_prefix: String,
    pub r2_turns_prefix: String,
    pub compaction_due: DateTime<Utc>,
}
