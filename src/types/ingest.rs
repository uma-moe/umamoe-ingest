use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub(crate) const MAX_VETERANS: usize = 512;

/// One entry in the veteran list JSON array as uploaded by the client.
/// All fields except `trained_chara_id` are optional to be resilient
/// against schema additions in game updates.
#[derive(Debug, Deserialize, Clone)]
pub struct VeteranCharacter {
    pub trained_chara_id: i64,

    // Card / scenario
    pub card_id: Option<i32>,
    pub scenario_id: Option<i32>,
    pub route_id: Option<i32>,
    pub rarity: Option<i32>,
    pub succession_trained_chara_id_1: Option<i64>,
    pub succession_trained_chara_id_2: Option<i64>,
    pub succession_num: Option<i32>,

    // Stats
    pub speed: Option<i32>,
    pub stamina: Option<i32>,
    pub power: Option<i32>,
    pub wiz: Option<i32>,
    pub guts: Option<i32>,
    pub fans: Option<i32>,
    pub rank_score: Option<i64>,
    pub rank: Option<i32>,

    // Grade / style
    pub chara_grade: Option<i32>,
    pub talent_level: Option<i32>,
    pub running_style: Option<i32>,
    pub race_cloth_id: Option<i32>,
    pub nickname_id: Option<i32>,
    pub wins: Option<i32>,

    // Aptitudes
    pub proper_ground_turf: Option<i32>,
    pub proper_ground_dirt: Option<i32>,
    pub proper_running_style_nige: Option<i32>,
    pub proper_running_style_senko: Option<i32>,
    pub proper_running_style_sashi: Option<i32>,
    pub proper_running_style_oikomi: Option<i32>,
    pub proper_distance_short: Option<i32>,
    pub proper_distance_mile: Option<i32>,
    pub proper_distance_middle: Option<i32>,
    pub proper_distance_long: Option<i32>,

    // JSONB arrays
    pub skill_array: Option<serde_json::Value>,
    pub support_card_list: Option<serde_json::Value>,
    pub factor_info_array: Option<serde_json::Value>,
    pub win_saddle_id_array: Option<serde_json::Value>,
    pub succession_chara_array: Option<serde_json::Value>,

    // Timestamps as plain strings from game export ("YYYY-MM-DD HH:MM:SS")
    pub register_time: Option<String>,
    pub create_time: Option<String>,
}

/// Fields read from the DB for change detection.
/// This mirrors every uploaded field persisted by the ingester so a fresh
/// snapshot cannot leave stale columns behind on an existing row.
#[derive(Debug, sqlx::FromRow)]
pub struct VeteranCharacterRow {
    pub trained_chara_id: i64,
    pub card_id: Option<i32>,
    pub scenario_id: Option<i32>,
    pub route_id: Option<i32>,
    pub rarity: Option<i32>,
    pub succession_trained_chara_id_1: Option<i64>,
    pub succession_trained_chara_id_2: Option<i64>,
    pub succession_num: Option<i32>,
    pub speed: Option<i32>,
    pub stamina: Option<i32>,
    pub power: Option<i32>,
    pub wiz: Option<i32>,
    pub guts: Option<i32>,
    pub fans: Option<i32>,
    pub rank_score: Option<i64>,
    pub rank: Option<i32>,
    pub chara_grade: Option<i32>,
    pub talent_level: Option<i32>,
    pub running_style: Option<i32>,
    pub race_cloth_id: Option<i32>,
    pub nickname_id: Option<i32>,
    pub wins: Option<i32>,
    pub proper_ground_turf: Option<i32>,
    pub proper_ground_dirt: Option<i32>,
    pub proper_running_style_nige: Option<i32>,
    pub proper_running_style_senko: Option<i32>,
    pub proper_running_style_sashi: Option<i32>,
    pub proper_running_style_oikomi: Option<i32>,
    pub proper_distance_short: Option<i32>,
    pub proper_distance_mile: Option<i32>,
    pub proper_distance_middle: Option<i32>,
    pub proper_distance_long: Option<i32>,
    pub skill_array: serde_json::Value,
    pub support_card_list: serde_json::Value,
    pub factor_info_array: serde_json::Value,
    pub win_saddle_id_array: serde_json::Value,
    pub succession_chara_array: serde_json::Value,
    pub register_time: Option<DateTime<Utc>>,
    pub create_time: Option<DateTime<Utc>>,
}

/// Response returned after a successful ingest.
#[derive(Debug, Serialize)]
pub struct IngestResponse {
    pub inserted: i64,
    pub updated: i64,
    pub deleted: i64,
    pub total: i64,
}

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("Bad request: {0}")]
    BadRequest(String),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Unauthorized: {0}")]
    Unauthorized(String),

    #[error("Forbidden: {0}")]
    Forbidden(String),

    /// One upload of a batch that Umapyon must not try again as it is.
    #[error("Upload refused: {code}")]
    UploadRefused { code: &'static str, message: String },

    #[error("Account not linked: {message}")]
    AccountNotLinked {
        message: String,
        account_id: Option<String>,
    },

    #[error("Payload too large: {0}")]
    PayloadTooLarge(String),

    #[error("Unsupported media type: {0}")]
    UnsupportedMediaType(String),

    #[error("Service unavailable: {0}")]
    ServiceUnavailable(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

pub type Result<T> = std::result::Result<T, AppError>;
