use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use uuid::Uuid;

pub(crate) const MAX_ROSTER_CARDS: usize = 2000;
pub(crate) const MAX_TRAINEES: usize = 2000;
pub(crate) const MAX_TALENT_LEVEL: i16 = 5;
pub(crate) const MAX_TRAINEE_HINTS: usize = 32;
pub(crate) const MAX_ACHIEVEMENTS_BATCH: usize = 2000;
pub(crate) const MAX_GACHA_PULLS_BATCH: usize = 2000;
pub(crate) const MAX_CM_CHARA_STATS_BATCH: usize = 200;
pub(crate) const MAX_LOH_CHARA_STATS_BATCH: usize = 200;
pub(crate) const MAX_LOH_PAST_RESULTS_BATCH: usize = 100;
pub(crate) const MAX_LOH_BORDERS_BATCH: usize = 200;
pub(crate) const MAX_LOH_RANKING_ENTRIES_BATCH: usize = 200;
pub(crate) const MAX_EVENT_RANKING_SNAPSHOTS_BATCH: usize = 200;
pub(crate) const MAX_BATCH_ITEMS: usize = 100;
pub(crate) const DEFAULT_SIGNING_MAX_SKEW_SECS: i64 = 300;

pub(crate) const MAX_JSONB_DEPTH: usize = 8;
pub(crate) const MAX_ACHIEVEMENT_META_BYTES: usize = 2_048;
pub(crate) const MAX_CM_TEAM_BYTES: usize = 4_096;
pub(crate) const MAX_CM_HISTORY_BYTES: usize = 16_384;
pub(crate) const MAX_LOH_TEAM_BYTES: usize = 8_192;
pub(crate) const MAX_LOH_FINAL_INFO_BYTES: usize = 4_096;
pub(crate) const MAX_LOH_RACE_HISTORY_BYTES: usize = 16_384;
pub(crate) const MAX_LOH_TRAINED_CHARA_BYTES: usize = 4_096;
pub(crate) const MAX_LOH_TEAM_MEMBERS_BYTES: usize = 4_096;
pub(crate) const MAX_LOH_HONOR_DATA_BYTES: usize = 2_048;
pub(crate) const MAX_LOH_INSPECTED_CHARAS_BYTES: usize = 16_384;
pub(crate) const MAX_EVENT_DETAILS_BYTES: usize = 16_384;
pub(crate) const MAX_EVENT_RANKING_PAYLOAD_BYTES: usize = 4_096;
pub(crate) const MAX_RUN_FINAL_STATS_BYTES: usize = 2_048;
pub(crate) const MAX_RUN_DECK_BYTES: usize = 4_096;
pub(crate) const MAX_RUN_PARENTS_BYTES: usize = 8_192;
pub(crate) const MAX_RUN_SPARKS_BYTES: usize = 8_192;
pub(crate) const MAX_RUN_SUMMARY_METRICS_BYTES: usize = 16_384;
pub(crate) const MAX_REPLAY_SUMMARY_BYTES: usize = 8_192;
pub(crate) const MAX_ECONOMY_CARAT_DELTAS: usize = 100;
pub(crate) const MAX_ECONOMY_ITEMS_BYTES: usize = 3_072;
pub(crate) const MAX_ECONOMY_CARAT_DELTAS_BYTES: usize = 12_288;
pub(crate) const MAX_CRASH_REPORT_BYTES: usize = 512 * 1024;
pub(crate) const MAX_CRASH_SUMMARY_BYTES: usize = 512;
pub(crate) const MAX_CRASH_TEXT_BYTES: usize = 128 * 1024;
pub(crate) const MAX_CRASH_LOG_TAIL_BYTES: usize = 64 * 1024;

pub(crate) const FORBIDDEN_AUTH_KEYS: &[&str] = &[
    "auth_key",
    "sid",
    "udid",
    "viewer_key",
    "session_token",
    "access_token",
    "refresh_token",
    "id_token",
    "dmm_token",
    "dmm_onetime_token",
    "device_id",
    "password",
    "cookie",
    "authorization",
];

#[derive(Clone, Debug, Default)]
pub struct SigningConfig {
    pub keys: HashMap<String, Vec<u8>>,
    pub bypass_key_ids: HashSet<String>,
    pub revoked_key_ids: HashSet<String>,
    pub max_skew_secs: i64,
    pub required: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncCategory {
    SupportRoster,
    CmResults,
    Achievements,
    GachaPulls,
    TrainingRuns,
    Replays,
    ProfileLive,
    LohResults,
    Events,
    AnonAggregates,
    Trainees,
    Economy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompanionSyncPrefs {
    pub account_id: String,
    pub sync_support_roster: bool,
    pub sync_cm_results: bool,
    pub sync_achievements: bool,
    pub sync_gacha_pulls: bool,
    pub sync_training_runs: bool,
    pub sync_replays: bool,
    pub sync_profile_live: bool,
    pub sync_loh_results: bool,
    pub sync_events: bool,
    #[serde(default = "defaultTrue")]
    pub sync_trainees: bool,
    #[serde(default = "defaultTrue")]
    pub sync_economy: bool,
    pub allow_anon_aggregates: bool,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct CompanionIngestResponse {
    pub status: &'static str,
    pub skipped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub inserted: i64,
    pub updated: i64,
    pub deleted: i64,
    pub total: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r2_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r2_prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r2_turns_prefix: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct HeartbeatResponse {
    pub account_id: String,
    pub server_time: DateTime<Utc>,
    pub prefs: CompanionSyncPrefs,
}

#[derive(Debug, Deserialize)]
pub struct ProfileSupportCardInput {
    pub support_card_id: i32,
    pub limit_break_count: Option<i32>,
    pub experience: i32,
}

#[derive(Debug, Deserialize)]
pub struct ProfileIngestRequest {
    pub name: Option<String>,
    pub comment: Option<String>,
    pub follower_num: Option<i32>,
    pub own_follow_num: Option<i32>,
    pub rank_score: Option<i64>,
    pub team_class: Option<i32>,
    pub best_team_class: Option<i32>,
    pub team_evaluation_point: Option<i64>,
    pub leader_chara_dress_id: Option<i32>,
    pub enable_circle_scout: Option<i32>,
    pub support_card: Option<ProfileSupportCardInput>,
}

#[derive(Debug, Deserialize)]
pub struct SupportRosterItemInput {
    pub support_card_id: i32,
    #[serde(default)]
    pub limit_break: i16,
    #[serde(default = "defaultLevel")]
    pub level: i16,
    #[serde(default)]
    pub experience: i32,
}

fn defaultTrue() -> bool {
    true
}

fn defaultLevel() -> i16 {
    1
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InventorySource {
    Memory,
    #[default]
    Login,
}

#[derive(Debug, Deserialize)]
pub struct SupportRosterIngestRequest {
    #[serde(default)]
    pub replace_all: bool,
    #[serde(default)]
    pub source: InventorySource,
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub cards: Vec<SupportRosterItemInput>,
}

#[derive(Debug, Deserialize)]
pub struct TraineesIngestRequest {
    #[serde(default)]
    pub replace_all: bool,
    #[serde(default)]
    pub source: InventorySource,
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub trainees: Vec<TraineeItemInput>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct TraineeItemInput {
    pub card_id: i32,
    pub talent_level: i16,
    pub rarity: Option<i16>,
    pub hint_levels: Option<Vec<TraineeHintInput>>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct TraineeHintInput {
    pub skill_id: i32,
    pub level: i16,
}

#[derive(Debug, Deserialize)]
pub struct CmResultIngestRequest {
    pub cm_id: i32,
    pub round_no: i16,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default = "defaultCmLeague")]
    pub league: String,
    pub group_id: Option<String>,
    #[serde(default)]
    pub wins: i16,
    #[serde(default)]
    pub losses: i16,
    pub final_rank: Option<i16>,
    #[serde(default = "defaultJsonArray")]
    pub team_json: serde_json::Value,
    #[serde(default)]
    pub is_partial: bool,
    pub recorded_at: Option<DateTime<Utc>>,
}

fn defaultCmLeague() -> String {
    "graded".to_string()
}

fn defaultJsonArray() -> serde_json::Value {
    serde_json::Value::Array(vec![])
}

fn defaultJsonObject() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

#[derive(Debug, Deserialize)]
pub struct AchievementItemInput {
    pub kind: String,
    pub item_id: i32,
    #[serde(default = "defaultJsonObject")]
    pub meta_json: serde_json::Value,
    pub unlocked_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct AchievementsIngestRequest {
    pub items: Vec<AchievementItemInput>,
}

#[derive(Debug, Deserialize)]
pub struct GachaPullItemInput {
    pub pull_uid: String,
    pub banner_id: i32,
    #[serde(default = "defaultGachaType")]
    pub gacha_type: String,
    pub rarity: i16,
    pub item_id: i32,
    #[serde(default)]
    pub is_pickup: bool,
    #[serde(default)]
    pub is_free: bool,
    pub pity_count: Option<i32>,
    pub pulled_at: Option<DateTime<Utc>>,
}

fn defaultGachaType() -> String {
    "character".to_string()
}

#[derive(Debug, Deserialize)]
pub struct GachaPullsIngestRequest {
    pub pulls: Vec<GachaPullItemInput>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    Manual,
    Independent,
}

fn defaultManualMode() -> RunMode {
    RunMode::Manual
}

#[derive(Debug, Deserialize)]
pub struct TrainingRunIngestRequest {
    pub run_id: Option<Uuid>,
    pub trained_chara_id: Option<i64>,
    pub card_id: Option<i32>,
    pub scenario_id: i32,
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub run_mode: RunMode,
    pub status: Option<String>,
    pub turn_count: Option<i32>,
    pub last_turn: Option<i32>,
    pub rank_score: Option<i64>,
    pub luck_score: Option<f64>,
    #[serde(default)]
    pub sparks_3star_count: i64,
    #[serde(default = "defaultJsonObject")]
    pub final_stats: serde_json::Value,
    #[serde(default = "defaultJsonArray")]
    pub deck: serde_json::Value,
    #[serde(default = "defaultJsonArray")]
    pub parents: serde_json::Value,
    #[serde(default = "defaultJsonObject")]
    pub sparks: serde_json::Value,
    #[serde(default = "defaultJsonObject")]
    pub summary_metrics: serde_json::Value,
    pub turn_log: Option<serde_json::Value>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub source: Option<String>,
    /// Whether Umapyon signed this upload. The sender cannot claim it.
    #[serde(skip)]
    pub is_signed: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TrainingTurnInput {
    pub turn: i32,
    pub capture_id: Option<String>,
    pub captured_at: Option<DateTime<Utc>>,
    pub payload: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub struct TrainingRunTurnsIngestRequest {
    pub run_id: Uuid,
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub scenario_id: i32,
    pub card_id: Option<i32>,
    #[serde(default = "defaultManualMode")]
    pub run_mode: RunMode,
    pub final_stats: Option<serde_json::Value>,
    pub deck: Option<serde_json::Value>,
    pub summary_metrics: Option<serde_json::Value>,
    pub started_at: Option<DateTime<Utc>>,
    pub turn: Option<i32>,
    pub capture_id: Option<String>,
    pub captured_at: Option<DateTime<Utc>>,
    pub payload: Option<serde_json::Value>,
    #[serde(default)]
    pub turns: Vec<TrainingTurnInput>,
    /// When Umapyon saw the turn. Without a signature, the time we got it counts.
    #[serde(skip)]
    pub seen_at: Option<DateTime<Utc>>,
    /// Whether Umapyon signed this upload. The sender cannot claim it.
    #[serde(skip)]
    pub is_signed: bool,
}

#[derive(Debug, Deserialize)]
pub struct RaceReplayIngestRequest {
    pub replay_id: Option<Uuid>,
    #[serde(default = "defaultRaceKind")]
    pub race_kind: String,
    pub race_id: Option<i64>,
    pub run_id: Option<Uuid>,
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub turn: Option<i16>,
    pub cm_id: Option<i32>,
    #[serde(default)]
    pub round_no: Option<i16>,
    #[serde(default)]
    pub race_num: Option<i16>,
    #[serde(default)]
    pub room_id: Option<i64>,
    #[serde(default)]
    pub course_id: Option<i32>,
    #[serde(default)]
    pub random_seed: Option<i32>,
    #[serde(default = "defaultJsonObject")]
    pub summary: serde_json::Value,
    pub replay_payload: serde_json::Value,
    pub recorded_at: Option<DateTime<Utc>>,
    /// Whether Umapyon signed this upload. The sender cannot claim it.
    #[serde(skip)]
    pub is_signed: bool,
}

fn defaultRaceKind() -> String {
    "cm".to_string()
}

fn defaultRegion() -> String {
    "global".to_string()
}

#[derive(Debug, Deserialize)]
pub struct LohPastResultInput {
    pub heroes_id: i32,
    pub league_rank: i32,
    pub league_score: i32,
    #[serde(default)]
    pub is_finalist: bool,
}

#[derive(Debug, Deserialize)]
pub struct LohCharaStatInput {
    pub trained_chara_id: i64,
    pub card_id: Option<i32>,
    pub running_style: Option<i16>,
    #[serde(default)]
    pub rank_count_1: i32,
    #[serde(default)]
    pub rank_count_2: i32,
    #[serde(default)]
    pub rank_count_3: i32,
    #[serde(default)]
    pub rank_count_unplaced: i32,
    #[serde(default = "defaultJsonArray")]
    pub race_history_array: serde_json::Value,
    #[serde(default = "defaultJsonObject")]
    pub trained_chara_json: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub struct LohResultIngestRequest {
    pub heroes_id: i32,
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub stage: Option<i16>,
    pub stage_step: Option<i16>,
    pub league_rank: Option<i32>,
    #[serde(default)]
    pub league_score: i32,
    pub ranking: Option<i32>,
    pub perfect_league_score: Option<i32>,
    #[serde(default)]
    pub is_finalist: bool,
    pub hero_gauge: Option<i32>,
    pub hero_skill_id: Option<i32>,
    pub honor_chara_id: Option<i32>,
    pub team_name: Option<String>,
    #[serde(default = "defaultJsonObject")]
    pub own_team_info: serde_json::Value,
    #[serde(default = "defaultJsonObject")]
    pub final_info: serde_json::Value,
    #[serde(default)]
    pub chara_stats: Vec<LohCharaStatInput>,
    #[serde(default)]
    pub past_results: Vec<LohPastResultInput>,
}

#[derive(Debug, Deserialize)]
pub struct LohBorderInput {
    pub ranking_range_id: i32,
    pub league_score: i32,
}

#[derive(Debug, Deserialize)]
pub struct LohRankingEntryInput {
    pub rank: i32,
    pub league_score: i32,
    pub viewer_id: i64,
    #[serde(default)]
    pub snapshot_id: i64,
    pub team_name: Option<String>,
    pub leader_chara_id: Option<i32>,
    pub leader_chara_dress_id: Option<i32>,
    #[serde(default = "defaultJsonArray")]
    pub team_member_array: serde_json::Value,
    #[serde(default = "defaultJsonObject")]
    pub honor_data: serde_json::Value,
    #[serde(default = "defaultJsonArray")]
    pub inspected_charas_json: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub struct LohRankingsIngestRequest {
    pub heroes_id: i32,
    #[serde(default = "defaultRegion")]
    pub region: String,
    #[serde(default)]
    pub borders: Vec<LohBorderInput>,
    #[serde(default)]
    pub ranking_entries: Vec<LohRankingEntryInput>,
    pub observed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct TtBorderLineInput {
    #[serde(default)]
    pub promotion_rank: i32,
    #[serde(default)]
    pub keep_rank: i32,
    #[serde(default)]
    pub demotion_rank: i32,
    #[serde(default)]
    pub promotion_point: i32,
    #[serde(default)]
    pub keep_point: i32,
    #[serde(default)]
    pub demotion_point: i32,
}

#[derive(Debug, Deserialize)]
pub struct TtCutoffIngestRequest {
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub term_id: i32,
    pub team_class: i16,
    pub border_line: TtBorderLineInput,
    pub observed_rank: Option<i32>,
    pub best_point: Option<i32>,
    pub observed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct CmCharaStatInput {
    pub trained_chara_id: i64,
    pub card_id: Option<i32>,
    #[serde(default)]
    pub race_count: i32,
    #[serde(default)]
    pub win_count: i32,
    #[serde(default)]
    pub second_count: i32,
    #[serde(default)]
    pub third_count: i32,
    #[serde(default = "defaultJsonArray")]
    pub history_json: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub struct CmCharaStatsIngestRequest {
    pub cm_id: i32,
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub stats: Vec<CmCharaStatInput>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct EconomyDailyTotalsInput {
    #[serde(default)]
    pub carats_free_in: i64,
    #[serde(default)]
    pub carats_free_out: i64,
    #[serde(default)]
    pub carats_paid_in: i64,
    #[serde(default)]
    pub carats_paid_out: i64,
    #[serde(default)]
    pub monies_in: i64,
    #[serde(default)]
    pub monies_out: i64,
    #[serde(default)]
    pub support_points_in: i64,
    #[serde(default)]
    pub support_points_out: i64,
    #[serde(default)]
    pub friend_points_in: i64,
    #[serde(default)]
    pub friend_points_out: i64,
    #[serde(default)]
    pub club_points_in: i64,
    #[serde(default)]
    pub club_points_out: i64,
    #[serde(default)]
    pub tp_used: i64,
    #[serde(default)]
    pub tp_recovered: i64,
    #[serde(default)]
    pub tp_resets: i32,
    #[serde(default)]
    pub tp_resets_carats: i32,
    #[serde(default)]
    pub tp_resets_item: i32,
    #[serde(default)]
    pub rp_used: i64,
    #[serde(default)]
    pub rp_recovered: i64,
    #[serde(default)]
    pub rp_resets: i32,
    #[serde(default)]
    pub rp_resets_carats: i32,
    #[serde(default)]
    pub rp_resets_item: i32,
    #[serde(default)]
    pub fans_gained: i64,
    #[serde(default)]
    pub items_in: std::collections::BTreeMap<i32, i64>,
    #[serde(default)]
    pub items_out: std::collections::BTreeMap<i32, i64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct EconomyBalancesInput {
    pub carats_free: Option<i64>,
    pub carats_paid: Option<i64>,
    pub monies: Option<i64>,
    pub support_points: Option<i64>,
    pub friend_points: Option<i64>,
    pub club_points: Option<i64>,
    pub tp: Option<i32>,
    pub max_tp: Option<i32>,
    pub tp_max_recovery_time: Option<i64>,
    pub rp: Option<i32>,
    pub max_rp: Option<i32>,
    pub rp_max_recovery_time: Option<i64>,
    pub fans: Option<i64>,
    #[serde(default)]
    pub items: std::collections::BTreeMap<i32, i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CaratDeltaInput {
    pub observed_at: String,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paid: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_free: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_paid: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct EconomyIngestRequest {
    pub capture_id: String,
    pub day: String,
    pub observed_at: Option<DateTime<Utc>>,
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub kind: String,
    pub totals: Option<EconomyDailyTotalsInput>,
    #[serde(default)]
    pub carat_deltas: Vec<CaratDeltaInput>,
    pub balances: Option<EconomyBalancesInput>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NormalizedFinalStats {
    pub speed: Option<i16>,
    pub stamina: Option<i16>,
    pub power: Option<i16>,
    pub guts: Option<i16>,
    pub wit: Option<i16>,
    pub total: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NormalizedCareerSparks {
    pub blue_type: Option<String>,
    pub blue_stars: Option<i16>,
    pub pink_type: Option<String>,
    pub pink_stars: Option<i16>,
    pub green_stars: Option<i16>,
    pub white_count: Option<i16>,
    pub sparks_3star: Option<i16>,
    pub factor_ids: Option<Vec<i32>>,
    pub factor_levels: Option<Vec<i16>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NormalizedSummaryMetrics {
    pub fans: Option<i64>,
    pub races_run: Option<i16>,
    pub unspent_sp: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct NormalizedRaceSummary {
    pub own_gates: Option<Vec<i16>>,
    pub extra: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Copy)]
pub struct RunRollupDelta<'a> {
    pub region: &'a str,
    pub scenario_id: i32,
    pub run_mode: &'a str,
    pub rank_score: Option<i64>,
    pub luck_score: Option<f64>,
    pub sparks_3star_count: i64,
    pub blue_stars: Option<i16>,
    pub pink_stars: Option<i16>,
    pub completed_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct EventRankingSnapshotInput {
    #[serde(default = "defaultBoardKey")]
    pub board_key: String,
    pub viewer_id: i64,
    pub rank: i32,
    #[serde(default)]
    pub score: i64,
    #[serde(default = "defaultJsonObject")]
    pub payload_json: serde_json::Value,
}

fn defaultBoardKey() -> String {
    "overall".to_string()
}

#[derive(Debug, Deserialize)]
pub struct EventRecordIngestRequest {
    pub event_type: String,
    pub event_id: i32,
    #[serde(default = "defaultRegion")]
    pub region: String,
    pub score: Option<i64>,
    pub rank: Option<i32>,
    pub win_count: Option<i32>,
    pub clear_count: Option<i32>,
    #[serde(default = "defaultJsonObject")]
    pub details_json: serde_json::Value,
    #[serde(default)]
    pub ranking_snapshots: Vec<EventRankingSnapshotInput>,
}

#[derive(Debug, Deserialize)]
pub struct BatchIngestRequest {
    pub items: Vec<BatchIngestItem>,
}

/// The signed parts of a batch, with every payload exactly as it was sent.
#[derive(Debug, Deserialize)]
pub struct SignedBatch<'a> {
    #[serde(borrow)]
    pub items: Vec<SignedUpload<'a>>,
}

#[derive(Debug, Deserialize)]
pub struct SignedUpload<'a> {
    pub id: Option<Uuid>,
    pub account_id: Option<String>,
    #[serde(rename = "type")]
    pub kind: String,
    /// When Umapyon saved it, in seconds.
    pub signed_at: Option<i64>,
    pub signature: Option<String>,
    #[serde(borrow)]
    pub payload: &'a RawValue,
}

#[derive(Debug, Deserialize)]
pub struct BatchIngestItem {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(rename = "type")]
    pub kind: String,
    pub payload: serde_json::Value,
}

#[derive(Debug, Serialize)]
pub struct BatchIngestItemResult {
    pub index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(rename = "type")]
    pub kind: String,
    pub ok: bool,
    pub status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response: Option<serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct BatchIngestResponse {
    pub status: &'static str,
    pub total: usize,
    pub succeeded: usize,
    pub skipped: usize,
    pub failed: usize,
    pub results: Vec<BatchIngestItemResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrashReportIngestRequest {
    pub report_id: String,
    pub kind: String,
    pub occurred_at: DateTime<Utc>,
    pub app_version: String,
    pub branch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os_version: Option<String>,
    pub summary: String,
    pub crash_text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_tail: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CrashReportIngestResponse {
    pub status: &'static str,
    pub report_id: String,
    pub stored: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r2_key: Option<String>,
    pub webhook_notified: bool,
}
