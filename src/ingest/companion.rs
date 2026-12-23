use std::collections::{BTreeMap, BTreeSet, HashSet};

use chrono::{DateTime, Timelike, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use crate::ingest::{isSyncEnabled, lockAccountIngest, resolveAccountId, AppError, Result};
use crate::r2::{gzipBytes, R2Client};
use crate::types::companion::{
    AchievementsIngestRequest, CmCharaStatsIngestRequest, CmResultIngestRequest,
    CompanionIngestResponse, CompanionSyncPrefs, EventRecordIngestRequest, GachaPullsIngestRequest,
    HeartbeatResponse, InventorySource, LohRankingsIngestRequest, LohResultIngestRequest,
    ProfileIngestRequest, RaceReplayIngestRequest, RunMode, SupportRosterIngestRequest,
    SyncCategory, TraineeHintInput, TraineesIngestRequest, TrainingRunIngestRequest,
    TrainingRunTurnsIngestRequest, TrainingTurnInput, TtCutoffIngestRequest,
    MAX_ACHIEVEMENTS_BATCH, MAX_ACHIEVEMENT_META_BYTES, MAX_CM_CHARA_STATS_BATCH,
    MAX_CM_HISTORY_BYTES, MAX_CM_TEAM_BYTES, MAX_EVENT_DETAILS_BYTES,
    MAX_EVENT_RANKING_PAYLOAD_BYTES, MAX_EVENT_RANKING_SNAPSHOTS_BATCH, MAX_GACHA_PULLS_BATCH,
    MAX_JSONB_DEPTH, MAX_LOH_BORDERS_BATCH, MAX_LOH_CHARA_STATS_BATCH, MAX_LOH_FINAL_INFO_BYTES,
    MAX_LOH_HONOR_DATA_BYTES, MAX_LOH_INSPECTED_CHARAS_BYTES, MAX_LOH_PAST_RESULTS_BATCH,
    MAX_LOH_RACE_HISTORY_BYTES, MAX_LOH_RANKING_ENTRIES_BATCH, MAX_LOH_TEAM_BYTES,
    MAX_LOH_TEAM_MEMBERS_BYTES, MAX_LOH_TRAINED_CHARA_BYTES, MAX_REPLAY_SUMMARY_BYTES,
    MAX_ROSTER_CARDS, MAX_RUN_DECK_BYTES, MAX_RUN_FINAL_STATS_BYTES, MAX_RUN_PARENTS_BYTES,
    MAX_RUN_SPARKS_BYTES, MAX_RUN_SUMMARY_METRICS_BYTES, MAX_TALENT_LEVEL, MAX_TRAINEES,
    MAX_TRAINEE_HINTS,
};

const MAX_TURNS_BATCH: usize = 200;

const COMPACT_TRAINED_CHARA_KEYS: &[&str] = &[
    "trained_chara_id",
    "card_id",
    "rarity",
    "talent_level",
    "rank_score",
    "rank",
    "speed",
    "stamina",
    "power",
    "guts",
    "wiz",
    "running_style",
    "proper_distance_short",
    "proper_distance_mile",
    "proper_distance_middle",
    "proper_distance_long",
    "proper_running_style_nige",
    "proper_running_style_senko",
    "proper_running_style_sashi",
    "proper_running_style_oikomi",
    "proper_ground_turf",
    "proper_ground_dirt",
    "skill_ids",
];

const REDUNDANT_ACHIEVEMENT_KEYS: &[&str] = &[
    "item_id",
    "achievement_id",
    "title_id",
    "trophy_id",
    "unlocked_at",
    "kind",
];

fn jsonDepth(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Array(items) => 1 + items.iter().map(jsonDepth).max().unwrap_or(0),
        serde_json::Value::Object(map) => 1 + map.values().map(jsonDepth).max().unwrap_or(0),
        _ => 0,
    }
}

pub(crate) fn validateJsonbSize(
    field: &str,
    value: &serde_json::Value,
    max_bytes: usize,
) -> Result<()> {
    if jsonDepth(value) > MAX_JSONB_DEPTH {
        return Err(AppError::BadRequest(format!(
            "{field} exceeds maximum nesting depth of {MAX_JSONB_DEPTH}"
        )));
    }
    let bytes = serde_json::to_vec(value)
        .map_err(|e| AppError::BadRequest(format!("Invalid JSON in {field}: {e}")))?;
    if bytes.len() > max_bytes {
        return Err(AppError::BadRequest(format!(
            "{field} exceeds maximum size of {max_bytes} bytes (got {} bytes)",
            bytes.len()
        )));
    }
    Ok(())
}

pub(crate) fn compactAchievementMeta(kind: &str, raw: &serde_json::Value) -> serde_json::Value {
    let Some(obj) = raw.as_object() else {
        return serde_json::json!({});
    };
    match kind {
        "title" => {
            let step = obj
                .get("step")
                .and_then(serde_json::Value::as_i64)
                .filter(|&v| v > 0);
            match step {
                Some(v) => serde_json::json!({ "step": v }),
                None => serde_json::json!({}),
            }
        }
        "trophy" => {
            let mut ids = BTreeSet::new();
            if let Some(arr) = obj.get("chara_ids").and_then(serde_json::Value::as_array) {
                for entry in arr {
                    if let Some(id) = entry.as_i64().filter(|&v| v > 0) {
                        ids.insert(id);
                    }
                }
            }
            if ids.is_empty() {
                serde_json::json!({})
            } else {
                serde_json::json!({ "chara_ids": ids.into_iter().collect::<Vec<_>>() })
            }
        }
        _ => {
            let mut out = serde_json::Map::new();
            for (k, v) in obj {
                if REDUNDANT_ACHIEVEMENT_KEYS.contains(&k.as_str()) || v.is_null() {
                    continue;
                }
                out.insert(k.clone(), v.clone());
            }
            serde_json::Value::Object(out)
        }
    }
}

pub(crate) fn compactTrainedCharaSummary(raw: &serde_json::Value) -> serde_json::Value {
    let Some(obj) = raw.as_object() else {
        return serde_json::json!({});
    };
    if obj.is_empty() {
        return serde_json::json!({});
    }
    let mut out = serde_json::Map::new();
    for &key in COMPACT_TRAINED_CHARA_KEYS {
        if let Some(val) = obj.get(key) {
            if !val.is_null() {
                out.insert(key.to_string(), val.clone());
            }
        }
    }
    if let Some(skills) = obj.get("skill_array").and_then(serde_json::Value::as_array) {
        let mut compact_skills = Vec::with_capacity(skills.len());
        for sk in skills {
            if let Some(sk_obj) = sk.as_object() {
                let skill_id = sk_obj.get("skill_id").and_then(serde_json::Value::as_i64);
                let level = sk_obj.get("level").and_then(serde_json::Value::as_i64);
                if let Some(sid) = skill_id {
                    let mut entry = serde_json::Map::new();
                    entry.insert("skill_id".to_string(), serde_json::json!(sid));
                    if let Some(lv) = level {
                        entry.insert("level".to_string(), serde_json::json!(lv));
                    }
                    compact_skills.push(serde_json::Value::Object(entry));
                }
            } else if let Some(sid) = sk.as_i64() {
                compact_skills.push(serde_json::json!(sid));
            }
        }
        if !compact_skills.is_empty() {
            out.insert(
                "skill_array".to_string(),
                serde_json::Value::Array(compact_skills),
            );
        }
    }
    serde_json::Value::Object(out)
}

pub(crate) fn compactInspectedCharas(raw: &serde_json::Value) -> serde_json::Value {
    let Some(arr) = raw.as_array() else {
        return serde_json::json!([]);
    };
    let compacted: Vec<serde_json::Value> = arr
        .iter()
        .map(compactTrainedCharaSummary)
        .filter(|v| v.as_object().is_some_and(|m| !m.is_empty()))
        .collect();
    serde_json::Value::Array(compacted)
}

pub(super) fn skippedResponse(category: &str) -> CompanionIngestResponse {
    CompanionIngestResponse {
        status: "skipped",
        skipped: true,
        reason: Some(format!("sync_disabled:{category}")),
        inserted: 0,
        updated: 0,
        deleted: 0,
        total: 0,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    }
}

pub async fn ingestProfile(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: ProfileIngestRequest,
) -> Result<CompanionIngestResponse> {
    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::ProfileLive).await? {
        return Ok(skippedResponse("profile_live"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let fallback_name = req.name.clone().unwrap_or_else(|| "Trainer".to_string());
    sqlx::query(
        r#"
        INSERT INTO trainer (
            account_id, name, comment, follower_num, own_follow_num, fans,
            rank_score, team_class, best_team_class, team_evaluation_point,
            leader_chara_dress_id, enable_circle_scout, last_updated
        ) VALUES (
            $1, $2, $3, COALESCE($4, 0), $5, $6,
            $7, $8, $9, COALESCE($10, 0),
            $11, $12, NOW()
        )
        ON CONFLICT (account_id) DO UPDATE SET
            name = COALESCE($13, trainer.name),
            comment = COALESCE(EXCLUDED.comment, trainer.comment),
            follower_num = COALESCE($4, trainer.follower_num),
            own_follow_num = COALESCE(EXCLUDED.own_follow_num, trainer.own_follow_num),
            fans = COALESCE(EXCLUDED.fans, trainer.fans),
            rank_score = COALESCE(EXCLUDED.rank_score, trainer.rank_score),
            team_class = COALESCE(EXCLUDED.team_class, trainer.team_class),
            best_team_class = COALESCE(EXCLUDED.best_team_class, trainer.best_team_class),
            team_evaluation_point = COALESCE($10, trainer.team_evaluation_point),
            leader_chara_dress_id = COALESCE(EXCLUDED.leader_chara_dress_id, trainer.leader_chara_dress_id),
            enable_circle_scout = COALESCE(EXCLUDED.enable_circle_scout, trainer.enable_circle_scout),
            last_updated = NOW()
        "#,
    )
    .bind(&account_id)
    .bind(&fallback_name)
    .bind(req.comment)
    .bind(req.follower_num)
    .bind(req.own_follow_num)
    .bind(req.fans)
    .bind(req.rank_score)
    .bind(req.team_class)
    .bind(req.best_team_class)
    .bind(req.team_evaluation_point)
    .bind(req.leader_chara_dress_id)
    .bind(req.enable_circle_scout)
    .bind(req.name)
    .execute(&mut *tx)
    .await?;

    if let Some(card) = req.support_card {
        sqlx::query("DELETE FROM support_card WHERE account_id = $1 AND support_card_id <> $2")
            .bind(&account_id)
            .bind(card.support_card_id)
            .execute(&mut *tx)
            .await?;

        sqlx::query(
            r#"
            INSERT INTO support_card (account_id, support_card_id, limit_break_count, experience)
            VALUES ($1, $2, COALESCE($3, 0), $4)
            ON CONFLICT (account_id, support_card_id) DO UPDATE SET
                limit_break_count = COALESCE(EXCLUDED.limit_break_count, support_card.limit_break_count),
                experience = EXCLUDED.experience
            "#,
        )
        .bind(&account_id)
        .bind(card.support_card_id)
        .bind(card.limit_break_count)
        .bind(card.experience)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: 0,
        updated: 1,
        deleted: 0,
        total: 1,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

impl InventorySource {
    fn asStr(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Login => "login",
        }
    }
}

pub(crate) fn validateRosterRequest(req: &SupportRosterIngestRequest) -> Result<()> {
    if req.cards.is_empty() {
        return Err(AppError::BadRequest(
            "Support roster card list must not be empty".into(),
        ));
    }
    if req.cards.len() > MAX_ROSTER_CARDS {
        return Err(AppError::BadRequest(format!(
            "Support roster exceeds maximum of {MAX_ROSTER_CARDS} cards"
        )));
    }
    let mut seen = HashSet::with_capacity(req.cards.len());
    for card in &req.cards {
        if card.support_card_id <= 0 {
            return Err(AppError::BadRequest(format!(
                "Invalid support_card_id {}",
                card.support_card_id
            )));
        }
        if !seen.insert(card.support_card_id) {
            return Err(AppError::BadRequest(format!(
                "Duplicate support_card_id {} in upload",
                card.support_card_id
            )));
        }
    }
    Ok(())
}

pub async fn ingestSupportRoster(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: SupportRosterIngestRequest,
) -> Result<CompanionIngestResponse> {
    validateRosterRequest(&req)?;
    let region = normalizeRegion(&req.region)?;

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::SupportRoster).await? {
        return Ok(skippedResponse("support_roster"));
    }

    let card_ids: Vec<i32> = req.cards.iter().map(|c| c.support_card_id).collect();
    let limit_breaks: Vec<i16> = req.cards.iter().map(|c| c.limit_break).collect();
    let levels: Vec<i16> = req.cards.iter().map(|c| c.level).collect();
    let experiences: Vec<i32> = req.cards.iter().map(|c| c.experience).collect();

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let res = sqlx::query(
        r#"
        INSERT INTO trainer_support_roster (
            account_id, region, support_card_id, limit_break, level, experience, updated_at
        )
        SELECT $1, $6, card.support_card_id, card.limit_break, card.level, card.experience, NOW()
        FROM UNNEST($2::int4[], $3::int2[], $4::int2[], $5::int4[])
            AS card(support_card_id, limit_break, level, experience)
        ON CONFLICT (account_id, region, support_card_id) DO UPDATE SET
            limit_break = EXCLUDED.limit_break,
            level = EXCLUDED.level,
            experience = EXCLUDED.experience,
            updated_at = NOW()
        WHERE (trainer_support_roster.limit_break, trainer_support_roster.level,
               trainer_support_roster.experience)
            IS DISTINCT FROM (EXCLUDED.limit_break, EXCLUDED.level, EXCLUDED.experience)
        "#,
    )
    .bind(&account_id)
    .bind(&card_ids)
    .bind(&limit_breaks)
    .bind(&levels)
    .bind(&experiences)
    .bind(&region)
    .execute(&mut *tx)
    .await?;
    let upserted = res.rows_affected() as i64;

    if req.replace_all {
        sqlx::query(
            r#"
            INSERT INTO trainer_inventory_sync (account_id, region, roster_source, roster_synced_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (account_id, region) DO UPDATE SET
                roster_source = EXCLUDED.roster_source,
                roster_synced_at = EXCLUDED.roster_synced_at
            "#,
        )
        .bind(&account_id)
        .bind(&region)
        .bind(req.source.asStr())
        .execute(&mut *tx)
        .await?;
    }

    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM trainer_support_roster WHERE account_id = $1 AND region = $2",
    )
    .bind(&account_id)
    .bind(&region)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: upserted,
        updated: 0,
        deleted: 0,
        total,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

fn validateTraineeHints(card_id: i32, hints: &[TraineeHintInput]) -> Result<()> {
    if hints.len() > MAX_TRAINEE_HINTS {
        return Err(AppError::BadRequest(format!(
            "Too many hint levels for card_id {card_id}"
        )));
    }

    let mut seen = HashSet::with_capacity(hints.len());
    for hint in hints {
        if hint.skill_id <= 0 || !(0..=5).contains(&hint.level) {
            return Err(AppError::BadRequest(format!(
                "Invalid skill or hint level for card_id {card_id}"
            )));
        }

        if !seen.insert(hint.skill_id) {
            return Err(AppError::BadRequest(format!(
                "Duplicate skill_id {} for card_id {card_id}",
                hint.skill_id
            )));
        }
    }

    Ok(())
}

pub(crate) fn validateTraineesRequest(req: &TraineesIngestRequest) -> Result<()> {
    if req.trainees.is_empty() {
        return Err(AppError::BadRequest(
            "Trainee list must not be empty".into(),
        ));
    }
    if req.trainees.len() > MAX_TRAINEES {
        return Err(AppError::BadRequest(format!(
            "Trainee list exceeds maximum of {MAX_TRAINEES}"
        )));
    }
    let mut seen = HashSet::with_capacity(req.trainees.len());
    for trainee in &req.trainees {
        if trainee.card_id <= 0 {
            return Err(AppError::BadRequest(format!(
                "Invalid card_id {}",
                trainee.card_id
            )));
        }
        if !(1..=MAX_TALENT_LEVEL).contains(&trainee.talent_level) {
            return Err(AppError::BadRequest(format!(
                "Invalid talent_level {} for card_id {}",
                trainee.talent_level, trainee.card_id
            )));
        }

        if let Some(rarity) = trainee.rarity.filter(|stars| !(1..=5).contains(stars)) {
            return Err(AppError::BadRequest(format!(
                "Invalid rarity {rarity} for card_id {}",
                trainee.card_id
            )));
        }

        if let Some(hints) = &trainee.hint_levels {
            validateTraineeHints(trainee.card_id, hints)?;
        }

        if !seen.insert(trainee.card_id) {
            return Err(AppError::BadRequest(format!(
                "Duplicate card_id {} in upload",
                trainee.card_id
            )));
        }
    }
    Ok(())
}

pub async fn ingestTrainees(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: TraineesIngestRequest,
) -> Result<CompanionIngestResponse> {
    validateTraineesRequest(&req)?;
    let region = normalizeRegion(&req.region)?;

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::Trainees).await? {
        return Ok(skippedResponse("trainees"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    // Older clients omit upgrades. An explicit empty hint list is a confirmed observation.
    let res = sqlx::query(
        r#"
        INSERT INTO trainer_trainees AS saved (
            account_id, region, card_id, talent_level, rarity, hint_levels, updated_at
        )
        SELECT $1, $2, card_id, talent_level, rarity, hint_levels, NOW()
        FROM jsonb_to_recordset($3::jsonb) AS trainee(
            card_id int, talent_level smallint, rarity smallint, hint_levels jsonb
        )
        ON CONFLICT (account_id, region, card_id) DO UPDATE SET
            talent_level = EXCLUDED.talent_level,
            rarity = COALESCE(EXCLUDED.rarity, saved.rarity),
            hint_levels = COALESCE(EXCLUDED.hint_levels, saved.hint_levels),
            updated_at = NOW()
        WHERE saved.talent_level IS DISTINCT FROM EXCLUDED.talent_level
           OR (EXCLUDED.rarity IS NOT NULL AND saved.rarity IS DISTINCT FROM EXCLUDED.rarity)
           OR (EXCLUDED.hint_levels IS NOT NULL AND saved.hint_levels IS DISTINCT FROM EXCLUDED.hint_levels)
        "#,
    )
    .bind(&account_id)
    .bind(&region)
    .bind(sqlx::types::Json(&req.trainees))
    .execute(&mut *tx)
    .await?;
    let upserted = res.rows_affected() as i64;

    if req.replace_all {
        sqlx::query(
            r#"
            INSERT INTO trainer_inventory_sync (
                account_id, region, trainees_source, trainees_synced_at
            ) VALUES ($1, $2, $3, NOW())
            ON CONFLICT (account_id, region) DO UPDATE SET
                trainees_source = EXCLUDED.trainees_source,
                trainees_synced_at = EXCLUDED.trainees_synced_at
            "#,
        )
        .bind(&account_id)
        .bind(&region)
        .bind(req.source.asStr())
        .execute(&mut *tx)
        .await?;
    }

    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM trainer_trainees WHERE account_id = $1 AND region = $2",
    )
    .bind(&account_id)
    .bind(&region)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: upserted,
        updated: 0,
        deleted: 0,
        total,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub async fn ingestCmResult(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: CmResultIngestRequest,
) -> Result<CompanionIngestResponse> {
    if req.league.trim().is_empty() || req.league.len() > 32 {
        return Err(AppError::BadRequest("Invalid CM league".into()));
    }
    validateJsonbSize("team_json", &req.team_json, MAX_CM_TEAM_BYTES)?;

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::CmResults).await? {
        return Ok(skippedResponse("cm_results"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let recorded_at = req.recorded_at.unwrap_or_else(Utc::now);
    let res = sqlx::query(
        r#"
        INSERT INTO trainer_cm_results (
            account_id, cm_id, round_no, league, group_id,
            wins, losses, final_rank, team_json, recorded_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
        ON CONFLICT (account_id, cm_id, round_no) DO UPDATE SET
            league = EXCLUDED.league,
            group_id = EXCLUDED.group_id,
            wins = EXCLUDED.wins,
            losses = EXCLUDED.losses,
            final_rank = EXCLUDED.final_rank,
            team_json = EXCLUDED.team_json,
            recorded_at = EXCLUDED.recorded_at,
            updated_at = NOW()
        WHERE trainer_cm_results.league IS DISTINCT FROM EXCLUDED.league
           OR trainer_cm_results.group_id IS DISTINCT FROM EXCLUDED.group_id
           OR trainer_cm_results.wins IS DISTINCT FROM EXCLUDED.wins
           OR trainer_cm_results.losses IS DISTINCT FROM EXCLUDED.losses
           OR trainer_cm_results.final_rank IS DISTINCT FROM EXCLUDED.final_rank
           OR trainer_cm_results.team_json IS DISTINCT FROM EXCLUDED.team_json
        "#,
    )
    .bind(&account_id)
    .bind(req.cm_id)
    .bind(req.round_no)
    .bind(req.league.trim())
    .bind(req.group_id)
    .bind(req.wins)
    .bind(req.losses)
    .bind(req.final_rank)
    .bind(&req.team_json)
    .bind(recorded_at)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    let changed = res.rows_affected() as i64;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: changed,
        updated: 0,
        deleted: 0,
        total: 1,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub async fn ingestAchievements(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: AchievementsIngestRequest,
) -> Result<CompanionIngestResponse> {
    if req.items.is_empty() {
        return Err(AppError::BadRequest(
            "Achievement items list must not be empty".into(),
        ));
    }
    if req.items.len() > MAX_ACHIEVEMENTS_BATCH {
        return Err(AppError::BadRequest(format!(
            "Achievement batch exceeds maximum of {MAX_ACHIEVEMENTS_BATCH} items"
        )));
    }
    struct CompactAchievementRow {
        meta: serde_json::Value,
        unlocked_at: Option<DateTime<Utc>>,
    }

    let mut deduped: BTreeMap<(String, i32), CompactAchievementRow> = BTreeMap::new();
    for item in &req.items {
        if !matches!(item.kind.as_str(), "title" | "trophy" | "achievement") {
            return Err(AppError::BadRequest(format!(
                "Invalid achievement kind '{}': expected title, trophy, or achievement",
                item.kind
            )));
        }
        let compact_meta = compactAchievementMeta(&item.kind, &item.meta_json);
        validateJsonbSize("meta_json", &compact_meta, MAX_ACHIEVEMENT_META_BYTES)?;
        let key = (item.kind.clone(), item.item_id);
        match deduped.get_mut(&key) {
            Some(existing) => {
                existing.meta = compact_meta;
                if existing.unlocked_at.is_none() {
                    existing.unlocked_at = item.unlocked_at;
                }
            }
            None => {
                deduped.insert(
                    key,
                    CompactAchievementRow {
                        meta: compact_meta,
                        unlocked_at: item.unlocked_at,
                    },
                );
            }
        }
    }

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::Achievements).await? {
        return Ok(skippedResponse("achievements"));
    }

    let mut kinds = Vec::with_capacity(deduped.len());
    let mut item_ids = Vec::with_capacity(deduped.len());
    let mut metas = Vec::with_capacity(deduped.len());
    let mut unlocked_ats = Vec::with_capacity(deduped.len());
    for ((kind, item_id), row) in deduped {
        kinds.push(kind);
        item_ids.push(item_id);
        metas.push(row.meta);
        unlocked_ats.push(row.unlocked_at);
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let res = sqlx::query(
        r#"
        INSERT INTO trainer_achievements (
            account_id, kind, item_id, meta_json, unlocked_at, updated_at
        )
        SELECT $1, kind, item_id, meta_json, unlocked_at, NOW()
        FROM UNNEST($2::text[], $3::int4[], $4::jsonb[], $5::timestamptz[])
            AS t(kind, item_id, meta_json, unlocked_at)
        ON CONFLICT (account_id, kind, item_id) DO UPDATE SET
            meta_json = EXCLUDED.meta_json,
            unlocked_at = COALESCE(trainer_achievements.unlocked_at, EXCLUDED.unlocked_at),
            updated_at = NOW()
        WHERE trainer_achievements.meta_json IS DISTINCT FROM EXCLUDED.meta_json
           OR (trainer_achievements.unlocked_at IS NULL AND EXCLUDED.unlocked_at IS NOT NULL)
        "#,
    )
    .bind(&account_id)
    .bind(&kinds)
    .bind(&item_ids)
    .bind(&metas)
    .bind(&unlocked_ats)
    .execute(&mut *tx)
    .await?;
    let changed = res.rows_affected() as i64;

    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM trainer_achievements WHERE account_id = $1",
    )
    .bind(&account_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: changed,
        updated: 0,
        deleted: 0,
        total,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub async fn ingestGachaPulls(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: GachaPullsIngestRequest,
) -> Result<CompanionIngestResponse> {
    if req.pulls.is_empty() {
        return Err(AppError::BadRequest(
            "Gacha pulls list must not be empty".into(),
        ));
    }
    if req.pulls.len() > MAX_GACHA_PULLS_BATCH {
        return Err(AppError::BadRequest(format!(
            "Gacha pull batch exceeds maximum of {MAX_GACHA_PULLS_BATCH} items"
        )));
    }
    let mut seen_uids = HashSet::with_capacity(req.pulls.len());
    let mut pull_uids = Vec::with_capacity(req.pulls.len());
    let mut banner_ids = Vec::with_capacity(req.pulls.len());
    let mut gacha_types = Vec::with_capacity(req.pulls.len());
    let mut rarities = Vec::with_capacity(req.pulls.len());
    let mut item_ids = Vec::with_capacity(req.pulls.len());
    let mut is_pickups = Vec::with_capacity(req.pulls.len());
    let mut is_frees = Vec::with_capacity(req.pulls.len());
    let mut pity_counts = Vec::with_capacity(req.pulls.len());
    let mut pulled_ats = Vec::with_capacity(req.pulls.len());
    let now = Utc::now();

    for pull in &req.pulls {
        let uid = pull.pull_uid.trim();
        if uid.is_empty() || uid.len() > 128 {
            return Err(AppError::BadRequest("Invalid pull_uid".into()));
        }
        if !seen_uids.insert(uid.to_string()) {
            continue;
        }
        pull_uids.push(uid.to_string());
        banner_ids.push(pull.banner_id);
        gacha_types.push(pull.gacha_type.clone());
        rarities.push(pull.rarity);
        item_ids.push(pull.item_id);
        is_pickups.push(pull.is_pickup);
        is_frees.push(pull.is_free);
        pity_counts.push(pull.pity_count);
        pulled_ats.push(pull.pulled_at.unwrap_or(now));
    }

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::GachaPulls).await? {
        return Ok(skippedResponse("gacha_pulls"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let res = sqlx::query(
        r#"
        INSERT INTO trainer_gacha_pulls (
            account_id, pull_uid, banner_id, gacha_type, rarity, item_id,
            is_pickup, is_free, pity_count, pulled_at
        )
        SELECT $1, pull_uid, banner_id, gacha_type, rarity, item_id,
               is_pickup, is_free, pity_count, pulled_at
        FROM UNNEST(
            $2::text[], $3::int4[], $4::text[], $5::int2[], $6::int4[],
            $7::bool[], $8::bool[], $9::int4[], $10::timestamptz[]
        ) AS t(
            pull_uid, banner_id, gacha_type, rarity, item_id,
            is_pickup, is_free, pity_count, pulled_at
        )
        ON CONFLICT (account_id, pull_uid) DO NOTHING
        "#,
    )
    .bind(&account_id)
    .bind(&pull_uids)
    .bind(&banner_ids)
    .bind(&gacha_types)
    .bind(&rarities)
    .bind(&item_ids)
    .bind(&is_pickups)
    .bind(&is_frees)
    .bind(&pity_counts)
    .bind(&pulled_ats)
    .execute(&mut *tx)
    .await?;
    let inserted = res.rows_affected() as i64;

    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM trainer_gacha_pulls WHERE account_id = $1",
    )
    .bind(&account_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted,
        updated: 0,
        deleted: 0,
        total,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub fn runFolderPrefix(
    account_id: &str,
    run_mode: RunMode,
    month_bucket: &str,
    run_id: Uuid,
) -> String {
    let mode_dir = match run_mode {
        RunMode::Manual => "manual",
        RunMode::Independent => "independent",
    };
    format!("u/{account_id}/runs/{mode_dir}/{month_bucket}/{run_id}")
}

pub fn runMetaKey(prefix: &str) -> String {
    format!("{}/run.json.gz", prefix.trim_end_matches('/'))
}

pub fn runTurnsPrefix(prefix: &str) -> String {
    format!("{}/turns/", prefix.trim_end_matches('/'))
}

pub fn runTurnKey(turns_prefix: &str, turn: i32) -> String {
    format!("{}{turn:03}.json.gz", turns_prefix)
}

fn normalizeRunStatus(raw: Option<&str>) -> Result<String> {
    let val = raw
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "completed".to_string());
    match val.as_str() {
        "in_progress" | "completed" | "abandoned" => Ok(val),
        _ => Err(AppError::BadRequest(
            "status must be one of: in_progress, completed, abandoned".into(),
        )),
    }
}

pub fn validateTrainingRunPayload(
    req: &TrainingRunIngestRequest,
    existing_has_turn_log: bool,
) -> Result<()> {
    match req.run_mode {
        RunMode::Manual => match &req.turn_log {
            Some(v) if !v.is_null() => Ok(()),
            _ if existing_has_turn_log => Ok(()),
            _ => Err(AppError::BadRequest(
                "manual training runs require turn_log or previously uploaded turns".into(),
            )),
        },
        RunMode::Independent => {
            if matches!(&req.turn_log, Some(v) if !v.is_null()) {
                return Err(AppError::BadRequest(
                    "independent runs must not include turn_log data".into(),
                ));
            }
            Ok(())
        }
    }
}

pub fn extractTurnItemsFromTurnLog(turn_log: &serde_json::Value) -> Vec<TrainingTurnInput> {
    let items: Option<&Vec<serde_json::Value>> = if let Some(arr) = turn_log.as_array() {
        Some(arr)
    } else if let Some(arr) = turn_log.get("turns").and_then(|v| v.as_array()) {
        Some(arr)
    } else {
        None
    };

    if let Some(arr) = items {
        let mut out = Vec::with_capacity(arr.len());
        for (idx, item) in arr.iter().enumerate() {
            let parsed_turn = item
                .get("turn")
                .and_then(|v| v.as_i64())
                .and_then(|n| i32::try_from(n).ok())
                .filter(|&n| (1..=999).contains(&n));
            let turn_num = parsed_turn.unwrap_or_else(|| ((idx + 1).min(999)) as i32);
            let capture_id = item
                .get("capture_id")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let captured_at = item
                .get("captured_at")
                .and_then(|v| v.as_str())
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc));
            out.push(TrainingTurnInput {
                turn: turn_num,
                capture_id,
                captured_at,
                payload: item.clone(),
            });
        }
        return out;
    }

    if turn_log.is_null() {
        return Vec::new();
    }

    vec![TrainingTurnInput {
        turn: 1,
        capture_id: None,
        captured_at: None,
        payload: turn_log.clone(),
    }]
}

async fn uploadGzipJson(client: &R2Client, key: &str, value: &serde_json::Value) -> Result<i64> {
    let json_bytes = serde_json::to_vec(value)
        .map_err(|e| AppError::Internal(format!("Failed to serialize R2 JSON: {e}")))?;
    let gz_bytes = gzipBytes(&json_bytes)
        .map_err(|e| AppError::Internal(format!("Failed to gzip R2 JSON: {e}")))?;
    let size = gz_bytes.len() as i64;
    client
        .putObject(
            client.runsBucket(),
            key,
            gz_bytes,
            "application/json",
            Some("gzip"),
        )
        .await
        .map_err(|e| {
            tracing::error!("R2 putObject failed for {key}: {e:?}");
            AppError::ServiceUnavailable(format!("R2 upload failed: {e}"))
        })?;
    Ok(size)
}

#[derive(sqlx::FromRow)]
struct ExistingTrainingRunState {
    run_mode: String,
    has_turn_log: bool,
    turn_count: i32,
    last_turn: Option<i32>,
    r2_key: Option<String>,
    r2_prefix: Option<String>,
    r2_turns_prefix: Option<String>,
    r2_size_bytes: Option<i64>,
    rollup_counted: bool,
}

async fn fetchExistingRunState(
    db: &PgPool,
    account_id: &str,
    run_id: Uuid,
) -> Result<Option<ExistingTrainingRunState>> {
    let row = sqlx::query_as::<_, ExistingTrainingRunState>(
        r#"
        SELECT run_mode, has_turn_log, turn_count, last_turn,
               r2_key, r2_prefix, r2_turns_prefix, r2_size_bytes, rollup_counted
        FROM training_runs
        WHERE account_id = $1 AND run_id = $2
        "#,
    )
    .bind(account_id)
    .bind(run_id)
    .fetch_optional(db)
    .await?;
    Ok(row)
}

async fn incrementRunRollup(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    scenario_id: i32,
    run_mode_str: &str,
    rank_score: Option<i64>,
    luck_score: Option<f64>,
    sparks_3star_count: i64,
    completed_at: DateTime<Utc>,
) -> Result<()> {
    let rank_val = rank_score.unwrap_or(0).max(0);
    let luck_add = luck_score.unwrap_or(0.0);
    let luck_inc = if luck_score.is_some() { 1i64 } else { 0i64 };
    let sparks_3star = sparks_3star_count.max(0);

    sqlx::query(
        r#"
        INSERT INTO trainer_run_analytics_rollup (
            account_id, scenario_id, run_mode, run_count, best_rank_score,
            rank_score_sum, total_sparks_3star, luck_score_sum, luck_score_count,
            last_run_at, updated_at
        ) VALUES (
            $1, $2, $3, 1, $4,
            $4, $5, $6, $7,
            $8, NOW()
        )
        ON CONFLICT (account_id, scenario_id, run_mode) DO UPDATE SET
            run_count = trainer_run_analytics_rollup.run_count + 1,
            best_rank_score = GREATEST(trainer_run_analytics_rollup.best_rank_score, EXCLUDED.best_rank_score),
            rank_score_sum = trainer_run_analytics_rollup.rank_score_sum + EXCLUDED.rank_score_sum,
            total_sparks_3star = trainer_run_analytics_rollup.total_sparks_3star + EXCLUDED.total_sparks_3star,
            luck_score_sum = trainer_run_analytics_rollup.luck_score_sum + EXCLUDED.luck_score_sum,
            luck_score_count = trainer_run_analytics_rollup.luck_score_count + EXCLUDED.luck_score_count,
            last_run_at = GREATEST(trainer_run_analytics_rollup.last_run_at, EXCLUDED.last_run_at),
            updated_at = NOW()
        "#,
    )
    .bind(account_id)
    .bind(scenario_id)
    .bind(run_mode_str)
    .bind(rank_val)
    .bind(sparks_3star)
    .bind(luck_add)
    .bind(luck_inc)
    .bind(completed_at)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

pub async fn ingestTrainingRunTurns(
    db: &PgPool,
    r2: Option<&R2Client>,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: TrainingRunTurnsIngestRequest,
) -> Result<CompanionIngestResponse> {
    if req.run_mode == RunMode::Independent {
        return Err(AppError::BadRequest(
            "independent runs cannot store turn logs".into(),
        ));
    }

    let region = normalizeRegion(&req.region)?;
    let mut turns = req.turns;
    if let (Some(turn), Some(payload)) = (req.turn, req.payload) {
        turns.push(TrainingTurnInput {
            turn,
            capture_id: req.capture_id,
            captured_at: req.captured_at,
            payload,
        });
    }

    if turns.is_empty() {
        return Err(AppError::BadRequest(
            "At least one turn entry is required".into(),
        ));
    }
    if turns.len() > MAX_TURNS_BATCH {
        return Err(AppError::BadRequest(format!(
            "Turn batch exceeds maximum of {MAX_TURNS_BATCH} turns"
        )));
    }
    for entry in &turns {
        if !(1..=999).contains(&entry.turn) {
            return Err(AppError::BadRequest(format!(
                "turn must be between 1 and 999 (got {})",
                entry.turn
            )));
        }
        if entry.payload.is_null() {
            return Err(AppError::BadRequest(format!(
                "turn {} payload must not be null",
                entry.turn
            )));
        }
    }

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::TrainingRuns).await? {
        return Ok(skippedResponse("training_runs"));
    }

    let client = r2.ok_or_else(|| {
        AppError::ServiceUnavailable("R2 storage is not configured for manual run turns".into())
    })?;

    let existing = fetchExistingRunState(db, &account_id, req.run_id).await?;
    if let Some(ref ex) = existing {
        if ex.run_mode == "independent" {
            return Err(AppError::BadRequest(
                "independent runs cannot store turn logs".into(),
            ));
        }
    }

    let now = Utc::now();
    let started_at = req.started_at.unwrap_or(now);
    let month_bucket = started_at.format("%Y-%m").to_string();
    let is_new_row = existing.is_none();

    let prefix = existing
        .as_ref()
        .and_then(|e| e.r2_prefix.clone())
        .unwrap_or_else(|| {
            runFolderPrefix(&account_id, RunMode::Manual, &month_bucket, req.run_id)
        });
    let turns_prefix = existing
        .as_ref()
        .and_then(|e| e.r2_turns_prefix.clone())
        .unwrap_or_else(|| runTurnsPrefix(&prefix));
    let existing_meta_key = existing.as_ref().and_then(|e| e.r2_key.clone());

    let mut uploaded_keys = Vec::with_capacity(turns.len());
    let mut batch_bytes = 0i64;
    let mut max_turn = 0i32;

    for entry in &turns {
        max_turn = max_turn.max(entry.turn);
        let key = runTurnKey(&turns_prefix, entry.turn);
        let turn_doc = serde_json::json!({
            "v": 2,
            "run_id": req.run_id,
            "account_id": account_id,
            "region": region,
            "scenario_id": req.scenario_id,
            "card_id": req.card_id,
            "turn": entry.turn,
            "capture_id": entry.capture_id,
            "captured_at": entry.captured_at.unwrap_or(now),
            "payload": entry.payload,
        });
        match uploadGzipJson(client, &key, &turn_doc).await {
            Ok(size) => {
                batch_bytes += size;
                uploaded_keys.push(key);
            }
            Err(err) => {
                for k in uploaded_keys {
                    let _ = client.deleteObject(client.runsBucket(), &k).await;
                }
                return Err(err);
            }
        }
    }

    let prev_turn_count = existing.as_ref().map(|e| e.turn_count).unwrap_or(0);
    let prev_last_turn = existing.as_ref().and_then(|e| e.last_turn).unwrap_or(0);
    let new_last_turn = prev_last_turn.max(max_turn);
    let new_turn_count = prev_turn_count.max(turns.len() as i32).max(new_last_turn);

    let final_stats = req.final_stats.unwrap_or_else(|| serde_json::json!({}));
    let deck = req.deck.unwrap_or_else(|| serde_json::json!([]));
    let summary_metrics = req.summary_metrics.unwrap_or_else(|| serde_json::json!({}));

    validateJsonbSize("final_stats", &final_stats, MAX_RUN_FINAL_STATS_BYTES)?;
    validateJsonbSize("deck", &deck, MAX_RUN_DECK_BYTES)?;
    validateJsonbSize(
        "summary_metrics",
        &summary_metrics,
        MAX_RUN_SUMMARY_METRICS_BYTES,
    )?;

    let db_result: Result<()> = async {
        let mut tx = db.begin().await?;
        lockAccountIngest(&mut tx, &account_id).await?;

        sqlx::query(
            r#"
            INSERT INTO training_runs (
                run_id, account_id, card_id, scenario_id, region,
                run_mode, status, has_turn_log, turn_count, last_turn,
                r2_key, r2_prefix, r2_turns_prefix, r2_size_bytes,
                final_stats, deck, summary_metrics,
                visibility, share_scope, redact_trainer, rollup_counted, started_at
            ) VALUES (
                $1, $2, $3, $4, $5,
                'manual', 'in_progress', TRUE, $6, $7,
                $8, $9, $10, $11,
                $12, $13, $14,
                'private', 'summary_only', FALSE, FALSE, $15
            )
            ON CONFLICT (run_id) DO UPDATE SET
                card_id = COALESCE(EXCLUDED.card_id, training_runs.card_id),
                region = EXCLUDED.region,
                status = CASE
                    WHEN training_runs.status = 'completed' THEN 'completed'
                    ELSE 'in_progress'
                END,
                has_turn_log = TRUE,
                turn_count = GREATEST(training_runs.turn_count, EXCLUDED.turn_count),
                last_turn = GREATEST(COALESCE(training_runs.last_turn, 0), EXCLUDED.last_turn),
                r2_key = training_runs.r2_key,
                r2_prefix = COALESCE(training_runs.r2_prefix, EXCLUDED.r2_prefix),
                r2_turns_prefix = COALESCE(training_runs.r2_turns_prefix, EXCLUDED.r2_turns_prefix),
                r2_size_bytes = COALESCE(training_runs.r2_size_bytes, 0) + COALESCE(EXCLUDED.r2_size_bytes, 0),
                final_stats = CASE
                    WHEN EXCLUDED.final_stats <> '{}'::jsonb THEN EXCLUDED.final_stats
                    ELSE training_runs.final_stats
                END,
                deck = CASE
                    WHEN jsonb_array_length(EXCLUDED.deck) > 0 THEN EXCLUDED.deck
                    ELSE training_runs.deck
                END,
                summary_metrics = CASE
                    WHEN EXCLUDED.summary_metrics <> '{}'::jsonb THEN EXCLUDED.summary_metrics
                    ELSE training_runs.summary_metrics
                END,
                updated_at = NOW()
            "#,
        )
        .bind(req.run_id)
        .bind(&account_id)
        .bind(req.card_id)
        .bind(req.scenario_id)
        .bind(&region)
        .bind(new_turn_count)
        .bind(new_last_turn)
        .bind(Option::<String>::None)
        .bind(&prefix)
        .bind(&turns_prefix)
        .bind(batch_bytes)
        .bind(&final_stats)
        .bind(&deck)
        .bind(&summary_metrics)
        .bind(started_at)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }
    .await;

    if let Err(err) = db_result {
        if is_new_row {
            for k in uploaded_keys {
                let _ = client.deleteObject(client.runsBucket(), &k).await;
            }
        }
        return Err(err);
    }

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: turns.len() as i64,
        updated: i64::from(!is_new_row),
        deleted: 0,
        total: i64::from(new_turn_count),
        id: Some(req.run_id),
        r2_key: existing_meta_key,
        r2_prefix: Some(prefix),
        r2_turns_prefix: Some(turns_prefix),
    })
}

pub async fn ingestTrainingRun(
    db: &PgPool,
    r2: Option<&R2Client>,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: TrainingRunIngestRequest,
) -> Result<CompanionIngestResponse> {
    let region = normalizeRegion(&req.region)?;
    let status = normalizeRunStatus(req.status.as_deref())?;
    validateJsonbSize("final_stats", &req.final_stats, MAX_RUN_FINAL_STATS_BYTES)?;
    validateJsonbSize("deck", &req.deck, MAX_RUN_DECK_BYTES)?;
    validateJsonbSize("parents", &req.parents, MAX_RUN_PARENTS_BYTES)?;
    validateJsonbSize("sparks", &req.sparks, MAX_RUN_SPARKS_BYTES)?;
    validateJsonbSize(
        "summary_metrics",
        &req.summary_metrics,
        MAX_RUN_SUMMARY_METRICS_BYTES,
    )?;
    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::TrainingRuns).await? {
        return Ok(skippedResponse("training_runs"));
    }

    let run_id = req.run_id.unwrap_or_else(Uuid::new_v4);
    let existing = fetchExistingRunState(db, &account_id, run_id).await?;
    let req_mode_str = match req.run_mode {
        RunMode::Manual => "manual",
        RunMode::Independent => "independent",
    };

    if let Some(ref ex) = existing {
        if ex.run_mode != req_mode_str {
            return Err(AppError::BadRequest(format!(
                "run_id {run_id} already exists with run_mode '{}' and cannot change to '{req_mode_str}'",
                ex.run_mode
            )));
        }
    }

    let existing_has_turn_log = existing.as_ref().is_some_and(|e| e.has_turn_log);
    validateTrainingRunPayload(&req, existing_has_turn_log)?;

    let now = Utc::now();
    let completed_at = req.completed_at.unwrap_or(now);
    let folder_ts = req.started_at.unwrap_or(completed_at);
    let month_bucket = folder_ts.format("%Y-%m").to_string();

    let (has_turn_log, turn_count, last_turn, r2_key, r2_prefix, r2_turns_prefix, r2_size_bytes) =
        match req.run_mode {
            RunMode::Manual => {
                let client = r2.ok_or_else(|| {
                    AppError::ServiceUnavailable(
                        "R2 storage is not configured for manual run logs".into(),
                    )
                })?;

                let prefix = existing
                    .as_ref()
                    .and_then(|e| e.r2_prefix.clone())
                    .unwrap_or_else(|| {
                        runFolderPrefix(&account_id, RunMode::Manual, &month_bucket, run_id)
                    });
                let turns_prefix = existing
                    .as_ref()
                    .and_then(|e| e.r2_turns_prefix.clone())
                    .unwrap_or_else(|| runTurnsPrefix(&prefix));
                let meta_key = runMetaKey(&prefix);

                let mut total_size = existing.as_ref().and_then(|e| e.r2_size_bytes).unwrap_or(0);
                let mut uploaded_turn_keys = Vec::new();
                let mut extracted_count = 0i32;
                let mut max_extracted_turn = 0i32;

                if let Some(turn_log) = req.turn_log.as_ref().filter(|v| !v.is_null()) {
                    let turns = extractTurnItemsFromTurnLog(turn_log);
                    extracted_count = turns.len() as i32;
                    for entry in &turns {
                        max_extracted_turn = max_extracted_turn.max(entry.turn);
                        let key = runTurnKey(&turns_prefix, entry.turn);
                        let turn_doc = serde_json::json!({
                            "v": 2,
                            "run_id": run_id,
                            "account_id": account_id,
                            "region": region,
                            "scenario_id": req.scenario_id,
                            "card_id": req.card_id,
                            "turn": entry.turn,
                            "capture_id": entry.capture_id,
                            "captured_at": entry.captured_at.unwrap_or(completed_at),
                            "payload": entry.payload,
                        });
                        match uploadGzipJson(client, &key, &turn_doc).await {
                            Ok(size) => {
                                total_size += size;
                                uploaded_turn_keys.push(key);
                            }
                            Err(err) => {
                                for k in uploaded_turn_keys {
                                    let _ = client.deleteObject(client.runsBucket(), &k).await;
                                }
                                return Err(err);
                            }
                        }
                    }
                }

                let final_last_turn = [
                    existing.as_ref().and_then(|e| e.last_turn).unwrap_or(0),
                    req.last_turn.unwrap_or(0),
                    max_extracted_turn,
                ]
                .into_iter()
                .max()
                .unwrap_or(0);
                let final_turn_count = [
                    existing.as_ref().map(|e| e.turn_count).unwrap_or(0),
                    req.turn_count.unwrap_or(0),
                    extracted_count,
                    final_last_turn,
                ]
                .into_iter()
                .max()
                .unwrap_or(0);

                let meta_doc = serde_json::json!({
                    "v": 2,
                    "run_id": run_id,
                    "account_id": account_id,
                    "region": region,
                    "scenario_id": req.scenario_id,
                    "card_id": req.card_id,
                    "trained_chara_id": req.trained_chara_id,
                    "run_mode": "manual",
                    "status": status,
                    "turn_count": final_turn_count,
                    "last_turn": final_last_turn,
                    "rank_score": req.rank_score,
                    "luck_score": req.luck_score,
                    "final_stats": req.final_stats,
                    "deck": req.deck,
                    "parents": req.parents,
                    "sparks": req.sparks,
                    "summary_metrics": req.summary_metrics,
                    "started_at": req.started_at,
                    "completed_at": completed_at,
                });
                let meta_size = match uploadGzipJson(client, &meta_key, &meta_doc).await {
                    Ok(size) => size,
                    Err(err) => {
                        if existing.is_none() {
                            for k in uploaded_turn_keys {
                                let _ = client.deleteObject(client.runsBucket(), &k).await;
                            }
                        }
                        return Err(err);
                    }
                };
                total_size += meta_size;

                (
                    true,
                    final_turn_count,
                    (final_last_turn > 0).then_some(final_last_turn),
                    Some(meta_key),
                    Some(prefix),
                    Some(turns_prefix),
                    Some(total_size),
                )
            }
            RunMode::Independent => {
                let prefix = existing
                    .as_ref()
                    .and_then(|e| e.r2_prefix.clone())
                    .unwrap_or_else(|| {
                        runFolderPrefix(&account_id, RunMode::Independent, &month_bucket, run_id)
                    });
                let meta_key = runMetaKey(&prefix);
                let mut uploaded_size = existing.as_ref().and_then(|e| e.r2_size_bytes);
                let mut stored_key = existing.as_ref().and_then(|e| e.r2_key.clone());

                if let Some(client) = r2 {
                    let meta_doc = serde_json::json!({
                        "v": 2,
                        "run_id": run_id,
                        "account_id": account_id,
                        "region": region,
                        "scenario_id": req.scenario_id,
                        "card_id": req.card_id,
                        "trained_chara_id": req.trained_chara_id,
                        "run_mode": "independent",
                        "status": status,
                        "rank_score": req.rank_score,
                        "luck_score": req.luck_score,
                        "final_stats": req.final_stats,
                        "deck": req.deck,
                        "parents": req.parents,
                        "sparks": req.sparks,
                        "summary_metrics": req.summary_metrics,
                        "started_at": req.started_at,
                        "completed_at": completed_at,
                    });
                    let meta_size = uploadGzipJson(client, &meta_key, &meta_doc).await?;
                    uploaded_size = Some(meta_size);
                    stored_key = Some(meta_key);
                }

                (
                    false,
                    0,
                    None,
                    stored_key,
                    Some(prefix),
                    None,
                    uploaded_size,
                )
            }
        };

    let was_counted = existing.as_ref().is_some_and(|e| e.rollup_counted);
    let should_count_rollup = !was_counted && status == "completed";
    let next_rollup_counted = was_counted || should_count_rollup;
    let is_new_row = existing.is_none();

    let db_result: Result<()> = async {
        let mut tx = db.begin().await?;
        lockAccountIngest(&mut tx, &account_id).await?;

        sqlx::query(
            r#"
            INSERT INTO training_runs (
                run_id, account_id, trained_chara_id, card_id, scenario_id, region,
                run_mode, status, has_turn_log, turn_count, last_turn,
                r2_key, r2_prefix, r2_turns_prefix, r2_size_bytes,
                rank_score, luck_score, final_stats, deck, parents, sparks, summary_metrics,
                visibility, share_scope, redact_trainer, rollup_counted, started_at, completed_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9, $10, $11,
                $12, $13, $14, $15,
                $16, $17, $18, $19, $20, $21, $22,
                'private', 'summary_only', FALSE, $23, $24, $25
            )
            ON CONFLICT (run_id) DO UPDATE SET
                trained_chara_id = COALESCE(EXCLUDED.trained_chara_id, training_runs.trained_chara_id),
                card_id = COALESCE(EXCLUDED.card_id, training_runs.card_id),
                region = EXCLUDED.region,
                status = EXCLUDED.status,
                has_turn_log = training_runs.has_turn_log OR EXCLUDED.has_turn_log,
                turn_count = GREATEST(training_runs.turn_count, EXCLUDED.turn_count),
                last_turn = GREATEST(COALESCE(training_runs.last_turn, 0), COALESCE(EXCLUDED.last_turn, 0)),
                r2_key = COALESCE(EXCLUDED.r2_key, training_runs.r2_key),
                r2_prefix = COALESCE(training_runs.r2_prefix, EXCLUDED.r2_prefix),
                r2_turns_prefix = COALESCE(training_runs.r2_turns_prefix, EXCLUDED.r2_turns_prefix),
                r2_size_bytes = COALESCE(EXCLUDED.r2_size_bytes, training_runs.r2_size_bytes),
                rank_score = COALESCE(EXCLUDED.rank_score, training_runs.rank_score),
                luck_score = COALESCE(EXCLUDED.luck_score, training_runs.luck_score),
                final_stats = CASE
                    WHEN EXCLUDED.final_stats <> '{}'::jsonb THEN EXCLUDED.final_stats
                    ELSE training_runs.final_stats
                END,
                deck = CASE
                    WHEN jsonb_array_length(EXCLUDED.deck) > 0 THEN EXCLUDED.deck
                    ELSE training_runs.deck
                END,
                parents = CASE
                    WHEN jsonb_array_length(EXCLUDED.parents) > 0 THEN EXCLUDED.parents
                    ELSE training_runs.parents
                END,
                sparks = CASE
                    WHEN EXCLUDED.sparks <> '{}'::jsonb THEN EXCLUDED.sparks
                    ELSE training_runs.sparks
                END,
                summary_metrics = CASE
                    WHEN EXCLUDED.summary_metrics <> '{}'::jsonb THEN EXCLUDED.summary_metrics
                    ELSE training_runs.summary_metrics
                END,
                rollup_counted = training_runs.rollup_counted OR EXCLUDED.rollup_counted,
                started_at = COALESCE(training_runs.started_at, EXCLUDED.started_at),
                completed_at = EXCLUDED.completed_at,
                updated_at = NOW()
            "#,
        )
        .bind(run_id)
        .bind(&account_id)
        .bind(req.trained_chara_id)
        .bind(req.card_id)
        .bind(req.scenario_id)
        .bind(&region)
        .bind(req_mode_str)
        .bind(&status)
        .bind(has_turn_log)
        .bind(turn_count)
        .bind(last_turn)
        .bind(&r2_key)
        .bind(&r2_prefix)
        .bind(&r2_turns_prefix)
        .bind(r2_size_bytes)
        .bind(req.rank_score)
        .bind(req.luck_score)
        .bind(&req.final_stats)
        .bind(&req.deck)
        .bind(&req.parents)
        .bind(&req.sparks)
        .bind(&req.summary_metrics)
        .bind(next_rollup_counted)
        .bind(req.started_at)
        .bind(completed_at)
        .execute(&mut *tx)
        .await?;

        if should_count_rollup {
            incrementRunRollup(
                &mut tx,
                &account_id,
                req.scenario_id,
                req_mode_str,
                req.rank_score,
                req.luck_score,
                req.sparks_3star_count,
                completed_at,
            )
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }
    .await;

    if let Err(err) = db_result {
        if is_new_row {
            if let (Some(client), Some(key)) = (r2, r2_key.as_deref()) {
                let _ = client.deleteObject(client.runsBucket(), key).await;
            }
        }
        return Err(err);
    }

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: i64::from(is_new_row),
        updated: i64::from(!is_new_row),
        deleted: 0,
        total: 1,
        id: Some(run_id),
        r2_key,
        r2_prefix,
        r2_turns_prefix,
    })
}

pub async fn ingestRaceReplay(
    db: &PgPool,
    r2: Option<&R2Client>,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: RaceReplayIngestRequest,
) -> Result<CompanionIngestResponse> {
    if req.replay_payload.is_null() {
        return Err(AppError::BadRequest(
            "replay_payload must not be null".into(),
        ));
    }
    validateJsonbSize("summary", &req.summary, MAX_REPLAY_SUMMARY_BYTES)?;

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::Replays).await? {
        return Ok(skippedResponse("replays"));
    }

    let client = r2.ok_or_else(|| {
        AppError::ServiceUnavailable("R2 storage is not configured for race replays".into())
    })?;

    let replay_id = req.replay_id.unwrap_or_else(Uuid::new_v4);
    let recorded_at = req.recorded_at.unwrap_or_else(Utc::now);
    let month_bucket = recorded_at.format("%Y-%m");
    let r2_key = format!("u/{account_id}/{month_bucket}/{replay_id}.json.gz");

    let json_bytes = serde_json::to_vec(&req.replay_payload)
        .map_err(|e| AppError::Internal(format!("Failed to serialize replay: {e}")))?;
    let gz_bytes = gzipBytes(&json_bytes)
        .map_err(|e| AppError::Internal(format!("Failed to gzip replay: {e}")))?;
    let size = gz_bytes.len() as i64;

    client
        .putObject(
            client.replaysBucket(),
            &r2_key,
            gz_bytes,
            "application/json",
            Some("gzip"),
        )
        .await
        .map_err(|e| {
            tracing::error!("R2 putObject failed for {r2_key}: {e:?}");
            AppError::ServiceUnavailable(format!("R2 upload failed: {e}"))
        })?;

    let db_result: Result<()> = async {
        let mut tx = db.begin().await?;
        lockAccountIngest(&mut tx, &account_id).await?;

        sqlx::query(
            r#"
            INSERT INTO race_replays (
                replay_id, account_id, race_kind, race_id, cm_id,
                r2_key, r2_size_bytes, summary, visibility, redact_trainer, recorded_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'private', FALSE, $9)
            "#,
        )
        .bind(replay_id)
        .bind(&account_id)
        .bind(&req.race_kind)
        .bind(req.race_id)
        .bind(req.cm_id)
        .bind(&r2_key)
        .bind(size)
        .bind(&req.summary)
        .bind(recorded_at)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }
    .await;

    if let Err(err) = db_result {
        let _ = client.deleteObject(client.replaysBucket(), &r2_key).await;
        return Err(err);
    }

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: 1,
        updated: 0,
        deleted: 0,
        total: 1,
        id: Some(replay_id),
        r2_key: Some(r2_key),
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub async fn getHeartbeat(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
) -> Result<HeartbeatResponse> {
    let account_id = resolveAccountId(db, user_id, requested_account).await?;

    #[derive(sqlx::FromRow)]
    struct PrefsRow {
        account_id: String,
        sync_support_roster: bool,
        sync_cm_results: bool,
        sync_achievements: bool,
        sync_gacha_pulls: bool,
        sync_training_runs: bool,
        sync_replays: bool,
        sync_profile_live: bool,
        sync_loh_results: bool,
        sync_events: bool,
        sync_trainees: bool,
        allow_anon_aggregates: bool,
        updated_at: chrono::DateTime<Utc>,
    }

    let row = sqlx::query_as::<_, PrefsRow>(
        r#"
        SELECT account_id, sync_support_roster, sync_cm_results, sync_achievements,
               sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
               sync_loh_results, sync_events, sync_trainees, allow_anon_aggregates, updated_at
        FROM companion_sync_prefs
        WHERE account_id = $1
        "#,
    )
    .bind(&account_id)
    .fetch_optional(db)
    .await?;

    let prefs = match row {
        Some(r) => CompanionSyncPrefs {
            account_id: r.account_id,
            sync_support_roster: r.sync_support_roster,
            sync_cm_results: r.sync_cm_results,
            sync_achievements: r.sync_achievements,
            sync_gacha_pulls: r.sync_gacha_pulls,
            sync_training_runs: r.sync_training_runs,
            sync_replays: r.sync_replays,
            sync_profile_live: r.sync_profile_live,
            sync_loh_results: r.sync_loh_results,
            sync_events: r.sync_events,
            sync_trainees: r.sync_trainees,
            allow_anon_aggregates: r.allow_anon_aggregates,
            updated_at: r.updated_at,
        },
        None => CompanionSyncPrefs {
            account_id: account_id.clone(),
            sync_support_roster: true,
            sync_cm_results: true,
            sync_achievements: true,
            sync_gacha_pulls: true,
            sync_training_runs: true,
            sync_replays: true,
            sync_profile_live: true,
            sync_loh_results: true,
            sync_events: true,
            sync_trainees: true,
            allow_anon_aggregates: true,
            updated_at: Utc::now(),
        },
    };

    Ok(HeartbeatResponse {
        account_id,
        server_time: Utc::now(),
        prefs,
    })
}

pub(super) fn normalizeRegion(raw: &str) -> Result<String> {
    let val = raw.trim().to_ascii_lowercase();
    match val.as_str() {
        "" => Ok("global".to_string()),
        "global" | "jp" => Ok(val),
        _ => Err(AppError::BadRequest(
            "region must be 'global' or 'jp'".into(),
        )),
    }
}

fn truncateHour(ts: DateTime<Utc>) -> DateTime<Utc> {
    ts.with_minute(0)
        .and_then(|t| t.with_second(0))
        .and_then(|t| t.with_nanosecond(0))
        .unwrap_or(ts)
}

pub fn estimateTtClassPlayers(
    region: &str,
    team_class: i16,
    promotion_rank: i32,
    keep_rank: i32,
    demotion_rank: i32,
    observed_rank: Option<i32>,
) -> Option<i64> {
    let (up_pct, down_pct) = match (region, team_class) {
        (_, 1) => (100u32, 0u32),
        (_, 2) => (90, 0),
        (_, 3) => (80, 0),
        (_, 4) => (60, 15),
        ("jp", 5) => (28, 30),
        (_, 5) => (30, 30),
        ("jp", 6) => (0, 57),
        (_, 6) => (0, 60),
        _ => return None,
    };

    let mut estimates = Vec::new();
    if up_pct > 0 && promotion_rank > 0 {
        estimates.push(((promotion_rank as f64) / (up_pct as f64 / 100.0)).round() as i64);
    }
    if down_pct > 0 && keep_rank > 0 {
        let keep_pct = 100 - down_pct;
        if keep_pct > 0 {
            estimates.push(((keep_rank as f64) / (keep_pct as f64 / 100.0)).round() as i64);
        }
    }

    let floor = [
        observed_rank.unwrap_or(0),
        promotion_rank,
        keep_rank,
        demotion_rank,
    ]
    .into_iter()
    .max()
    .unwrap_or(0)
    .max(0) as i64;

    if estimates.is_empty() {
        (floor > 0).then_some(floor)
    } else {
        let avg = (estimates.iter().sum::<i64>() as f64 / estimates.len() as f64).round() as i64;
        Some(avg.max(floor))
    }
}

pub async fn ingestLohResult(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: LohResultIngestRequest,
) -> Result<CompanionIngestResponse> {
    let region = normalizeRegion(&req.region)?;
    if req.chara_stats.len() > MAX_LOH_CHARA_STATS_BATCH {
        return Err(AppError::BadRequest(format!(
            "LoH chara_stats batch exceeds maximum of {MAX_LOH_CHARA_STATS_BATCH} entries"
        )));
    }
    if req.past_results.len() > MAX_LOH_PAST_RESULTS_BATCH {
        return Err(AppError::BadRequest(format!(
            "LoH past_results batch exceeds maximum of {MAX_LOH_PAST_RESULTS_BATCH} entries"
        )));
    }
    validateJsonbSize("own_team_info", &req.own_team_info, MAX_LOH_TEAM_BYTES)?;
    validateJsonbSize("final_info", &req.final_info, MAX_LOH_FINAL_INFO_BYTES)?;

    let mut prepared_charas = Vec::with_capacity(req.chara_stats.len());
    for chara in &req.chara_stats {
        let compact_chara = compactTrainedCharaSummary(&chara.trained_chara_json);
        validateJsonbSize(
            "race_history_array",
            &chara.race_history_array,
            MAX_LOH_RACE_HISTORY_BYTES,
        )?;
        validateJsonbSize(
            "trained_chara_json",
            &compact_chara,
            MAX_LOH_TRAINED_CHARA_BYTES,
        )?;
        prepared_charas.push((chara, compact_chara));
    }

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::LohResults).await? {
        return Ok(skippedResponse("loh_results"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let main_res = sqlx::query(
        r#"
        INSERT INTO trainer_loh_results (
            account_id, heroes_id, region, stage, stage_step, league_rank,
            league_score, ranking, perfect_league_score, is_finalist,
            hero_gauge, hero_skill_id, honor_chara_id, team_name,
            own_team_json, final_info_json, updated_at
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9, $10,
            $11, $12, $13, $14,
            $15, $16, NOW()
        )
        ON CONFLICT (account_id, heroes_id) DO UPDATE SET
            region = EXCLUDED.region,
            stage = COALESCE(EXCLUDED.stage, trainer_loh_results.stage),
            stage_step = COALESCE(EXCLUDED.stage_step, trainer_loh_results.stage_step),
            league_rank = COALESCE(EXCLUDED.league_rank, trainer_loh_results.league_rank),
            league_score = GREATEST(trainer_loh_results.league_score, EXCLUDED.league_score),
            ranking = COALESCE(EXCLUDED.ranking, trainer_loh_results.ranking),
            perfect_league_score = COALESCE(EXCLUDED.perfect_league_score, trainer_loh_results.perfect_league_score),
            is_finalist = trainer_loh_results.is_finalist OR EXCLUDED.is_finalist,
            hero_gauge = COALESCE(EXCLUDED.hero_gauge, trainer_loh_results.hero_gauge),
            hero_skill_id = COALESCE(EXCLUDED.hero_skill_id, trainer_loh_results.hero_skill_id),
            honor_chara_id = COALESCE(EXCLUDED.honor_chara_id, trainer_loh_results.honor_chara_id),
            team_name = COALESCE(EXCLUDED.team_name, trainer_loh_results.team_name),
            own_team_json = EXCLUDED.own_team_json,
            final_info_json = EXCLUDED.final_info_json,
            updated_at = NOW()
        WHERE trainer_loh_results.region IS DISTINCT FROM EXCLUDED.region
           OR trainer_loh_results.stage IS DISTINCT FROM COALESCE(EXCLUDED.stage, trainer_loh_results.stage)
           OR trainer_loh_results.stage_step IS DISTINCT FROM COALESCE(EXCLUDED.stage_step, trainer_loh_results.stage_step)
           OR trainer_loh_results.league_rank IS DISTINCT FROM COALESCE(EXCLUDED.league_rank, trainer_loh_results.league_rank)
           OR EXCLUDED.league_score > trainer_loh_results.league_score
           OR trainer_loh_results.ranking IS DISTINCT FROM COALESCE(EXCLUDED.ranking, trainer_loh_results.ranking)
           OR trainer_loh_results.perfect_league_score IS DISTINCT FROM COALESCE(EXCLUDED.perfect_league_score, trainer_loh_results.perfect_league_score)
           OR (EXCLUDED.is_finalist AND NOT trainer_loh_results.is_finalist)
           OR trainer_loh_results.hero_gauge IS DISTINCT FROM COALESCE(EXCLUDED.hero_gauge, trainer_loh_results.hero_gauge)
           OR trainer_loh_results.hero_skill_id IS DISTINCT FROM COALESCE(EXCLUDED.hero_skill_id, trainer_loh_results.hero_skill_id)
           OR trainer_loh_results.honor_chara_id IS DISTINCT FROM COALESCE(EXCLUDED.honor_chara_id, trainer_loh_results.honor_chara_id)
           OR trainer_loh_results.team_name IS DISTINCT FROM COALESCE(EXCLUDED.team_name, trainer_loh_results.team_name)
           OR trainer_loh_results.own_team_json IS DISTINCT FROM EXCLUDED.own_team_json
           OR trainer_loh_results.final_info_json IS DISTINCT FROM EXCLUDED.final_info_json
        "#,
    )
    .bind(&account_id)
    .bind(req.heroes_id)
    .bind(&region)
    .bind(req.stage)
    .bind(req.stage_step)
    .bind(req.league_rank)
    .bind(req.league_score)
    .bind(req.ranking)
    .bind(req.perfect_league_score)
    .bind(req.is_finalist)
    .bind(req.hero_gauge)
    .bind(req.hero_skill_id)
    .bind(req.honor_chara_id)
    .bind(&req.team_name)
    .bind(&req.own_team_info)
    .bind(&req.final_info)
    .execute(&mut *tx)
    .await?;

    let mut written = main_res.rows_affected() as i64;
    for past in &req.past_results {
        let res = sqlx::query(
            r#"
            INSERT INTO trainer_loh_results (
                account_id, heroes_id, region, league_rank, league_score, is_finalist, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, NOW())
            ON CONFLICT (account_id, heroes_id) DO UPDATE SET
                league_rank = COALESCE(EXCLUDED.league_rank, trainer_loh_results.league_rank),
                league_score = GREATEST(trainer_loh_results.league_score, EXCLUDED.league_score),
                is_finalist = trainer_loh_results.is_finalist OR EXCLUDED.is_finalist,
                updated_at = NOW()
            WHERE trainer_loh_results.league_rank IS DISTINCT FROM COALESCE(EXCLUDED.league_rank, trainer_loh_results.league_rank)
               OR EXCLUDED.league_score > trainer_loh_results.league_score
               OR (EXCLUDED.is_finalist AND NOT trainer_loh_results.is_finalist)
            "#,
        )
        .bind(&account_id)
        .bind(past.heroes_id)
        .bind(&region)
        .bind(past.league_rank)
        .bind(past.league_score)
        .bind(past.is_finalist)
        .execute(&mut *tx)
        .await?;
        written += res.rows_affected() as i64;
    }

    for (chara, compact_chara) in &prepared_charas {
        let res = sqlx::query(
            r#"
            INSERT INTO trainer_loh_chara_stats (
                account_id, heroes_id, trained_chara_id, card_id, running_style,
                rank_count_1, rank_count_2, rank_count_3, rank_count_unplaced,
                race_history_json, trained_chara_json, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NOW())
            ON CONFLICT (account_id, heroes_id, trained_chara_id) DO UPDATE SET
                card_id = COALESCE(EXCLUDED.card_id, trainer_loh_chara_stats.card_id),
                running_style = COALESCE(EXCLUDED.running_style, trainer_loh_chara_stats.running_style),
                rank_count_1 = EXCLUDED.rank_count_1,
                rank_count_2 = EXCLUDED.rank_count_2,
                rank_count_3 = EXCLUDED.rank_count_3,
                rank_count_unplaced = EXCLUDED.rank_count_unplaced,
                race_history_json = EXCLUDED.race_history_json,
                trained_chara_json = EXCLUDED.trained_chara_json,
                updated_at = NOW()
            WHERE trainer_loh_chara_stats.card_id IS DISTINCT FROM COALESCE(EXCLUDED.card_id, trainer_loh_chara_stats.card_id)
               OR trainer_loh_chara_stats.running_style IS DISTINCT FROM COALESCE(EXCLUDED.running_style, trainer_loh_chara_stats.running_style)
               OR trainer_loh_chara_stats.rank_count_1 IS DISTINCT FROM EXCLUDED.rank_count_1
               OR trainer_loh_chara_stats.rank_count_2 IS DISTINCT FROM EXCLUDED.rank_count_2
               OR trainer_loh_chara_stats.rank_count_3 IS DISTINCT FROM EXCLUDED.rank_count_3
               OR trainer_loh_chara_stats.rank_count_unplaced IS DISTINCT FROM EXCLUDED.rank_count_unplaced
               OR trainer_loh_chara_stats.race_history_json IS DISTINCT FROM EXCLUDED.race_history_json
               OR trainer_loh_chara_stats.trained_chara_json IS DISTINCT FROM EXCLUDED.trained_chara_json
            "#,
        )
        .bind(&account_id)
        .bind(req.heroes_id)
        .bind(chara.trained_chara_id)
        .bind(chara.card_id)
        .bind(chara.running_style)
        .bind(chara.rank_count_1)
        .bind(chara.rank_count_2)
        .bind(chara.rank_count_3)
        .bind(chara.rank_count_unplaced)
        .bind(&chara.race_history_array)
        .bind(compact_chara)
        .execute(&mut *tx)
        .await?;
        written += res.rows_affected() as i64;
    }

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: written,
        updated: 0,
        deleted: 0,
        total: written,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub async fn ingestLohRankings(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: LohRankingsIngestRequest,
) -> Result<CompanionIngestResponse> {
    if req.borders.is_empty() && req.ranking_entries.is_empty() {
        return Err(AppError::BadRequest(
            "LoH rankings upload must contain borders or ranking_entries".into(),
        ));
    }
    if req.borders.len() > MAX_LOH_BORDERS_BATCH {
        return Err(AppError::BadRequest(format!(
            "LoH borders batch exceeds maximum of {MAX_LOH_BORDERS_BATCH} items"
        )));
    }
    if req.ranking_entries.len() > MAX_LOH_RANKING_ENTRIES_BATCH {
        return Err(AppError::BadRequest(format!(
            "LoH ranking_entries batch exceeds maximum of {MAX_LOH_RANKING_ENTRIES_BATCH} items"
        )));
    }
    let mut prepared_entries = Vec::with_capacity(req.ranking_entries.len());
    for entry in &req.ranking_entries {
        let compact_inspected = compactInspectedCharas(&entry.inspected_charas_json);
        validateJsonbSize(
            "team_member_array",
            &entry.team_member_array,
            MAX_LOH_TEAM_MEMBERS_BYTES,
        )?;
        validateJsonbSize("honor_data", &entry.honor_data, MAX_LOH_HONOR_DATA_BYTES)?;
        validateJsonbSize(
            "inspected_charas_json",
            &compact_inspected,
            MAX_LOH_INSPECTED_CHARAS_BYTES,
        )?;
        prepared_entries.push((entry, compact_inspected));
    }
    let region = normalizeRegion(&req.region)?;
    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::AnonAggregates).await? {
        return Ok(skippedResponse("anon_aggregates"));
    }

    let observed_at = req.observed_at.unwrap_or_else(Utc::now);
    let bucket = truncateHour(observed_at);

    let mut tx = db.begin().await?;
    let mut inserted = 0i64;

    for border in &req.borders {
        sqlx::query(
            r#"
            INSERT INTO loh_ranking_borders (
                region, heroes_id, ranking_range_id, observed_bucket,
                league_score, sample_count, observed_at
            ) VALUES ($1, $2, $3, $4, $5, 1, $6)
            ON CONFLICT (region, heroes_id, ranking_range_id, observed_bucket) DO UPDATE SET
                league_score = GREATEST(loh_ranking_borders.league_score, EXCLUDED.league_score),
                sample_count = loh_ranking_borders.sample_count + 1,
                observed_at = GREATEST(loh_ranking_borders.observed_at, EXCLUDED.observed_at)
            "#,
        )
        .bind(&region)
        .bind(req.heroes_id)
        .bind(border.ranking_range_id)
        .bind(bucket)
        .bind(border.league_score)
        .bind(observed_at)
        .execute(&mut *tx)
        .await?;
        inserted += 1;
    }

    for (entry, compact_inspected) in &prepared_entries {
        let res = sqlx::query(
            r#"
            INSERT INTO loh_ranking_entries (
                region, heroes_id, viewer_id, snapshot_id, rank, league_score,
                team_name, leader_chara_id, leader_chara_dress_id,
                team_member_array, honor_data, inspected_charas_json, observed_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            ON CONFLICT (region, heroes_id, viewer_id, snapshot_id) DO UPDATE SET
                rank = EXCLUDED.rank,
                league_score = GREATEST(loh_ranking_entries.league_score, EXCLUDED.league_score),
                team_name = COALESCE(EXCLUDED.team_name, loh_ranking_entries.team_name),
                leader_chara_id = COALESCE(EXCLUDED.leader_chara_id, loh_ranking_entries.leader_chara_id),
                leader_chara_dress_id = COALESCE(EXCLUDED.leader_chara_dress_id, loh_ranking_entries.leader_chara_dress_id),
                team_member_array = EXCLUDED.team_member_array,
                honor_data = EXCLUDED.honor_data,
                inspected_charas_json = CASE
                    WHEN jsonb_array_length(EXCLUDED.inspected_charas_json) > 0
                    THEN EXCLUDED.inspected_charas_json
                    ELSE loh_ranking_entries.inspected_charas_json
                END,
                observed_at = GREATEST(loh_ranking_entries.observed_at, EXCLUDED.observed_at)
            WHERE loh_ranking_entries.rank IS DISTINCT FROM EXCLUDED.rank
               OR EXCLUDED.league_score > loh_ranking_entries.league_score
               OR loh_ranking_entries.team_name IS DISTINCT FROM COALESCE(EXCLUDED.team_name, loh_ranking_entries.team_name)
               OR loh_ranking_entries.team_member_array IS DISTINCT FROM EXCLUDED.team_member_array
               OR loh_ranking_entries.honor_data IS DISTINCT FROM EXCLUDED.honor_data
               OR (
                    jsonb_array_length(EXCLUDED.inspected_charas_json) > 0
                    AND loh_ranking_entries.inspected_charas_json IS DISTINCT FROM EXCLUDED.inspected_charas_json
                  )
            "#,
        )
        .bind(&region)
        .bind(req.heroes_id)
        .bind(entry.viewer_id)
        .bind(entry.snapshot_id)
        .bind(entry.rank)
        .bind(entry.league_score)
        .bind(&entry.team_name)
        .bind(entry.leader_chara_id)
        .bind(entry.leader_chara_dress_id)
        .bind(&entry.team_member_array)
        .bind(&entry.honor_data)
        .bind(compact_inspected)
        .bind(observed_at)
        .execute(&mut *tx)
        .await?;
        inserted += res.rows_affected() as i64;
    }

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted,
        updated: 0,
        deleted: 0,
        total: inserted,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub async fn ingestTtCutoff(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: TtCutoffIngestRequest,
) -> Result<CompanionIngestResponse> {
    if !(1..=6).contains(&req.team_class) {
        return Err(AppError::BadRequest(
            "team_class must be between 1 and 6".into(),
        ));
    }
    let region = normalizeRegion(&req.region)?;
    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::AnonAggregates).await? {
        return Ok(skippedResponse("anon_aggregates"));
    }

    let observed_at = req.observed_at.unwrap_or_else(Utc::now);
    let bucket = truncateHour(observed_at);
    let b = &req.border_line;
    let max_observed_rank = [
        req.observed_rank.unwrap_or(0),
        b.promotion_rank,
        b.keep_rank,
        b.demotion_rank,
    ]
    .into_iter()
    .max()
    .unwrap_or(0)
    .max(0);

    let estimated = estimateTtClassPlayers(
        &region,
        req.team_class,
        b.promotion_rank,
        b.keep_rank,
        b.demotion_rank,
        Some(max_observed_rank),
    );

    sqlx::query(
        r#"
        INSERT INTO tt_cutoff_snapshots (
            region, term_id, team_class, observed_bucket,
            promotion_rank, keep_rank, demotion_rank,
            promotion_point, keep_point, demotion_point,
            max_observed_rank, estimated_class_players, sample_count, observed_at
        ) VALUES (
            $1, $2, $3, $4,
            $5, $6, $7,
            $8, $9, $10,
            $11, $12, 1, $13
        )
        ON CONFLICT (region, term_id, team_class, observed_bucket) DO UPDATE SET
            promotion_rank = CASE WHEN EXCLUDED.promotion_rank > 0 THEN EXCLUDED.promotion_rank ELSE tt_cutoff_snapshots.promotion_rank END,
            keep_rank = CASE WHEN EXCLUDED.keep_rank > 0 THEN EXCLUDED.keep_rank ELSE tt_cutoff_snapshots.keep_rank END,
            demotion_rank = CASE WHEN EXCLUDED.demotion_rank > 0 THEN EXCLUDED.demotion_rank ELSE tt_cutoff_snapshots.demotion_rank END,
            promotion_point = CASE WHEN EXCLUDED.promotion_point > 0 THEN EXCLUDED.promotion_point ELSE tt_cutoff_snapshots.promotion_point END,
            keep_point = CASE WHEN EXCLUDED.keep_point > 0 THEN EXCLUDED.keep_point ELSE tt_cutoff_snapshots.keep_point END,
            demotion_point = CASE WHEN EXCLUDED.demotion_point > 0 THEN EXCLUDED.demotion_point ELSE tt_cutoff_snapshots.demotion_point END,
            max_observed_rank = GREATEST(tt_cutoff_snapshots.max_observed_rank, EXCLUDED.max_observed_rank),
            estimated_class_players = COALESCE(
                GREATEST(
                    COALESCE(EXCLUDED.estimated_class_players, 0),
                    GREATEST(tt_cutoff_snapshots.max_observed_rank, EXCLUDED.max_observed_rank)
                ),
                tt_cutoff_snapshots.estimated_class_players
            ),
            sample_count = tt_cutoff_snapshots.sample_count + 1,
            observed_at = GREATEST(tt_cutoff_snapshots.observed_at, EXCLUDED.observed_at)
        "#,
    )
    .bind(&region)
    .bind(req.term_id)
    .bind(req.team_class)
    .bind(bucket)
    .bind(b.promotion_rank)
    .bind(b.keep_rank)
    .bind(b.demotion_rank)
    .bind(b.promotion_point)
    .bind(b.keep_point)
    .bind(b.demotion_point)
    .bind(max_observed_rank)
    .bind(estimated)
    .bind(observed_at)
    .execute(db)
    .await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: 1,
        updated: 0,
        deleted: 0,
        total: estimated.unwrap_or(0),
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub async fn ingestCmCharaStats(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: CmCharaStatsIngestRequest,
) -> Result<CompanionIngestResponse> {
    if req.stats.is_empty() {
        return Err(AppError::BadRequest(
            "CM character stats list must not be empty".into(),
        ));
    }
    if req.stats.len() > MAX_CM_CHARA_STATS_BATCH {
        return Err(AppError::BadRequest(format!(
            "CM character stats batch exceeds maximum of {MAX_CM_CHARA_STATS_BATCH} entries"
        )));
    }
    for stat in &req.stats {
        validateJsonbSize("history_json", &stat.history_json, MAX_CM_HISTORY_BYTES)?;
    }

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::CmResults).await? {
        return Ok(skippedResponse("cm_results"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let mut changed = 0i64;
    for stat in &req.stats {
        let res = sqlx::query(
            r#"
            INSERT INTO trainer_cm_chara_stats (
                account_id, cm_id, trained_chara_id, card_id,
                race_count, win_count, second_count, third_count, history_json, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
            ON CONFLICT (account_id, cm_id, trained_chara_id) DO UPDATE SET
                card_id = COALESCE(EXCLUDED.card_id, trainer_cm_chara_stats.card_id),
                race_count = EXCLUDED.race_count,
                win_count = EXCLUDED.win_count,
                second_count = EXCLUDED.second_count,
                third_count = EXCLUDED.third_count,
                history_json = EXCLUDED.history_json,
                updated_at = NOW()
            WHERE trainer_cm_chara_stats.card_id IS DISTINCT FROM COALESCE(EXCLUDED.card_id, trainer_cm_chara_stats.card_id)
               OR trainer_cm_chara_stats.race_count IS DISTINCT FROM EXCLUDED.race_count
               OR trainer_cm_chara_stats.win_count IS DISTINCT FROM EXCLUDED.win_count
               OR trainer_cm_chara_stats.second_count IS DISTINCT FROM EXCLUDED.second_count
               OR trainer_cm_chara_stats.third_count IS DISTINCT FROM EXCLUDED.third_count
               OR trainer_cm_chara_stats.history_json IS DISTINCT FROM EXCLUDED.history_json
            "#,
        )
        .bind(&account_id)
        .bind(req.cm_id)
        .bind(stat.trained_chara_id)
        .bind(stat.card_id)
        .bind(stat.race_count)
        .bind(stat.win_count)
        .bind(stat.second_count)
        .bind(stat.third_count)
        .bind(&stat.history_json)
        .execute(&mut *tx)
        .await?;
        changed += res.rows_affected() as i64;
    }

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: changed,
        updated: 0,
        deleted: 0,
        total: req.stats.len() as i64,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub async fn ingestEventRecord(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: EventRecordIngestRequest,
) -> Result<CompanionIngestResponse> {
    if !matches!(
        req.event_type.as_str(),
        "training_challenge"
            | "team_building"
            | "ultimate_race"
            | "challenge_match"
            | "story_event"
            | "collect_raid"
            | "factor_research"
            | "legend_race"
    ) {
        return Err(AppError::BadRequest(format!(
            "Unsupported event_type '{}'",
            req.event_type
        )));
    }

    let region = normalizeRegion(&req.region)?;
    if req.ranking_snapshots.len() > MAX_EVENT_RANKING_SNAPSHOTS_BATCH {
        return Err(AppError::BadRequest(format!(
            "ranking_snapshots batch exceeds maximum of {MAX_EVENT_RANKING_SNAPSHOTS_BATCH} items"
        )));
    }
    validateJsonbSize("details_json", &req.details_json, MAX_EVENT_DETAILS_BYTES)?;
    for snap in &req.ranking_snapshots {
        if snap.board_key.trim().is_empty() || snap.board_key.trim().len() > 64 {
            return Err(AppError::BadRequest("Invalid board_key".into()));
        }
        validateJsonbSize(
            "payload_json",
            &snap.payload_json,
            MAX_EVENT_RANKING_PAYLOAD_BYTES,
        )?;
    }
    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::Events).await? {
        return Ok(skippedResponse("events"));
    }

    let allow_anon = isSyncEnabled(db, &account_id, SyncCategory::AnonAggregates).await?;

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let rec_res = sqlx::query(
        r#"
        INSERT INTO trainer_event_records (
            account_id, event_type, event_id, score, rank,
            win_count, clear_count, details_json, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
        ON CONFLICT (account_id, event_type, event_id) DO UPDATE SET
            score = COALESCE(EXCLUDED.score, trainer_event_records.score),
            rank = COALESCE(EXCLUDED.rank, trainer_event_records.rank),
            win_count = COALESCE(EXCLUDED.win_count, trainer_event_records.win_count),
            clear_count = COALESCE(EXCLUDED.clear_count, trainer_event_records.clear_count),
            details_json = EXCLUDED.details_json,
            updated_at = NOW()
        WHERE trainer_event_records.score IS DISTINCT FROM COALESCE(EXCLUDED.score, trainer_event_records.score)
           OR trainer_event_records.rank IS DISTINCT FROM COALESCE(EXCLUDED.rank, trainer_event_records.rank)
           OR trainer_event_records.win_count IS DISTINCT FROM COALESCE(EXCLUDED.win_count, trainer_event_records.win_count)
           OR trainer_event_records.clear_count IS DISTINCT FROM COALESCE(EXCLUDED.clear_count, trainer_event_records.clear_count)
           OR trainer_event_records.details_json IS DISTINCT FROM EXCLUDED.details_json
        "#,
    )
    .bind(&account_id)
    .bind(&req.event_type)
    .bind(req.event_id)
    .bind(req.score)
    .bind(req.rank)
    .bind(req.win_count)
    .bind(req.clear_count)
    .bind(&req.details_json)
    .execute(&mut *tx)
    .await?;

    let mut changed = rec_res.rows_affected() as i64;
    let mut total = 1i64;
    if allow_anon {
        for snap in &req.ranking_snapshots {
            let snap_res = sqlx::query(
                r#"
                INSERT INTO event_ranking_snapshots (
                    region, event_type, event_id, board_key, viewer_id,
                    rank, score, payload_json, observed_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
                ON CONFLICT (region, event_type, event_id, board_key, viewer_id) DO UPDATE SET
                    rank = EXCLUDED.rank,
                    score = EXCLUDED.score,
                    payload_json = EXCLUDED.payload_json,
                    observed_at = NOW()
                WHERE event_ranking_snapshots.rank IS DISTINCT FROM EXCLUDED.rank
                   OR event_ranking_snapshots.score IS DISTINCT FROM EXCLUDED.score
                   OR event_ranking_snapshots.payload_json IS DISTINCT FROM EXCLUDED.payload_json
                "#,
            )
            .bind(&region)
            .bind(&req.event_type)
            .bind(req.event_id)
            .bind(snap.board_key.trim())
            .bind(snap.viewer_id)
            .bind(snap.rank)
            .bind(snap.score)
            .bind(&snap.payload_json)
            .execute(&mut *tx)
            .await?;
            changed += snap_res.rows_affected() as i64;
            total += 1;
        }
    }

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: changed,
        updated: 0,
        deleted: 0,
        total,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

#[cfg(test)]
mod trainee_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::companion::{SupportRosterItemInput, TraineeItemInput};

    fn baseRun(run_mode: RunMode, turn_log: Option<serde_json::Value>) -> TrainingRunIngestRequest {
        TrainingRunIngestRequest {
            run_id: None,
            trained_chara_id: None,
            card_id: Some(100101),
            scenario_id: 2,
            region: "global".to_string(),
            run_mode,
            status: None,
            turn_count: None,
            last_turn: None,
            rank_score: Some(25_000),
            luck_score: Some(0.5),
            sparks_3star_count: 1,
            final_stats: serde_json::json!({}),
            deck: serde_json::json!([]),
            parents: serde_json::json!([]),
            sparks: serde_json::json!({}),
            summary_metrics: serde_json::json!({}),
            turn_log,
            started_at: None,
            completed_at: None,
        }
    }

    #[test]
    fn manualVsIndependentRunValidationIsStrict() {
        assert!(validateTrainingRunPayload(&baseRun(RunMode::Manual, None), false).is_err());
        assert!(validateTrainingRunPayload(&baseRun(RunMode::Manual, None), true).is_ok());
        assert!(validateTrainingRunPayload(
            &baseRun(RunMode::Manual, Some(serde_json::Value::Null)),
            false
        )
        .is_err());
        assert!(validateTrainingRunPayload(
            &baseRun(RunMode::Manual, Some(serde_json::json!([1]))),
            false
        )
        .is_ok());

        assert!(validateTrainingRunPayload(&baseRun(RunMode::Independent, None), false).is_ok());
        assert!(validateTrainingRunPayload(
            &baseRun(RunMode::Independent, Some(serde_json::json!({"turns": []}))),
            false
        )
        .is_err());
    }

    #[test]
    fn runFolderKeysSeparateManualAndIndependentWithTurnSubfolders() {
        let id = Uuid::nil();
        let manual = runFolderPrefix("123456", RunMode::Manual, "2026-12", id);
        let independent = runFolderPrefix("123456", RunMode::Independent, "2026-12", id);
        assert_eq!(
            manual,
            "u/123456/runs/manual/2026-12/00000000-0000-0000-0000-000000000000"
        );
        assert_eq!(
            independent,
            "u/123456/runs/independent/2026-12/00000000-0000-0000-0000-000000000000"
        );
        assert_eq!(runMetaKey(&manual), format!("{manual}/run.json.gz"));
        let turns_dir = runTurnsPrefix(&manual);
        assert_eq!(turns_dir, format!("{manual}/turns/"));
        assert_eq!(
            runTurnKey(&turns_dir, 1),
            format!("{manual}/turns/001.json.gz")
        );
        assert_eq!(
            runTurnKey(&turns_dir, 78),
            format!("{manual}/turns/078.json.gz")
        );
    }

    #[test]
    fn extractsTurnsFromArrayOrObjectTurnLog() {
        let obj_log = serde_json::json!({
            "turns": [
                { "turn": 1, "action": "speed" },
                { "action": "wit" }
            ]
        });
        let extracted = extractTurnItemsFromTurnLog(&obj_log);
        assert_eq!(extracted.len(), 2);
        assert_eq!(extracted[0].turn, 1);
        assert_eq!(extracted[1].turn, 2);

        let arr_log = serde_json::json!([{ "turn": 12, "hp": 80 }]);
        let extracted_arr = extractTurnItemsFromTurnLog(&arr_log);
        assert_eq!(extracted_arr.len(), 1);
        assert_eq!(extracted_arr[0].turn, 12);
    }

    #[test]
    fn ttPlayerVolumeUsesExactGlobalAndJpRatios() {
        assert_eq!(
            estimateTtClassPlayers("global", 6, 0, 4000, 4001, Some(3500)),
            Some(10_000)
        );
        assert_eq!(
            estimateTtClassPlayers("jp", 6, 0, 4300, 4301, None),
            Some(10_000)
        );
        assert_eq!(
            estimateTtClassPlayers("global", 5, 3000, 7000, 7001, None),
            Some(10_000)
        );
        assert_eq!(
            estimateTtClassPlayers("global", 7, 100, 100, 100, None),
            None
        );
    }

    fn rosterRequest(ids: &[i32]) -> SupportRosterIngestRequest {
        SupportRosterIngestRequest {
            replace_all: true,
            source: InventorySource::Memory,
            region: "global".to_string(),
            cards: ids
                .iter()
                .map(|id| SupportRosterItemInput {
                    support_card_id: *id,
                    limit_break: 0,
                    level: 1,
                    experience: 0,
                })
                .collect(),
        }
    }

    fn traineesRequest(ids: &[i32]) -> TraineesIngestRequest {
        TraineesIngestRequest {
            replace_all: true,
            source: InventorySource::Memory,
            region: "global".to_string(),
            trainees: ids
                .iter()
                .map(|id| TraineeItemInput {
                    card_id: *id,
                    talent_level: 1,
                    rarity: None,
                    hint_levels: None,
                })
                .collect(),
        }
    }

    #[test]
    fn anEmptyUploadIsRefused() {
        assert!(validateRosterRequest(&rosterRequest(&[])).is_err());
        assert!(validateRosterRequest(&rosterRequest(&[30061])).is_ok());
        assert!(validateTraineesRequest(&traineesRequest(&[])).is_err());
        assert!(validateTraineesRequest(&traineesRequest(&[100101])).is_ok());
    }

    #[test]
    fn anUnknownInventorySourceDoesNotParse() {
        let parse = |json: &str| serde_json::from_str::<SupportRosterIngestRequest>(json);

        assert!(parse(r#"{"source": "guessed", "cards": []}"#).is_err());
        assert!(parse(r#"{"source": "", "cards": []}"#).is_err());
        assert_eq!(
            parse(r#"{"source": "memory", "cards": []}"#)
                .unwrap()
                .source,
            InventorySource::Memory
        );
        assert_eq!(
            parse(r#"{"cards": []}"#).unwrap().source,
            InventorySource::Login
        );
    }

    #[test]
    fn duplicateAndOversizedUploadsAreRefused() {
        assert!(validateRosterRequest(&rosterRequest(&[30061, 30061])).is_err());
        assert!(validateTraineesRequest(&traineesRequest(&[100101, 100101])).is_err());
        assert!(validateTraineesRequest(&traineesRequest(&[0])).is_err());

        let oversized: Vec<i32> = (0..=MAX_ROSTER_CARDS as i32)
            .map(|index| 10_000 + index)
            .collect();
        assert!(validateRosterRequest(&rosterRequest(&oversized)).is_err());
        let oversized: Vec<i32> = (0..=MAX_TRAINEES as i32)
            .map(|index| 100_000 + index)
            .collect();
        assert!(validateTraineesRequest(&traineesRequest(&oversized)).is_err());
    }

    #[test]
    fn anOutOfRangeTalentLevelIsRefused() {
        for level in [0, -1, MAX_TALENT_LEVEL + 1] {
            let mut req = traineesRequest(&[100101]);
            req.trainees[0].talent_level = level;
            assert!(validateTraineesRequest(&req).is_err());
        }

        let mut req = traineesRequest(&[100101]);
        req.trainees[0].talent_level = MAX_TALENT_LEVEL;
        assert!(validateTraineesRequest(&req).is_ok());
    }

    #[test]
    fn aMissingTalentLevelDoesNotParse() {
        let parsed = serde_json::from_str::<TraineeItemInput>(r#"{"card_id": 100101}"#);
        assert!(parsed.is_err());
    }

    #[test]
    fn compactsAchievementMetaAndDeduplicatesTrophyCharas() {
        let title = compactAchievementMeta(
            "title",
            &serde_json::json!({
                "title_id": 1001,
                "step": 2,
                "unlocked_at": "2026-12-01T00:00:00Z",
                "extra_noise": "ignored"
            }),
        );
        assert_eq!(title, serde_json::json!({ "step": 2 }));

        let title_zero = compactAchievementMeta("title", &serde_json::json!({ "step": 0 }));
        assert_eq!(title_zero, serde_json::json!({}));

        let trophy = compactAchievementMeta(
            "trophy",
            &serde_json::json!({
                "trophy_id": 5001,
                "chara_ids": [1006, 1001, 1006, -5, 1002],
                "banner": "bloated"
            }),
        );
        assert_eq!(
            trophy,
            serde_json::json!({ "chara_ids": [1001, 1002, 1006] })
        );
    }

    #[test]
    fn compactsTrainedCharaAndStripsBloatedArrays() {
        let bloated = serde_json::json!({
            "trained_chara_id": 999,
            "card_id": 100601,
            "rank_score": 25400,
            "speed": 1500,
            "stamina": 1100,
            "power": 1300,
            "guts": 900,
            "wiz": 1200,
            "skill_array": [
                { "skill_id": 200331, "level": 1, "extra_blob": "huge" }
            ],
            "succession_chara_array": [1, 2, 3, 4, 5, 6],
            "win_saddle_id_array": [10, 20, 30],
            "support_card_list": [{ "support_card_id": 30028 }],
            "factor_info_array": [{ "factor_id": 101 }]
        });

        let compact = compactTrainedCharaSummary(&bloated);
        assert_eq!(
            compact.get("card_id").and_then(|v| v.as_i64()),
            Some(100601)
        );
        assert_eq!(
            compact.get("skill_array"),
            Some(&serde_json::json!([{ "skill_id": 200331, "level": 1 }]))
        );
        assert!(compact.get("succession_chara_array").is_none());
        assert!(compact.get("win_saddle_id_array").is_none());
        assert!(compact.get("support_card_list").is_none());
        assert!(compact.get("factor_info_array").is_none());
    }

    #[test]
    fn enforcesJsonbByteAndDepthCaps() {
        let ok = serde_json::json!({ "a": 1, "b": [1, 2, 3] });
        assert!(validateJsonbSize("details_json", &ok, 64).is_ok());

        let too_big = serde_json::json!({ "blob": "x".repeat(256) });
        assert!(validateJsonbSize("details_json", &too_big, 128).is_err());

        let mut deep = serde_json::json!(1);
        for _ in 0..=MAX_JSONB_DEPTH {
            deep = serde_json::json!({ "n": deep });
        }
        assert!(validateJsonbSize("details_json", &deep, 4096).is_err());
    }
}
