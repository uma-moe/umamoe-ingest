use std::collections::{BTreeMap, BTreeSet, HashSet};

use chrono::{DateTime, Timelike, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use crate::ingest::{
    career_races, isSyncEnabled, lockAccountIngest, race_check, replay_setup, resolveAccountId,
    run_check::{self, RunResult},
    AppError, Result,
};
use crate::r2::{gzipBytes, zstdBytes as r2ZstdBytes, R2Client};
use crate::types::run_log::{ARCHIVE_ZSTD_LEVEL, ZSTD_CONTENT_TYPE};
use crate::types::workdir::{REPLAY_ZSTD_CONTENT_TYPE, SETUP_FORMAT_ZSTD, WORK_DIR_ZSTD_LEVEL};
use crate::workdir::{zstdBytes, WorkDir};
use crate::types::companion::{
    AchievementsIngestRequest, CmCharaStatsIngestRequest, CmResultIngestRequest,
    CompanionIngestResponse, CompanionSyncPrefs, EventRecordIngestRequest, GachaPullsIngestRequest,
    HeartbeatResponse, InventorySource, LohRankingsIngestRequest, LohResultIngestRequest,
    NormalizedFinalStats, ProfileIngestRequest, RaceReplayIngestRequest, RunMode, RunRollupDelta,
    SupportRosterIngestRequest, SyncCategory, TraineeHintInput, TraineesIngestRequest,
    TrainingRunIngestRequest, TrainingRunTurnsIngestRequest, TrainingTurnInput,
    TtCutoffIngestRequest, MAX_ACHIEVEMENTS_BATCH, MAX_ACHIEVEMENT_META_BYTES,
    MAX_CM_CHARA_STATS_BATCH, MAX_CM_HISTORY_BYTES, MAX_CM_TEAM_BYTES, MAX_EVENT_DETAILS_BYTES,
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
const MAX_FINAL_SKILLS: usize = 128;

const COMPLETIONIST_TITLES_CTE: &str = r#"
    WITH completionist_titles (item_id, trainee_id) AS (
        VALUES
            (101505, 1001), (101605, 1002), (101705, 1003), (101805, 1004), (101905, 1005),
            (102005, 1006), (102105, 1007), (102205, 1008), (102305, 1009), (102405, 1010),
            (102505, 1011), (102605, 1012), (102705, 1013), (102805, 1014), (102905, 1015),
            (103005, 1017), (103105, 1018), (103205, 1020), (103305, 1024), (103405, 1027),
            (103505, 1030), (103605, 1032), (103705, 1035), (103805, 1040), (103905, 1041),
            (104005, 1045), (104105, 1052), (104205, 1056), (104305, 1060), (104405, 1061),
            (104505, 1026), (104605, 1023), (104705, 1038), (104805, 1050), (104905, 1046),
            (105005, 1016), (105105, 1058), (105205, 1037), (105305, 1028), (105405, 1019),
            (105505, 1039), (105605, 1025), (105705, 1048), (105805, 1059), (105905, 1022),
            (106005, 1021), (106105, 1069), (106205, 1071), (106305, 1033), (106405, 1068),
            (106505, 1062), (106605, 1067), (106705, 1074), (106805, 1051), (106905, 1072),
            (107005, 1031), (107105, 1064), (107205, 1034), (107305, 1044), (107405, 1036),
            (107505, 1053), (107605, 1098), (107705, 1029), (107805, 1042), (107905, 1087),
            (108005, 1078), (108105, 1049), (108205, 1100), (108305, 1047), (108405, 1099),
            (108505, 1065), (108605, 1043), (108705, 1057), (108805, 1066), (108905, 1085),
            (109005, 1083), (109105, 1076), (109205, 1105), (109305, 1106), (109405, 1084),
            (109505, 1055), (109605, 1104), (109705, 1070), (109805, 1077), (109905, 1093),
            (110005, 1086), (110105, 1107), (110205, 1088), (110305, 1089), (110405, 1091),
            (110505, 1054), (110605, 1108), (110705, 1063), (110805, 1080), (110905, 1109),
            (111005, 1102), (111105, 1082), (111205, 1094), (111305, 1119), (111405, 1120),
            (111505, 1116), (111605, 1110), (111705, 1121), (111805, 1124), (111905, 1111),
            (112005, 1117), (112105, 1079), (112205, 1073), (112305, 1115), (112405, 1131),
            (112505, 1096), (112605, 1127), (112705, 1090), (112805, 1132), (112905, 1133),
            (113005, 1113), (113105, 1097), (113205, 1081), (113305, 1095), (113405, 1092),
            (113505, 1114), (113605, 1135), (113705, 1137), (113805, 1103), (113905, 1129),
            (114005, 1143), (114105, 1130), (114205, 1118), (114305, 1112), (114405, 1136)
    )
"#;

pub(crate) fn extractDeckCardIds(deck: &serde_json::Value) -> Vec<i32> {
    let Some(arr) = deck.as_array() else {
        return Vec::new();
    };
    let mut ids = Vec::with_capacity(arr.len().min(6));
    for slot in arr.iter().take(6) {
        let candidate = slot
            .get("support_card_id")
            .or_else(|| slot.get("card_id"))
            .or_else(|| slot.get("id"))
            .unwrap_or(slot);
        if let Some(id) = candidate
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .filter(|&v| v > 0)
        {
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
    }
    ids
}

fn statField(value: &serde_json::Value) -> Option<i16> {
    let raw = value
        .as_i64()
        .or_else(|| value.as_str().and_then(|s| s.parse::<i64>().ok()))?;
    if (0..=32767).contains(&raw) {
        Some(raw as i16)
    } else {
        None
    }
}

pub(crate) fn extractFinalStats(final_stats: &serde_json::Value) -> NormalizedFinalStats {
    let speed = final_stats
        .get("speed")
        .or_else(|| final_stats.get(0))
        .and_then(statField);
    let stamina = final_stats
        .get("stamina")
        .or_else(|| final_stats.get(1))
        .and_then(statField);
    let power = final_stats
        .get("power")
        .or_else(|| final_stats.get(2))
        .and_then(statField);
    let guts = final_stats
        .get("guts")
        .or_else(|| final_stats.get(3))
        .and_then(statField);
    let wit = final_stats
        .get("wit")
        .filter(|v| !v.is_null())
        .or_else(|| final_stats.get("wiz"))
        .or_else(|| final_stats.get(4))
        .and_then(statField);
    let total = match (speed, stamina, power, guts, wit) {
        (Some(s), Some(st), Some(p), Some(g), Some(w)) => {
            Some(i32::from(s) + i32::from(st) + i32::from(p) + i32::from(g) + i32::from(w))
        }
        _ => None,
    };
    NormalizedFinalStats {
        speed,
        stamina,
        power,
        guts,
        wit,
        total,
    }
}

fn sparkStarField(sparks: &serde_json::Value, key: &str) -> Option<i16> {
    let raw = sparks
        .get(key)?
        .as_i64()
        .or_else(|| sparks.get(key)?.as_str()?.parse::<i64>().ok())?;
    if (1..=3).contains(&raw) {
        Some(raw as i16)
    } else {
        None
    }
}

pub(crate) fn extractSparkStars(sparks: &serde_json::Value) -> (Option<i16>, Option<i16>) {
    (
        sparkStarField(sparks, "blue_stars"),
        sparkStarField(sparks, "pink_stars"),
    )
}

pub(crate) fn extractFinalSkillIds(skills: Option<&serde_json::Value>) -> Option<Vec<i32>> {
    let arr = skills?.as_array()?;
    if arr.is_empty() || arr.len() > MAX_FINAL_SKILLS {
        return None;
    }
    let mut ids = Vec::with_capacity(arr.len());
    for skill in arr {
        let id = i32::try_from(skill.get("skill_id")?.as_i64()?).ok()?;
        if id <= 0 || ids.contains(&id) {
            return None;
        }
        ids.push(id);
    }
    Some(ids)
}

fn recordedSupportLb(source: Option<&serde_json::Value>, card_id: i32) -> Option<i16> {
    let arr = source?.as_array().filter(|a| a.len() <= 6)?;
    let mut matching = arr.iter().filter(|card| {
        card.get("support_card_id")
            .and_then(serde_json::Value::as_i64)
            == Some(i64::from(card_id))
    });
    let card = matching.next()?;
    if matching.next().is_some() {
        return None;
    }
    let lb = card.get("limit_break_count")?.as_u64()?;
    (lb <= 4).then_some(lb as i16)
}

pub(crate) fn extractDeckLimitBreaks(
    deck: &serde_json::Value,
    card_id: Option<i32>,
    scenario_id: i32,
    summary_metrics: &serde_json::Value,
    veteran_supports: Option<&serde_json::Value>,
) -> Option<Vec<i16>> {
    let slots = deck.as_array().filter(|a| a.len() <= 6)?;
    if slots.is_empty() {
        return None;
    }
    let captured_supports = summary_metrics
        .get("career_static")
        .and_then(|v| v.get("chara_info"))
        .filter(|info| {
            card_id.is_some_and(|cid| {
                info.get("card_id").and_then(serde_json::Value::as_i64) == Some(i64::from(cid))
            }) && info.get("scenario_id").and_then(serde_json::Value::as_i64)
                == Some(i64::from(scenario_id))
        })
        .and_then(|info| info.get("support_card_array"));

    let slot_ids: Vec<Option<i32>> = slots
        .iter()
        .map(|slot| {
            let candidate = slot
                .get("support_card_id")
                .or_else(|| slot.get("card_id"))
                .or_else(|| slot.get("id"))
                .unwrap_or(slot);
            candidate
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .filter(|&v| v > 0)
        })
        .collect();

    let mut levels = Vec::with_capacity(slots.len());
    let mut any_known = false;
    for (idx, slot) in slots.iter().enumerate() {
        let Some(id) = slot_ids[idx] else {
            levels.push(-1);
            continue;
        };
        let unique = slot_ids.iter().filter(|&&other| other == Some(id)).count() == 1;
        let known = if unique {
            recordedSupportLb(veteran_supports, id)
                .or_else(|| recordedSupportLb(captured_supports, id))
        } else {
            None
        }
        .or_else(|| {
            slot.get("limit_break_count")
                .or_else(|| slot.get("limit_break"))
                .or_else(|| slot.get("lb"))
                .and_then(serde_json::Value::as_u64)
                .filter(|&lb| lb <= 4)
                .map(|lb| lb as i16)
        });
        if let Some(lb) = known {
            any_known = true;
            levels.push(lb);
        } else {
            levels.push(-1);
        }
    }
    any_known.then_some(levels)
}

pub(crate) async fn syncTrainingRunsFromVeterans(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    trained_chara_ids: &[i64],
) -> Result<()> {
    #[derive(sqlx::FromRow)]
    struct MatchedRunVeteran {
        run_id: Uuid,
        card_id: Option<i32>,
        scenario_id: i32,
        deck: serde_json::Value,
        summary_metrics: serde_json::Value,
        vet_talent_level: Option<i32>,
        vet_skill_array: serde_json::Value,
        vet_support_card_list: serde_json::Value,
    }

    let rows = sqlx::query_as::<_, MatchedRunVeteran>(
        r#"
        SELECT r.run_id, r.card_id, r.scenario_id, r.deck, r.summary_metrics,
               v.talent_level AS vet_talent_level,
               v.skill_array AS vet_skill_array,
               v.support_card_list AS vet_support_card_list
        FROM training_runs r
        JOIN veteran_characters v
          ON v.account_id = r.account_id
         AND v.trained_chara_id = r.trained_chara_id
         AND r.card_id > 0 AND r.scenario_id > 0
         AND v.card_id = r.card_id AND v.scenario_id = r.scenario_id
         AND (r.rank_score IS NULL OR v.rank_score IS NULL OR r.rank_score = v.rank_score)
        WHERE r.account_id = $1
          AND r.status = 'completed'
          AND r.trained_chara_id = ANY($2)
          AND (r.talent_level IS NULL OR r.final_skill_ids IS NULL OR r.deck_limit_breaks IS NULL)
        "#,
    )
    .bind(account_id)
    .bind(trained_chara_ids)
    .fetch_all(&mut **tx)
    .await?;

    for row in rows {
        let talent = row
            .vet_talent_level
            .filter(|v| (1..=5).contains(v))
            .map(|v| v as i16);
        let skills = extractFinalSkillIds(Some(&row.vet_skill_array));
        let lbs = extractDeckLimitBreaks(
            &row.deck,
            row.card_id,
            row.scenario_id,
            &row.summary_metrics,
            Some(&row.vet_support_card_list),
        );
        sqlx::query(
            r#"
            UPDATE training_runs
            SET talent_level = COALESCE($2, talent_level),
                final_skill_ids = COALESCE($3, final_skill_ids),
                deck_limit_breaks = COALESCE($4, deck_limit_breaks)
            WHERE run_id = $1
            "#,
        )
        .bind(row.run_id)
        .bind(talent)
        .bind(skills)
        .bind(lbs)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn refreshAwardSummary(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
) -> Result<()> {
    let sql = format!(
        r#"
        {COMPLETIONIST_TITLES_CTE}, agg AS (
            SELECT
                $1::varchar(255) AS account_id,
                COUNT(*) FILTER (WHERE a.kind = 'title' AND a.item_id > 0)::int AS title_count,
                COUNT(*) FILTER (WHERE a.kind = 'trophy' AND a.item_id > 0)::int AS trophy_count,
                COUNT(*) FILTER (
                    WHERE a.kind = 'achievement'
                      AND a.item_id > 0
                      AND a.meta_json->>'category' = 'mission'
                      AND CASE
                          WHEN a.meta_json ? 'completed' THEN a.meta_json->>'completed' = 'true'
                          ELSE NOT (a.meta_json ? 'progress')
                      END
                )::int AS mission_completed_count,
                COUNT(DISTINCT ct.trainee_id) FILTER (WHERE a.kind = 'title')::int AS completionist_count,
                COALESCE(
                    ARRAY_AGG(DISTINCT ct.trainee_id ORDER BY ct.trainee_id) FILTER (WHERE a.kind = 'title' AND ct.trainee_id IS NOT NULL),
                    '{{}}'
                ) AS completionist_trainee_ids
            FROM trainer_achievements a
            LEFT JOIN completionist_titles ct ON a.kind = 'title' AND ct.item_id = a.item_id
            WHERE a.account_id = $1
        )
        INSERT INTO trainer_award_summary (
            account_id, title_count, trophy_count, mission_completed_count,
            completionist_count, completionist_trainee_ids, updated_at
        )
        SELECT
            account_id, title_count, trophy_count, mission_completed_count,
            completionist_count, completionist_trainee_ids, NOW()
        FROM agg
        ON CONFLICT (account_id) DO UPDATE SET
            title_count = EXCLUDED.title_count,
            trophy_count = EXCLUDED.trophy_count,
            mission_completed_count = EXCLUDED.mission_completed_count,
            completionist_count = EXCLUDED.completionist_count,
            completionist_trainee_ids = EXCLUDED.completionist_trainee_ids,
            updated_at = NOW()
        "#
    );
    sqlx::query(&sql)
        .bind(account_id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn refreshCmEventSummary(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    cm_id: i32,
) -> Result<()> {
    if cm_id <= 0 {
        return Ok(());
    }
    sqlx::query(
        r#"
        INSERT INTO trainer_cm_event_summary (
            account_id, cm_id, region, league, rounds_count, max_round_no,
            total_wins, total_losses, final_rank, final_played, full_entry,
            has_non_negative_rounds, top_card_ids, updated_at
        )
        SELECT
            r.account_id,
            r.cm_id,
            (array_agg(r.region ORDER BY r.updated_at DESC) FILTER (WHERE r.region IS NOT NULL))[1] AS region,
            COALESCE((array_agg(r.league ORDER BY r.round_no DESC))[1], 'graded') AS league,
            COUNT(*)::smallint AS rounds_count,
            MAX(r.round_no)::smallint AS max_round_no,
            COALESCE(SUM(r.wins), 0)::int AS total_wins,
            COALESCE(SUM(r.losses), 0)::int AS total_losses,
            (array_agg(r.final_rank ORDER BY r.round_no DESC) FILTER (WHERE r.final_rank > 0))[1] AS final_rank,
            BOOL_OR(
                COALESCE(r.final_rank, 0) > 0
                OR (r.round_no = 3 AND (r.wins, r.losses) IN ((1, 0), (0, 1)))
            ) AS final_played,
            (
                BOOL_AND((r.wins >= 0 AND r.losses >= 0) IS TRUE)
                AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 1), 0) = 40
                AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no = 2), 0) = 40
                AND COALESCE(SUM(r.wins::int + r.losses) FILTER (WHERE r.round_no NOT IN (1, 2)), 0) <= 1
            ) AS full_entry,
            BOOL_AND(r.wins >= 0 AND r.losses >= 0) AS has_non_negative_rounds,
            COALESCE(ARRAY(
                SELECT c.card_id
                FROM trainer_cm_chara_stats c
                WHERE c.account_id = r.account_id AND c.cm_id = r.cm_id AND c.card_id > 0
                ORDER BY c.win_count DESC, c.trained_chara_id
                LIMIT 3
            ), '{}') AS top_card_ids,
            MAX(r.updated_at) AS updated_at
        FROM trainer_cm_results r
        WHERE r.account_id = $1 AND r.cm_id = $2
        GROUP BY r.account_id, r.cm_id
        ON CONFLICT (account_id, cm_id) DO UPDATE SET
            region = COALESCE(EXCLUDED.region, trainer_cm_event_summary.region),
            league = EXCLUDED.league,
            rounds_count = EXCLUDED.rounds_count,
            max_round_no = EXCLUDED.max_round_no,
            total_wins = EXCLUDED.total_wins,
            total_losses = EXCLUDED.total_losses,
            final_rank = EXCLUDED.final_rank,
            final_played = EXCLUDED.final_played,
            full_entry = EXCLUDED.full_entry,
            has_non_negative_rounds = EXCLUDED.has_non_negative_rounds,
            top_card_ids = EXCLUDED.top_card_ids,
            updated_at = EXCLUDED.updated_at
        "#,
    )
    .bind(account_id)
    .bind(cm_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn refreshLohTeamSummary(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    heroes_id: i32,
) -> Result<()> {
    sqlx::query(
        r#"
        WITH loh_team AS (
            SELECT
                SUM(c.rank_count_1)::bigint AS wins,
                (SUM(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) / 3)::bigint
                    - SUM(c.rank_count_1)::bigint AS losses
            FROM trainer_loh_chara_stats c
            WHERE c.account_id = $1 AND c.heroes_id = $2
            HAVING COUNT(*) FILTER (WHERE (c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) > 0) >= 3
               AND MIN(LEAST(c.rank_count_1, c.rank_count_2, c.rank_count_3, c.rank_count_unplaced)) >= 0
               AND SUM(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) % 3 = 0
               AND MAX(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced)
                   <= SUM(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) / 3
               AND GREATEST(SUM(c.rank_count_1), SUM(c.rank_count_2), SUM(c.rank_count_3))
                   <= SUM(c.rank_count_1::bigint + c.rank_count_2 + c.rank_count_3 + c.rank_count_unplaced) / 3
        )
        UPDATE trainer_loh_results r
        SET team_wins = (SELECT wins FROM loh_team),
            team_losses = (SELECT losses FROM loh_team),
            top_card_ids = COALESCE(ARRAY(
                SELECT c.card_id
                FROM trainer_loh_chara_stats c
                WHERE c.account_id = $1 AND c.heroes_id = $2 AND c.card_id > 0
                ORDER BY c.rank_count_1 DESC, c.trained_chara_id
                LIMIT 3
            ), '{}')
        WHERE r.account_id = $1 AND r.heroes_id = $2
        "#,
    )
    .bind(account_id)
    .bind(heroes_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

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
    // Fan totals only come from our own bots: they decide who a trainer belongs to, and the fan
    // rankings use them. An upload leaves last_updated alone, or the bots would read the trainer
    // less often.
    sqlx::query(
        r#"
        INSERT INTO trainer (
            account_id, name, comment, follower_num, own_follow_num,
            rank_score, team_class, best_team_class, team_evaluation_point,
            leader_chara_dress_id, enable_circle_scout, last_updated
        ) VALUES (
            $1, $2, $3, COALESCE($4, 0), $5,
            $6, $7, $8, COALESCE($9, 0),
            $10, $11, NOW()
        )
        ON CONFLICT (account_id) DO UPDATE SET
            name = COALESCE($12, trainer.name),
            comment = COALESCE(EXCLUDED.comment, trainer.comment),
            follower_num = COALESCE($4, trainer.follower_num),
            own_follow_num = COALESCE(EXCLUDED.own_follow_num, trainer.own_follow_num),
            rank_score = COALESCE(EXCLUDED.rank_score, trainer.rank_score),
            team_class = COALESCE(EXCLUDED.team_class, trainer.team_class),
            best_team_class = COALESCE(EXCLUDED.best_team_class, trainer.best_team_class),
            team_evaluation_point = COALESCE($9, trainer.team_evaluation_point),
            leader_chara_dress_id = COALESCE(EXCLUDED.leader_chara_dress_id, trainer.leader_chara_dress_id),
            enable_circle_scout = COALESCE(EXCLUDED.enable_circle_scout, trainer.enable_circle_scout)
        "#,
    )
    .bind(&account_id)
    .bind(&fallback_name)
    .bind(req.comment)
    .bind(req.follower_num)
    .bind(req.own_follow_num)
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

fn reconcileCmRoundCounts(
    existing: Option<(i16, i16)>,
    incoming_wins: i16,
    incoming_losses: i16,
    replay_counts: (i16, i16),
    is_partial: bool,
) -> (i16, i16) {
    let incoming_total = i32::from(incoming_wins.max(0)) + i32::from(incoming_losses.max(0));
    let (mut wins, mut losses) = if let Some((old_wins, old_losses)) = existing {
        let old_total = i32::from(old_wins.max(0)) + i32::from(old_losses.max(0));
        if is_partial && old_total > incoming_total {
            (old_wins, old_losses)
        } else if is_partial && old_total == incoming_total && old_wins > incoming_wins {
            (old_wins, old_losses)
        } else {
            (incoming_wins.max(0), incoming_losses.max(0))
        }
    } else {
        (incoming_wins.max(0), incoming_losses.max(0))
    };

    let (replay_wins, replay_losses) = replay_counts;
    let replay_total = i32::from(replay_wins.max(0)) + i32::from(replay_losses.max(0));
    let cur_total = i32::from(wins) + i32::from(losses);
    if replay_total > cur_total {
        wins = wins.max(replay_wins);
        losses = losses.max(replay_losses);
    }

    (wins, losses)
}

fn mergeCmTeamJson(existing: Option<&serde_json::Value>, incoming: &serde_json::Value) -> serde_json::Value {
    let incoming_empty = match incoming {
        serde_json::Value::Null => true,
        serde_json::Value::Array(a) => a.is_empty(),
        serde_json::Value::Object(o) => o.is_empty(),
        _ => false,
    };
    if incoming_empty {
        if let Some(old) = existing {
            return old.clone();
        }
    }
    let Some(old) = existing else {
        return incoming.clone();
    };
    if let (Some(old_obj), Some(new_obj)) = (old.as_object(), incoming.as_object()) {
        let mut merged = old_obj.clone();
        for (k, v) in new_obj {
            if k == "races" {
                if let (Some(old_races), Some(new_races)) =
                    (old_obj.get("races").and_then(serde_json::Value::as_array), v.as_array())
                {
                    let mut by_key: Vec<serde_json::Value> = old_races.clone();
                    for race in new_races {
                        let key_room = race.get("room_id").and_then(serde_json::Value::as_i64);
                        let key_num = race.get("race_num").and_then(serde_json::Value::as_i64);
                        let pos = by_key.iter().position(|existing_race| {
                            (key_room.is_some()
                                && existing_race.get("room_id").and_then(serde_json::Value::as_i64)
                                    == key_room)
                                || (key_room.is_none()
                                    && key_num.is_some()
                                    && existing_race
                                        .get("race_num")
                                        .and_then(serde_json::Value::as_i64)
                                        == key_num)
                        });
                        if let Some(idx) = pos {
                            by_key[idx] = race.clone();
                        } else {
                            by_key.push(race.clone());
                        }
                    }
                    let candidate = serde_json::Value::Array(by_key);
                    merged.insert(k.clone(), candidate);
                    continue;
                }
            }
            if !v.is_null() {
                merged.insert(k.clone(), v.clone());
            }
        }
        let merged_val = serde_json::Value::Object(merged);
        if serde_json::to_vec(&merged_val).is_ok_and(|b| b.len() <= MAX_CM_TEAM_BYTES) {
            return merged_val;
        }
    }
    incoming.clone()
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
    let region = match req.region.as_deref() {
        Some(raw) if !raw.trim().is_empty() => Some(normalizeRegion(raw)?),
        _ => None,
    };
    validateJsonbSize("team_json", &req.team_json, MAX_CM_TEAM_BYTES)?;

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::CmResults).await? {
        return Ok(skippedResponse("cm_results"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let existing: Option<(i16, i16, serde_json::Value)> = sqlx::query_as(
        "SELECT wins, losses, team_json
         FROM trainer_cm_results
         WHERE account_id = $1 AND cm_id = $2 AND round_no = $3",
    )
    .bind(&account_id)
    .bind(req.cm_id)
    .bind(req.round_no)
    .fetch_optional(&mut *tx)
    .await?;

    let replay_counts: (i16, i16) = match sqlx::query_as::<_, (i64, i64)>(
        "SELECT COUNT(*) FILTER (WHERE owner_overview->>'won' = 'true'),
                COUNT(*) FILTER (WHERE owner_overview->>'won' = 'false')
         FROM race_replays
         WHERE account_id = $1
           AND cm_id = $2
           AND round_no = $3
           AND race_kind IN ('cm', 'champions_meeting')
           AND owner_overview IS NOT NULL",
    )
    .bind(&account_id)
    .bind(req.cm_id)
    .bind(req.round_no)
    .fetch_one(&mut *tx)
    .await
    {
        Ok((w, l)) => (w.min(32767) as i16, l.min(32767) as i16),
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => (0, 0),
        Err(err) => return Err(err.into()),
    };

    let is_partial = req.is_partial
        || req
            .team_json
            .get("is_ticket_snapshot")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
    let (resolved_wins, resolved_losses) = reconcileCmRoundCounts(
        existing.as_ref().map(|(w, l, _)| (*w, *l)),
        req.wins,
        req.losses,
        replay_counts,
        is_partial,
    );
    let merged_team_json = mergeCmTeamJson(
        existing.as_ref().map(|(_, _, tj)| tj),
        &req.team_json,
    );

    let recorded_at = req.recorded_at.unwrap_or_else(Utc::now);
    let res = sqlx::query(
        r#"
        INSERT INTO trainer_cm_results (
            account_id, cm_id, round_no, region, league, group_id,
            wins, losses, final_rank, team_json, recorded_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NOW())
        ON CONFLICT (account_id, cm_id, round_no) DO UPDATE SET
            region = COALESCE(EXCLUDED.region, trainer_cm_results.region),
            league = EXCLUDED.league,
            group_id = COALESCE(EXCLUDED.group_id, trainer_cm_results.group_id),
            wins = EXCLUDED.wins,
            losses = EXCLUDED.losses,
            final_rank = COALESCE(EXCLUDED.final_rank, trainer_cm_results.final_rank),
            team_json = EXCLUDED.team_json,
            recorded_at = GREATEST(trainer_cm_results.recorded_at, EXCLUDED.recorded_at),
            updated_at = NOW()
        WHERE (EXCLUDED.region IS NOT NULL AND trainer_cm_results.region IS DISTINCT FROM EXCLUDED.region)
           OR trainer_cm_results.league IS DISTINCT FROM EXCLUDED.league
           OR (EXCLUDED.group_id IS NOT NULL AND trainer_cm_results.group_id IS DISTINCT FROM EXCLUDED.group_id)
           OR trainer_cm_results.wins IS DISTINCT FROM EXCLUDED.wins
           OR trainer_cm_results.losses IS DISTINCT FROM EXCLUDED.losses
           OR (EXCLUDED.final_rank IS NOT NULL AND trainer_cm_results.final_rank IS DISTINCT FROM EXCLUDED.final_rank)
           OR trainer_cm_results.team_json IS DISTINCT FROM EXCLUDED.team_json
        "#,
    )
    .bind(&account_id)
    .bind(req.cm_id)
    .bind(req.round_no)
    .bind(&region)
    .bind(req.league.trim())
    .bind(req.group_id)
    .bind(resolved_wins)
    .bind(resolved_losses)
    .bind(req.final_rank)
    .bind(&merged_team_json)
    .bind(recorded_at)
    .execute(&mut *tx)
    .await?;

    let changed = res.rows_affected() as i64;
    refreshCmEventSummary(&mut tx, &account_id, req.cm_id).await?;

    if let Some(races) = req.team_json.get("races").and_then(serde_json::Value::as_array) {
        let mood_race_nums: Vec<i16> = races
            .iter()
            .filter(|race| {
                race.pointer("/runners/0/speed").is_some()
                    || race.pointer("/race_horse_data_array/0/speed").is_some()
            })
            .filter_map(|race| {
                race.get("race_num")
                    .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok()))
                    .and_then(|n| i16::try_from(n).ok())
            })
            .collect();
        if !mood_race_nums.is_empty() {
            sqlx::query(
                r#"
                UPDATE trainer_cm_win_rates
                SET has_mood_draw_source = TRUE
                WHERE account_id = $1
                  AND cm_id = $2
                  AND round_no = $3
                  AND race_num = ANY($4)
                  AND has_mood_draw_source = FALSE
                "#,
            )
            .bind(&account_id)
            .bind(req.cm_id)
            .bind(req.round_no)
            .bind(&mood_race_nums)
            .execute(&mut *tx)
            .await?;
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
    if changed > 0 {
        refreshAwardSummary(&mut tx, &account_id).await?;
    }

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

    let inserted: i64 = sqlx::query_scalar(
        r#"
        WITH inserted AS (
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
            RETURNING banner_id, gacha_type, rarity, is_pickup, is_free, pulled_at
        ), summary_upsert AS (
            INSERT INTO trainer_gacha_banner_summary (
                account_id, banner_id, gacha_type,
                total_pulls, rarity_3_pulls, rarity_2_pulls, rarity_1_pulls,
                pickup_pulls, free_pulls, last_pulled_at, updated_at
            )
            SELECT
                $1,
                banner_id,
                gacha_type,
                COUNT(*)::int,
                COUNT(*) FILTER (WHERE rarity = 3)::int,
                COUNT(*) FILTER (WHERE rarity = 2)::int,
                COUNT(*) FILTER (WHERE rarity = 1)::int,
                COUNT(*) FILTER (WHERE is_pickup)::int,
                COUNT(*) FILTER (WHERE is_free)::int,
                MAX(pulled_at),
                NOW()
            FROM inserted
            GROUP BY banner_id, gacha_type
            ON CONFLICT (account_id, banner_id, gacha_type) DO UPDATE SET
                total_pulls = trainer_gacha_banner_summary.total_pulls + EXCLUDED.total_pulls,
                rarity_3_pulls = trainer_gacha_banner_summary.rarity_3_pulls + EXCLUDED.rarity_3_pulls,
                rarity_2_pulls = trainer_gacha_banner_summary.rarity_2_pulls + EXCLUDED.rarity_2_pulls,
                rarity_1_pulls = trainer_gacha_banner_summary.rarity_1_pulls + EXCLUDED.rarity_1_pulls,
                pickup_pulls = trainer_gacha_banner_summary.pickup_pulls + EXCLUDED.pickup_pulls,
                free_pulls = trainer_gacha_banner_summary.free_pulls + EXCLUDED.free_pulls,
                last_pulled_at = GREATEST(trainer_gacha_banner_summary.last_pulled_at, EXCLUDED.last_pulled_at),
                updated_at = NOW()
        )
        SELECT COUNT(*)::bigint FROM inserted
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
    .fetch_one(&mut *tx)
    .await?;

    let total: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(total_pulls), 0)::bigint FROM trainer_gacha_banner_summary WHERE account_id = $1",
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

pub fn runLogZstKey(prefix: &str) -> String {
    format!("{}/log.json.zst", prefix.trim_end_matches('/'))
}

pub fn runJsonlKey(prefix: &str) -> String {
    format!("{}.jsonl", prefix.trim_end_matches('/'))
}

pub fn runPackingJsonlKey(prefix: &str) -> String {
    format!("{}.packing.jsonl", prefix.trim_end_matches('/'))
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
            let payload = if item.get("home").is_none() && item.get("events").is_none() {
                item.get("payload")
                    .filter(|v| v.is_object())
                    .unwrap_or(item)
                    .clone()
            } else {
                item.clone()
            };
            out.push(TrainingTurnInput {
                turn: turn_num,
                capture_id,
                captured_at,
                payload,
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

async fn uploadZstdJson(
    client: &R2Client,
    key: &str,
    value: &serde_json::Value,
    level: i32,
) -> Result<i64> {
    let json_bytes = serde_json::to_vec(value)
        .map_err(|e| AppError::Internal(format!("Failed to serialize R2 JSON: {e}")))?;
    let packed = r2ZstdBytes(&json_bytes, level)
        .map_err(|e| AppError::Internal(format!("Failed to zstd-compress R2 JSON: {e}")))?;
    let size = packed.len() as i64;
    client
        .putObject(client.runsBucket(), key, packed, ZSTD_CONTENT_TYPE, None)
        .await
        .map_err(|e| {
            tracing::error!("R2 putObject failed for {key}: {e:?}");
            AppError::ServiceUnavailable(format!("R2 upload failed: {e}"))
        })?;
    Ok(size)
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

pub(crate) fn shouldIgnoreRunUpdate(existing_status: Option<&str>, incoming_status: &str) -> bool {
    existing_status == Some("completed") && incoming_status != "completed"
}

pub(crate) fn mergeLocalArchiveSummary(
    summary_metrics: serde_json::Value,
    is_local_archive: bool,
) -> serde_json::Value {
    if !is_local_archive {
        return summary_metrics;
    }
    match summary_metrics {
        serde_json::Value::Object(mut map) => {
            map.insert(
                "import_source".to_string(),
                serde_json::Value::String("local_archive".to_string()),
            );
            serde_json::Value::Object(map)
        }
        _ => serde_json::json!({ "import_source": "local_archive" }),
    }
}

/// Computes exact saved turn numbers, `turn_count`, and `last_turn` without listing R2.
/// Tracks unique turns in `saved_turns` so out-of-order backfills, gaps, overlaps, and retries
/// all produce exact counts. Pre-migration runs with empty `existing_saved_turns` and positive
/// `existing_turn_count` keep `saved_turns` empty so their prior count is never under-reported.
pub(crate) fn resolveTurnCounts(
    existing_saved_turns: &[i16],
    existing_turn_count: i32,
    existing_last_turn: i32,
    uploaded_turns: &BTreeSet<i32>,
    reported_turn_count: i32,
    reported_last_turn: i32,
) -> (Vec<i16>, i32, i32) {
    let valid_uploaded: BTreeSet<i16> = uploaded_turns
        .iter()
        .copied()
        .filter(|&t| (1..=999).contains(&t))
        .map(|t| t as i16)
        .collect();
    let batch_max = valid_uploaded
        .iter()
        .next_back()
        .copied()
        .map(i32::from)
        .unwrap_or(0);
    let last_turn = existing_last_turn.max(batch_max).max(reported_last_turn);

    let is_legacy_untracked = existing_saved_turns.is_empty() && existing_turn_count > 0;
    if is_legacy_untracked && (valid_uploaded.len() as i32) < existing_turn_count {
        let next_turn = existing_last_turn.clamp(0, 999) as i16 + 1;
        let new_beyond_last = valid_uploaded.range(next_turn..).count() as i32;
        let raw_count = existing_turn_count
            .saturating_add(new_beyond_last)
            .max(reported_turn_count);
        let turn_count = if last_turn > 0 {
            raw_count.min(last_turn)
        } else {
            raw_count
        };
        return (Vec::new(), turn_count, last_turn);
    }

    let mut merged: BTreeSet<i16> = existing_saved_turns
        .iter()
        .copied()
        .filter(|&t| (1..=999).contains(&t))
        .collect();
    merged.extend(valid_uploaded);

    let saved_turns: Vec<i16> = merged.into_iter().collect();
    let turn_count = if saved_turns.is_empty() {
        let raw = existing_turn_count.max(reported_turn_count);
        if last_turn > 0 {
            raw.min(last_turn)
        } else {
            raw
        }
    } else {
        saved_turns.len() as i32
    };

    (saved_turns, turn_count, last_turn)
}

#[derive(sqlx::FromRow)]
struct ExistingTrainingRunState {
    account_id: String,
    run_mode: String,
    status: String,
    has_turn_log: bool,
    turn_count: i32,
    last_turn: Option<i32>,
    saved_turns: Vec<i16>,
    r2_key: Option<String>,
    r2_prefix: Option<String>,
    r2_turns_prefix: Option<String>,
    r2_size_bytes: Option<i64>,
    rollup_counted: bool,
}

fn runOwnedByAnotherAccount() -> AppError {
    AppError::BadRequest("run_id already exists for another account".into())
}

/// Loads the stored run, rejecting a run_id that belongs to a different account.
async fn fetchExistingRunState(
    db: impl sqlx::PgExecutor<'_>,
    account_id: &str,
    run_id: Uuid,
) -> Result<Option<ExistingTrainingRunState>> {
    let row = sqlx::query_as::<_, ExistingTrainingRunState>(
        r#"
        SELECT account_id, run_mode, status, has_turn_log, turn_count, last_turn, saved_turns,
               r2_key, r2_prefix, r2_turns_prefix, r2_size_bytes, rollup_counted
        FROM training_runs
        WHERE run_id = $1
        "#,
    )
    .bind(run_id)
    .fetch_optional(db)
    .await?;

    if row.as_ref().is_some_and(|run| run.account_id != account_id) {
        return Err(runOwnedByAnotherAccount());
    }

    Ok(row)
}

async fn incrementRunRollup(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    delta: RunRollupDelta<'_>,
) -> Result<()> {
    let rank_val = delta.rank_score.unwrap_or(0).max(0);
    let luck_add = delta.luck_score.unwrap_or(0.0);
    let luck_inc = if delta.luck_score.is_some() { 1i64 } else { 0i64 };
    let sparks_3star = delta.sparks_3star_count.max(0);
    let blue_3star = i64::from(delta.blue_stars == Some(3));
    let blue_recorded = i64::from(delta.blue_stars.is_some());
    let pink_3star = i64::from(delta.pink_stars == Some(3));
    let pink_recorded = i64::from(delta.pink_stars.is_some());

    sqlx::query(
        r#"
        INSERT INTO trainer_run_region_rollup (
            account_id, region, scenario_id, run_mode, run_count, best_rank_score,
            rank_score_sum, total_sparks_3star, luck_score_sum, luck_score_count,
            blue_3star_count, blue_recorded_count, pink_3star_count, pink_recorded_count,
            last_run_at, updated_at
        ) VALUES (
            $1, $2, $3, $4, 1, $5,
            $5, $6, $7, $8,
            $9, $10, $11, $12,
            $13, NOW()
        )
        ON CONFLICT (account_id, region, scenario_id, run_mode) DO UPDATE SET
            run_count = trainer_run_region_rollup.run_count + 1,
            best_rank_score = GREATEST(trainer_run_region_rollup.best_rank_score, EXCLUDED.best_rank_score),
            rank_score_sum = trainer_run_region_rollup.rank_score_sum + EXCLUDED.rank_score_sum,
            total_sparks_3star = trainer_run_region_rollup.total_sparks_3star + EXCLUDED.total_sparks_3star,
            luck_score_sum = trainer_run_region_rollup.luck_score_sum + EXCLUDED.luck_score_sum,
            luck_score_count = trainer_run_region_rollup.luck_score_count + EXCLUDED.luck_score_count,
            blue_3star_count = trainer_run_region_rollup.blue_3star_count + EXCLUDED.blue_3star_count,
            blue_recorded_count = trainer_run_region_rollup.blue_recorded_count + EXCLUDED.blue_recorded_count,
            pink_3star_count = trainer_run_region_rollup.pink_3star_count + EXCLUDED.pink_3star_count,
            pink_recorded_count = trainer_run_region_rollup.pink_recorded_count + EXCLUDED.pink_recorded_count,
            last_run_at = GREATEST(trainer_run_region_rollup.last_run_at, EXCLUDED.last_run_at),
            updated_at = NOW()
        "#,
    )
    .bind(account_id)
    .bind(delta.region)
    .bind(delta.scenario_id)
    .bind(delta.run_mode)
    .bind(rank_val)
    .bind(sparks_3star)
    .bind(luck_add)
    .bind(luck_inc)
    .bind(blue_3star)
    .bind(blue_recorded)
    .bind(pink_3star)
    .bind(pink_recorded)
    .bind(delta.completed_at)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

pub async fn ingestTrainingRunTurns(
    db: &PgPool,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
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

    let has_run_doc_fields = req
        .final_stats
        .as_ref()
        .is_some_and(|v| v.as_object().is_some_and(|m| !m.is_empty()))
        || req
            .deck
            .as_ref()
            .is_some_and(|v| v.as_array().is_some_and(|a| !a.is_empty()))
        || req
            .summary_metrics
            .as_ref()
            .is_some_and(|v| v.as_object().is_some_and(|m| !m.is_empty()));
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

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::TrainingRuns).await? {
        return Ok(skippedResponse("training_runs"));
    }

    let existing = fetchExistingRunState(db, &account_id, req.run_id).await?;
    if let Some(ref ex) = existing {
        if ex.run_mode == "independent" {
            return Err(AppError::BadRequest(
                "independent runs cannot store turn logs".into(),
            ));
        }
    }

    let is_finished = existing.as_ref().is_some_and(|e| e.status == "completed");
    let log = run_check::load(db, &account_id, req.run_id).await;
    if let Some(ref ex) = existing {
        run_check::closeTurns(&mut turns, log.as_ref(), &ex.saved_turns, is_finished);
        if turns.is_empty() {
            return Ok(CompanionIngestResponse {
                status: "ok",
                skipped: false,
                reason: None,
                inserted: 0,
                updated: 0,
                deleted: 0,
                total: i64::from(ex.turn_count),
                id: Some(req.run_id),
                r2_key: ex.r2_key.clone(),
                r2_prefix: ex.r2_prefix.clone(),
                r2_turns_prefix: ex.r2_turns_prefix.clone(),
            });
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
    let mut uploaded_turns = BTreeSet::new();
    let mut batch_bytes = 0i64;

    let mut turn_docs = Vec::with_capacity(turns.len());
    for entry in &turns {
        uploaded_turns.insert(entry.turn);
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
        turn_docs.push((entry.turn, turn_doc));
    }

    let mut wrote_workdir = false;
    if let Some(wd) = work_dir.filter(|w| w.isConfigured()) {
        let mut jsonl_lines = Vec::with_capacity(turn_docs.len() + usize::from(has_run_doc_fields));
        for (_, turn_doc) in &turn_docs {
            let line = serde_json::to_vec(&serde_json::json!({ "turn_doc": turn_doc }))
                .map_err(|e| AppError::Internal(format!("Failed to serialize turn line: {e}")))?;
            jsonl_lines.push(line);
        }
        if has_run_doc_fields {
            let run_doc = serde_json::json!({
                "v": 2,
                "run_id": req.run_id,
                "account_id": account_id,
                "region": region,
                "scenario_id": req.scenario_id,
                "card_id": req.card_id,
                "run_mode": "manual",
                "status": "in_progress",
                "final_stats": final_stats,
                "deck": deck,
                "summary_metrics": summary_metrics,
                "started_at": started_at,
            });
            let line = serde_json::to_vec(&serde_json::json!({ "run_doc": run_doc }))
                .map_err(|e| AppError::Internal(format!("Failed to serialize run line: {e}")))?;
            jsonl_lines.push(line);
        }
        if wd
            .appendJsonlLines(&account_id, &runJsonlKey(&prefix), &jsonl_lines)
            .await
        {
            wrote_workdir = true;
            batch_bytes = jsonl_lines.iter().map(|l| (l.len() + 1) as i64).sum();
        }
    }

    if !wrote_workdir {
        let client = r2.ok_or_else(|| {
            AppError::ServiceUnavailable(
                "R2 storage is not configured for manual run turns".into(),
            )
        })?;
        for (turn, turn_doc) in &turn_docs {
            let key = runTurnKey(&turns_prefix, *turn);
            match uploadGzipJson(client, &key, turn_doc).await {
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
    }

    let deck_card_ids = extractDeckCardIds(&deck);
    let stats = extractFinalStats(&final_stats);

    let db_result: Result<(i32, bool)> = async {
        let mut tx = db.begin().await?;
        lockAccountIngest(&mut tx, &account_id).await?;

        let locked_existing = fetchExistingRunState(&mut *tx, &account_id, req.run_id).await?;
        if let Some(ref ex) = locked_existing {
            if ex.run_mode == "independent" {
                return Err(AppError::BadRequest(
                    "independent runs cannot store turn logs".into(),
                ));
            }
        }

        let prev_saved_turns = locked_existing
            .as_ref()
            .map(|e| e.saved_turns.as_slice())
            .unwrap_or(&[]);
        let prev_turn_count = locked_existing.as_ref().map(|e| e.turn_count).unwrap_or(0);
        let prev_last_turn = locked_existing
            .as_ref()
            .and_then(|e| e.last_turn)
            .unwrap_or(0);
        let (new_saved_turns, new_turn_count, new_last_turn) = resolveTurnCounts(
            prev_saved_turns,
            prev_turn_count,
            prev_last_turn,
            &uploaded_turns,
            0,
            0,
        );

        let written = sqlx::query(
            r#"
            INSERT INTO training_runs (
                run_id, account_id, card_id, scenario_id, region,
                run_mode, status, has_turn_log, turn_count, last_turn, saved_turns,
                r2_key, r2_prefix, r2_turns_prefix, r2_size_bytes,
                final_stats, deck, deck_card_ids,
                speed, stamina, power, guts, wit, total_stats,
                summary_metrics,
                visibility, share_scope, redact_trainer, rollup_counted, started_at, signed
            ) VALUES (
                $1, $2, $3, $4, $5,
                'manual', 'in_progress', TRUE, $6, $7, $8,
                $9, $10, $11, $12,
                $13, $14, $15,
                $16, $17, $18, $19, $20, $21,
                $22,
                'private', 'summary_only', FALSE, FALSE, $23, $24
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
                saved_turns = CASE
                    WHEN cardinality(EXCLUDED.saved_turns) > 0 THEN EXCLUDED.saved_turns
                    ELSE training_runs.saved_turns
                END,
                r2_key = training_runs.r2_key,
                r2_prefix = COALESCE(training_runs.r2_prefix, EXCLUDED.r2_prefix),
                r2_turns_prefix = COALESCE(training_runs.r2_turns_prefix, EXCLUDED.r2_turns_prefix),
                r2_size_bytes = COALESCE(training_runs.r2_size_bytes, 0) + COALESCE(EXCLUDED.r2_size_bytes, 0),
                final_stats = CASE
                    WHEN training_runs.status = 'completed' AND training_runs.final_stats <> '{}'::jsonb
                        THEN training_runs.final_stats
                    WHEN EXCLUDED.final_stats <> '{}'::jsonb THEN EXCLUDED.final_stats
                    ELSE training_runs.final_stats
                END,
                deck = CASE
                    WHEN training_runs.status = 'completed' AND jsonb_array_length(training_runs.deck) > 0
                        THEN training_runs.deck
                    WHEN jsonb_array_length(EXCLUDED.deck) > 0 THEN EXCLUDED.deck
                    ELSE training_runs.deck
                END,
                deck_card_ids = CASE
                    WHEN training_runs.status = 'completed' AND cardinality(training_runs.deck_card_ids) > 0
                        THEN training_runs.deck_card_ids
                    WHEN cardinality(EXCLUDED.deck_card_ids) > 0 THEN EXCLUDED.deck_card_ids
                    ELSE training_runs.deck_card_ids
                END,
                speed = CASE
                    WHEN training_runs.status = 'completed' AND training_runs.speed IS NOT NULL
                        THEN training_runs.speed
                    ELSE COALESCE(EXCLUDED.speed, training_runs.speed)
                END,
                stamina = CASE
                    WHEN training_runs.status = 'completed' AND training_runs.stamina IS NOT NULL
                        THEN training_runs.stamina
                    ELSE COALESCE(EXCLUDED.stamina, training_runs.stamina)
                END,
                power = CASE
                    WHEN training_runs.status = 'completed' AND training_runs.power IS NOT NULL
                        THEN training_runs.power
                    ELSE COALESCE(EXCLUDED.power, training_runs.power)
                END,
                guts = CASE
                    WHEN training_runs.status = 'completed' AND training_runs.guts IS NOT NULL
                        THEN training_runs.guts
                    ELSE COALESCE(EXCLUDED.guts, training_runs.guts)
                END,
                wit = CASE
                    WHEN training_runs.status = 'completed' AND training_runs.wit IS NOT NULL
                        THEN training_runs.wit
                    ELSE COALESCE(EXCLUDED.wit, training_runs.wit)
                END,
                total_stats = CASE
                    WHEN training_runs.status = 'completed' AND training_runs.total_stats IS NOT NULL
                        THEN training_runs.total_stats
                    ELSE COALESCE(EXCLUDED.total_stats, training_runs.total_stats)
                END,
                summary_metrics = CASE
                    WHEN training_runs.status = 'completed' AND training_runs.summary_metrics <> '{}'::jsonb
                        THEN training_runs.summary_metrics
                    WHEN EXCLUDED.summary_metrics <> '{}'::jsonb THEN EXCLUDED.summary_metrics
                    ELSE training_runs.summary_metrics
                END,
                -- One unsigned upload is enough to lose the mark, and nothing brings it back.
                signed = training_runs.signed AND EXCLUDED.signed,
                compaction_due = CASE
                    WHEN training_runs.status IN ('completed', 'abandoned') THEN NOW()
                    ELSE training_runs.compaction_due
                END,
                updated_at = NOW()
            WHERE training_runs.account_id = EXCLUDED.account_id
            "#,
        )
        .bind(req.run_id)
        .bind(&account_id)
        .bind(req.card_id)
        .bind(req.scenario_id)
        .bind(&region)
        .bind(new_turn_count)
        .bind(new_last_turn)
        .bind(&new_saved_turns)
        .bind(Option::<String>::None)
        .bind(&prefix)
        .bind(&turns_prefix)
        .bind(batch_bytes)
        .bind(&final_stats)
        .bind(&deck)
        .bind(&deck_card_ids)
        .bind(stats.speed)
        .bind(stats.stamina)
        .bind(stats.power)
        .bind(stats.guts)
        .bind(stats.wit)
        .bind(stats.total)
        .bind(&summary_metrics)
        .bind(started_at)
        .bind(req.is_signed)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        if written == 0 {
            return Err(runOwnedByAnotherAccount());
        }

        tx.commit().await?;
        Ok((new_turn_count, locked_existing.is_none()))
    }
    .await;

    let (new_turn_count, locked_is_new) = match db_result {
        Ok(res) => res,
        Err(err) => {
            if is_new_row {
                if let Some(client) = r2 {
                    for k in uploaded_keys {
                        let _ = client.deleteObject(client.runsBucket(), &k).await;
                    }
                }
            }
            return Err(err);
        }
    };

    if !is_finished {
        let build = (req.card_id, deck_card_ids.as_slice());
        run_check::noteTurns(db, req.run_id, log, &turns, build, req.seen_at.unwrap_or(now)).await;
    }

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: turns.len() as i64,
        updated: i64::from(!locked_is_new),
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
    work_dir: Option<&WorkDir>,
    user_id: Uuid,
    requested_account: Option<&str>,
    mut req: TrainingRunIngestRequest,
) -> Result<CompanionIngestResponse> {
    let region = normalizeRegion(&req.region)?;
    let status = normalizeRunStatus(req.status.as_deref())?;
    let is_local_archive = req.source.as_deref() == Some("local_archive");
    req.summary_metrics = mergeLocalArchiveSummary(req.summary_metrics, is_local_archive);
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

    if let Some(ref ex) = existing {
        if shouldIgnoreRunUpdate(Some(ex.status.as_str()), &status) {
            return Ok(CompanionIngestResponse {
                status: "ok",
                skipped: false,
                reason: None,
                inserted: 0,
                updated: 0,
                deleted: 0,
                total: 1,
                id: Some(run_id),
                r2_key: ex.r2_key.clone(),
                r2_prefix: ex.r2_prefix.clone(),
                r2_turns_prefix: ex.r2_turns_prefix.clone(),
            });
        }
    }

    let existing_is_completed = existing.as_ref().is_some_and(|e| e.status == "completed");
    let log = match req.run_mode {
        RunMode::Manual => run_check::load(db, &account_id, run_id).await,
        RunMode::Independent => None,
    };
    let now = Utc::now();
    let completed_at = req.completed_at.unwrap_or(now);
    let folder_ts = req.started_at.unwrap_or(completed_at);
    let month_bucket = folder_ts.format("%Y-%m").to_string();

    let (
        has_turn_log,
        r2_key,
        r2_prefix,
        r2_turns_prefix,
        r2_size_bytes,
        extracted_turns,
        uploaded_turn_keys,
        uploaded_turns,
    ) = match req.run_mode {
        RunMode::Manual => {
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

            let prev_saved_turns = existing
                .as_ref()
                .map(|e| e.saved_turns.as_slice())
                .unwrap_or(&[]);
            let mut total_size = existing.as_ref().and_then(|e| e.r2_size_bytes).unwrap_or(0);
            let mut uploaded_turn_keys = Vec::new();
            let mut extracted_turns = BTreeSet::new();
            let mut uploaded_turns = Vec::new();
            let mut turn_docs = Vec::new();

            if let Some(turn_log) = req.turn_log.as_ref().filter(|v| !v.is_null()) {
                let mut turns = extractTurnItemsFromTurnLog(turn_log);
                if !is_local_archive || existing_is_completed {
                    if let Some(ref ex) = existing {
                        run_check::closeTurns(&mut turns, log.as_ref(), &ex.saved_turns, true);
                    }
                }
                for entry in &turns {
                    extracted_turns.insert(entry.turn);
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
                    turn_docs.push((entry.turn, turn_doc));
                }
                uploaded_turns = turns;
            }

            let prev_turn_count = existing.as_ref().map(|e| e.turn_count).unwrap_or(0);
            let prev_last_turn = existing.as_ref().and_then(|e| e.last_turn).unwrap_or(0);
            let reported_turn_count = if extracted_turns.is_empty() {
                req.turn_count.unwrap_or(0)
            } else {
                0
            };
            let (_, meta_turn_count, meta_last_turn) = resolveTurnCounts(
                prev_saved_turns,
                prev_turn_count,
                prev_last_turn,
                &extracted_turns,
                reported_turn_count,
                req.last_turn.unwrap_or(0),
            );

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
                "turn_count": meta_turn_count,
                "last_turn": meta_last_turn,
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

            let mut wrote_workdir = false;
            if let Some(wd) = work_dir.filter(|w| w.isConfigured()) {
                let mut jsonl_lines = Vec::with_capacity(turn_docs.len() + 1);
                for (_, turn_doc) in &turn_docs {
                    let line = serde_json::to_vec(&serde_json::json!({ "turn_doc": turn_doc }))
                        .map_err(|e| {
                            AppError::Internal(format!("Failed to serialize turn line: {e}"))
                        })?;
                    jsonl_lines.push(line);
                }
                let run_line = serde_json::to_vec(&serde_json::json!({ "run_doc": meta_doc }))
                    .map_err(|e| {
                        AppError::Internal(format!("Failed to serialize run line: {e}"))
                    })?;
                jsonl_lines.push(run_line);

                if wd
                    .appendJsonlLines(&account_id, &runJsonlKey(&prefix), &jsonl_lines)
                    .await
                {
                    wrote_workdir = true;
                    total_size += jsonl_lines.iter().map(|l| (l.len() + 1) as i64).sum::<i64>();
                }
            }

            let stored_key = if wrote_workdir {
                existing.as_ref().and_then(|e| e.r2_key.clone())
            } else {
                let client = r2.ok_or_else(|| {
                    AppError::ServiceUnavailable(
                        "R2 storage is not configured for manual run logs".into(),
                    )
                })?;

                for (turn, turn_doc) in &turn_docs {
                    let key = runTurnKey(&turns_prefix, *turn);
                    let is_preexisting = prev_saved_turns.contains(&(*turn as i16));
                    match uploadGzipJson(client, &key, turn_doc).await {
                        Ok(size) => {
                            total_size += size;
                            if !is_preexisting {
                                uploaded_turn_keys.push(key);
                            }
                        }
                        Err(err) => {
                            for k in uploaded_turn_keys {
                                let _ = client.deleteObject(client.runsBucket(), &k).await;
                            }
                            return Err(err);
                        }
                    }
                }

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
                Some(meta_key)
            };

            (
                true,
                stored_key,
                Some(prefix),
                Some(turns_prefix),
                Some(total_size),
                extracted_turns,
                uploaded_turn_keys,
                uploaded_turns,
            )
        }
        RunMode::Independent => {
            let prefix = existing
                .as_ref()
                .and_then(|e| e.r2_prefix.clone())
                .unwrap_or_else(|| {
                    runFolderPrefix(&account_id, RunMode::Independent, &month_bucket, run_id)
                });
            let log_zst_key = runLogZstKey(&prefix);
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
                let log_doc = serde_json::json!({
                    "v": 3,
                    "run_id": run_id,
                    "account_id": account_id,
                    "region": region,
                    "scenario_id": req.scenario_id,
                    "run_mode": "independent",
                    "turn_count": 0,
                    "turns": [],
                    "run": meta_doc,
                });
                let log_size =
                    uploadZstdJson(client, &log_zst_key, &log_doc, ARCHIVE_ZSTD_LEVEL).await?;
                uploaded_size = Some(log_size);
                stored_key = Some(log_zst_key);
            }

            (
                false,
                stored_key,
                Some(prefix),
                None,
                uploaded_size,
                BTreeSet::new(),
                Vec::new(),
                Vec::new(),
            )
        }
    };

    let is_new_row = existing.is_none();
    let deck_card_ids = extractDeckCardIds(&req.deck);
    let stats = extractFinalStats(&req.final_stats);
    let (blue_stars, pink_stars) = extractSparkStars(&req.sparks);
    let compaction_due = (req.run_mode == RunMode::Manual
        && matches!(status.as_str(), "completed" | "abandoned")
        && has_turn_log)
        .then_some(now + chrono::Duration::minutes(10));

    enum TrainingRunDbOutcome {
        Written { is_new_row: bool },
        IgnoredCompleted(ExistingTrainingRunState),
    }

    let db_result: Result<TrainingRunDbOutcome> = async {
        let mut tx = db.begin().await?;
        lockAccountIngest(&mut tx, &account_id).await?;

        let locked_existing = fetchExistingRunState(&mut *tx, &account_id, run_id).await?;
        if let Some(ref ex) = locked_existing {
            if ex.run_mode != req_mode_str {
                return Err(AppError::BadRequest(format!(
                    "run_id {run_id} already exists with run_mode '{}' and cannot change to '{req_mode_str}'",
                    ex.run_mode
                )));
            }
            if shouldIgnoreRunUpdate(Some(ex.status.as_str()), &status) {
                tx.commit().await?;
                return Ok(TrainingRunDbOutcome::IgnoredCompleted(
                    locked_existing.unwrap(),
                ));
            }
        }

        let locked_is_new_row = locked_existing.is_none();
        let was_counted = locked_existing.as_ref().is_some_and(|e| e.rollup_counted);
        let should_count_rollup = !was_counted && status == "completed";
        let next_rollup_counted = was_counted || should_count_rollup;
        let (saved_turns, turn_count, last_turn) = match req.run_mode {
            RunMode::Manual => {
                let prev_saved_turns = locked_existing
                    .as_ref()
                    .map(|e| e.saved_turns.as_slice())
                    .unwrap_or(&[]);
                let prev_turn_count = locked_existing.as_ref().map(|e| e.turn_count).unwrap_or(0);
                let prev_last_turn = locked_existing
                    .as_ref()
                    .and_then(|e| e.last_turn)
                    .unwrap_or(0);
                let reported_turn_count = if extracted_turns.is_empty() {
                    req.turn_count.unwrap_or(0)
                } else {
                    0
                };
                let (saved, count, last) = resolveTurnCounts(
                    prev_saved_turns,
                    prev_turn_count,
                    prev_last_turn,
                    &extracted_turns,
                    reported_turn_count,
                    req.last_turn.unwrap_or(0),
                );
                (saved, count, (last > 0).then_some(last))
            }
            RunMode::Independent => (Vec::new(), 0, None),
        };

        let (mut talent_level, mut final_skill_ids, mut deck_limit_breaks) = (
            None::<i16>,
            None::<Vec<i32>>,
            extractDeckLimitBreaks(&req.deck, req.card_id, req.scenario_id, &req.summary_metrics, None),
        );
        if status == "completed" {
            if let (Some(tcid), Some(cid)) = (
                req.trained_chara_id.filter(|&id| id > 0),
                req.card_id.filter(|&id| id > 0),
            ) {
                #[derive(sqlx::FromRow)]
                struct VetBuild {
                    talent_level: Option<i32>,
                    skill_array: serde_json::Value,
                    support_card_list: serde_json::Value,
                }
                if let Some(vet) = sqlx::query_as::<_, VetBuild>(
                    r#"
                    SELECT talent_level, skill_array, support_card_list
                    FROM veteran_characters
                    WHERE account_id = $1 AND trained_chara_id = $2
                      AND card_id = $3 AND scenario_id = $4
                      AND ($5::bigint IS NULL OR rank_score IS NULL OR rank_score = $5)
                    "#,
                )
                .bind(&account_id)
                .bind(tcid)
                .bind(cid)
                .bind(req.scenario_id)
                .bind(req.rank_score)
                .fetch_optional(&mut *tx)
                .await?
                {
                    talent_level = vet
                        .talent_level
                        .filter(|v| (1..=5).contains(v))
                        .map(|v| v as i16);
                    final_skill_ids = extractFinalSkillIds(Some(&vet.skill_array));
                    deck_limit_breaks = extractDeckLimitBreaks(
                        &req.deck,
                        req.card_id,
                        req.scenario_id,
                        &req.summary_metrics,
                        Some(&vet.support_card_list),
                    )
                    .or(deck_limit_breaks);
                }
            }
        }

        let written = sqlx::query(
            r#"
            INSERT INTO training_runs (
                run_id, account_id, trained_chara_id, card_id, scenario_id, region,
                run_mode, status, has_turn_log, turn_count, last_turn, saved_turns,
                r2_key, r2_prefix, r2_turns_prefix, r2_size_bytes,
                rank_score, luck_score, final_stats, deck, deck_card_ids, deck_limit_breaks,
                speed, stamina, power, guts, wit, total_stats,
                blue_stars, pink_stars, talent_level, final_skill_ids,
                parents, sparks, summary_metrics, compaction_due,
                visibility, share_scope, redact_trainer, rollup_counted, started_at, completed_at,
                signed
            ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9, $10, $11, $12,
                $13, $14, $15, $16,
                $17, $18, $19, $20, $21, $22,
                $23, $24, $25, $26, $27, $28,
                $29, $30, $31, $32,
                $33, $34, $35, $36,
                'private', 'summary_only', FALSE, $37, $38, $39, $40
            )
            ON CONFLICT (run_id) DO UPDATE SET
                trained_chara_id = COALESCE(EXCLUDED.trained_chara_id, training_runs.trained_chara_id),
                card_id = COALESCE(EXCLUDED.card_id, training_runs.card_id),
                region = EXCLUDED.region,
                status = CASE
                    WHEN training_runs.status = 'completed' THEN 'completed'
                    ELSE EXCLUDED.status
                END,
                has_turn_log = training_runs.has_turn_log OR EXCLUDED.has_turn_log,
                turn_count = GREATEST(training_runs.turn_count, EXCLUDED.turn_count),
                last_turn = GREATEST(COALESCE(training_runs.last_turn, 0), COALESCE(EXCLUDED.last_turn, 0)),
                saved_turns = CASE
                    WHEN cardinality(EXCLUDED.saved_turns) > 0 THEN EXCLUDED.saved_turns
                    ELSE training_runs.saved_turns
                END,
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
                deck_card_ids = CASE
                    WHEN cardinality(EXCLUDED.deck_card_ids) > 0 THEN EXCLUDED.deck_card_ids
                    ELSE training_runs.deck_card_ids
                END,
                deck_limit_breaks = COALESCE(EXCLUDED.deck_limit_breaks, training_runs.deck_limit_breaks),
                speed = COALESCE(EXCLUDED.speed, training_runs.speed),
                stamina = COALESCE(EXCLUDED.stamina, training_runs.stamina),
                power = COALESCE(EXCLUDED.power, training_runs.power),
                guts = COALESCE(EXCLUDED.guts, training_runs.guts),
                wit = COALESCE(EXCLUDED.wit, training_runs.wit),
                total_stats = COALESCE(EXCLUDED.total_stats, training_runs.total_stats),
                blue_stars = COALESCE(EXCLUDED.blue_stars, training_runs.blue_stars),
                pink_stars = COALESCE(EXCLUDED.pink_stars, training_runs.pink_stars),
                talent_level = COALESCE(EXCLUDED.talent_level, training_runs.talent_level),
                final_skill_ids = COALESCE(EXCLUDED.final_skill_ids, training_runs.final_skill_ids),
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
                compaction_due = COALESCE(EXCLUDED.compaction_due, training_runs.compaction_due),
                rollup_counted = training_runs.rollup_counted OR EXCLUDED.rollup_counted,
                started_at = COALESCE(training_runs.started_at, EXCLUDED.started_at),
                completed_at = EXCLUDED.completed_at,
                -- One unsigned upload is enough to lose the mark, and nothing brings it back.
                signed = training_runs.signed AND EXCLUDED.signed,
                updated_at = NOW()
            WHERE training_runs.account_id = EXCLUDED.account_id
              AND NOT (training_runs.status = 'completed' AND EXCLUDED.status <> 'completed')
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
        .bind(&saved_turns)
        .bind(&r2_key)
        .bind(&r2_prefix)
        .bind(&r2_turns_prefix)
        .bind(r2_size_bytes)
        .bind(req.rank_score)
        .bind(req.luck_score)
        .bind(&req.final_stats)
        .bind(&req.deck)
        .bind(&deck_card_ids)
        .bind(&deck_limit_breaks)
        .bind(stats.speed)
        .bind(stats.stamina)
        .bind(stats.power)
        .bind(stats.guts)
        .bind(stats.wit)
        .bind(stats.total)
        .bind(blue_stars)
        .bind(pink_stars)
        .bind(talent_level)
        .bind(&final_skill_ids)
        .bind(&req.parents)
        .bind(&req.sparks)
        .bind(&req.summary_metrics)
        .bind(compaction_due)
        .bind(next_rollup_counted)
        .bind(req.started_at)
        .bind(completed_at)
        .bind(req.is_signed)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        // Zero rows means another account owns the run (an error) or it was completed meanwhile (ignored).
        if written == 0 {
            if let Some(ex) = fetchExistingRunState(&mut *tx, &account_id, run_id).await? {
                tx.commit().await?;
                return Ok(TrainingRunDbOutcome::IgnoredCompleted(ex));
            }
            return Err(runOwnedByAnotherAccount());
        }

        if should_count_rollup {
            incrementRunRollup(
                &mut tx,
                &account_id,
                RunRollupDelta {
                    region: &region,
                    scenario_id: req.scenario_id,
                    run_mode: req_mode_str,
                    rank_score: req.rank_score,
                    luck_score: req.luck_score,
                    sparks_3star_count: req.sparks_3star_count,
                    blue_stars,
                    pink_stars,
                    completed_at,
                },
            )
            .await?;
        }

        tx.commit().await?;
        Ok(TrainingRunDbOutcome::Written {
            is_new_row: locked_is_new_row,
        })
    }
    .await;

    let outcome = match db_result {
        Ok(outcome) => outcome,
        Err(err) => {
            if is_new_row {
                if let Some(client) = r2 {
                    if let Some(key) = r2_key.as_deref() {
                        let _ = client.deleteObject(client.runsBucket(), key).await;
                    }
                    for key in &uploaded_turn_keys {
                        let _ = client.deleteObject(client.runsBucket(), key).await;
                    }
                }
            }
            return Err(err);
        }
    };

    if matches!(outcome, TrainingRunDbOutcome::Written { .. }) {
        let log =
            if is_local_archive && req.run_mode == RunMode::Manual && !uploaded_turns.is_empty() {
                let build = (req.card_id, deck_card_ids.as_slice());
                run_check::noteArchiveTurns(
                    db,
                    run_id,
                    log,
                    existing_is_completed,
                    &uploaded_turns,
                    build,
                    completed_at,
                )
                .await
            } else {
                log
            };
        if status == "completed" {
            let result = RunResult {
                stats: [
                    stats.speed,
                    stats.stamina,
                    stats.power,
                    stats.guts,
                    stats.wit,
                ]
                .into_iter()
                .collect::<Option<Vec<_>>>()
                .and_then(|stats| stats.try_into().ok())
                .map(|stats: [i16; 5]| stats.map(i32::from)),
                rating: req.rank_score,
                card_id: req.card_id,
                deck: deck_card_ids,
            };
            if is_local_archive {
                run_check::noteArchiveResult(db, run_id, log, &result).await;
            } else {
                run_check::noteResult(db, run_id, log, &result).await;
            }
        }
    }

    match outcome {
        TrainingRunDbOutcome::IgnoredCompleted(ex) => Ok(CompanionIngestResponse {
            status: "ok",
            skipped: false,
            reason: None,
            inserted: 0,
            updated: 0,
            deleted: 0,
            total: 1,
            id: Some(run_id),
            r2_key: ex.r2_key,
            r2_prefix: ex.r2_prefix,
            r2_turns_prefix: ex.r2_turns_prefix,
        }),
        TrainingRunDbOutcome::Written { is_new_row } => Ok(CompanionIngestResponse {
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
        }),
    }
}

fn normalizeReplayRaceKind(race_kind: &str, race_id: Option<i64>, cm_id: Option<i32>) -> &str {
    if race_kind == "room_match"
        && (cm_id.is_some_and(|id| id > 0)
            || race_id.is_some_and(|id| (600_000..610_000).contains(&id)))
    {
        "cm"
    } else {
        race_kind
    }
}

const SCENARIO_KEYS: &[&str] = &[
    "race_scenario",
    "raceScenario",
    "simDataBase64",
    "<SimDataBase64>k__BackingField",
];

pub(super) fn stripRaceScenarios(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            for key in SCENARIO_KEYS {
                map.remove(*key);
            }
            for child in map.values_mut() {
                stripRaceScenarios(child);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                stripRaceScenarios(item);
            }
        }
        _ => {}
    }
}

pub(super) fn hasAnyRaceScenario(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(map) => {
            if SCENARIO_KEYS.iter().any(|k| {
                map.get(*k)
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .is_some_and(|s| !s.is_empty())
            }) {
                return true;
            }
            map.values().any(hasAnyRaceScenario)
        }
        serde_json::Value::Array(items) => items.iter().any(hasAnyRaceScenario),
        _ => false,
    }
}

fn extractFieldI64(sources: &[&serde_json::Value], keys: &[&str]) -> Option<i64> {
    for src in sources {
        let Some(obj) = src.as_object() else {
            continue;
        };
        for key in keys {
            if let Some(val) = obj.get(*key) {
                if let Some(n) = val
                    .as_i64()
                    .or_else(|| val.as_u64().and_then(|u| i64::try_from(u).ok()))
                    .or_else(|| val.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
                {
                    return Some(n);
                }
            }
        }
    }
    None
}

fn extractReplayMeta(req: &RaceReplayIngestRequest) -> (Option<i16>, Option<i16>, Option<i64>, Option<i32>, Option<i32>) {
    let payload = &req.replay_payload;
    let data = payload
        .get("data")
        .filter(|v| v.is_object())
        .unwrap_or(payload);
    let room = data
        .get("room_info")
        .or_else(|| data.get("roomInfo"))
        .unwrap_or(&serde_json::Value::Null);
    let course_set = data
        .get("race_course_set")
        .or_else(|| data.get("raceCourseSet"))
        .or_else(|| room.get("race_course_set"))
        .or_else(|| room.get("raceCourseSet"))
        .unwrap_or(&serde_json::Value::Null);
    let sources = [data, room, payload, &req.summary];

    let round_no = req
        .round_no
        .or_else(|| {
            extractFieldI64(&sources, &["round_no", "roundNo"])
                .and_then(|v| i16::try_from(v).ok())
        })
        .filter(|&r| (1..=3).contains(&r));
    let race_num = req
        .race_num
        .or_else(|| {
            extractFieldI64(&sources, &["race_num", "raceNum"])
                .and_then(|v| i16::try_from(v).ok())
        })
        .filter(|&n| (1..=40).contains(&n));
    let room_id = req
        .room_id
        .or_else(|| extractFieldI64(&sources, &["room_id", "roomId"]))
        .filter(|&id| id > 0);
    let course_id = req
        .course_id
        .or_else(|| {
            extractFieldI64(&[course_set], &["id", "Id", "<Id>k__BackingField"])
                .or_else(|| {
                    extractFieldI64(
                        &sources,
                        &["course_id", "courseId", "CourseId", "<CourseId>k__BackingField"],
                    )
                })
                .and_then(|v| i32::try_from(v).ok())
        })
        .filter(|&id| id > 0);
    let random_seed = req.random_seed.or_else(|| {
        let raw = extractFieldI64(
            &sources,
            &["random_seed", "randomSeed", "<RandomSeed>k__BackingField"],
        )?;
        i32::try_from(raw)
            .ok()
            .or_else(|| u32::try_from(raw).ok().map(|u| u as i32))
    });
    (round_no, race_num, room_id, course_id, random_seed)
}

enum ReplayRecordingTarget {
    None,
    WorkDir,
    R2,
}

async fn deleteUploadedReplayRecording(
    target: ReplayRecordingTarget,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
    key: Option<&str>,
) {
    let Some(key) = key else {
        return;
    };
    match target {
        ReplayRecordingTarget::None => {}
        ReplayRecordingTarget::WorkDir => {
            if let Some(wd) = work_dir {
                let _ = wd.deleteFile("replays", key).await;
            }
        }
        ReplayRecordingTarget::R2 => {
            if let Some(client) = r2 {
                let _ = client.deleteObject(client.replaysBucket(), key).await;
            }
        }
    }
}

async fn storeRaceSetup(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    replay_id: Uuid,
    setup_json: &serde_json::Value,
) -> Result<()> {
    let has_race_setups: bool = sqlx::query_scalar("SELECT to_regclass('race_setups') IS NOT NULL")
        .fetch_one(&mut **tx)
        .await?;
    if !has_race_setups {
        return Ok(());
    }

    let has_dicts: bool =
        sqlx::query_scalar("SELECT to_regclass('race_dictionaries') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await?;
    let newest_dict: Option<(i16, Vec<u8>)> = if has_dicts {
        sqlx::query_as(
            "SELECT dictionary_id, data FROM race_dictionaries ORDER BY dictionary_id DESC LIMIT 1",
        )
        .fetch_optional(&mut **tx)
        .await?
    } else {
        None
    };
    let (dict_id, dict_bytes) = match newest_dict {
        Some((id, bytes)) => (Some(id), Some(bytes)),
        None => (None, None),
    };

    let packed = match replay_setup::packAndVerifySetup(setup_json, dict_bytes.as_deref()) {
        Ok(bytes) => bytes,
        Err(err) => {
            tracing::error!(
                %replay_id,
                error = %err,
                "Compressed setup verification failed; skipping race_setups insert"
            );
            return Ok(());
        }
    };

    sqlx::query(
        r#"
        INSERT INTO race_setups (replay_id, format, dictionary_id, setup)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (replay_id) DO NOTHING
        "#,
    )
    .bind(replay_id)
    .bind(SETUP_FORMAT_ZSTD)
    .bind(dict_id)
    .bind(packed)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

pub async fn ingestRaceReplay(
    db: &PgPool,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
    career_races_enabled: bool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: RaceReplayIngestRequest,
) -> Result<CompanionIngestResponse> {
    if req.race_kind.trim().eq_ignore_ascii_case("career") {
        return career_races::ingestCareerRace(
            db,
            r2,
            work_dir,
            career_races_enabled,
            user_id,
            requested_account,
            req,
        )
        .await;
    }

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

    let sent_id = req.replay_id.unwrap_or_else(Uuid::new_v4);
    let own_id = race_check::ownReplayId(sent_id, &account_id);
    let existing: Vec<(Uuid, String, Option<String>)> = sqlx::query_as(
        "SELECT replay_id, account_id, r2_key FROM race_replays WHERE replay_id IN ($1, $2)",
    )
    .bind(sent_id)
    .bind(own_id)
    .fetch_all(db)
    .await?;
    let replay_id = if existing.is_empty() { sent_id } else { own_id };
    if let Some((replay_id, _, existing_r2_key)) = existing
        .into_iter()
        .find(|(_, existing_account, _)| *existing_account == account_id)
    {
        return Ok(CompanionIngestResponse {
            status: "ok",
            skipped: false,
            reason: None,
            inserted: 0,
            updated: 0,
            deleted: 0,
            total: 1,
            id: Some(replay_id),
            r2_key: existing_r2_key,
            r2_prefix: None,
            r2_turns_prefix: None,
        });
    }

    let recorded_at = req.recorded_at.unwrap_or_else(Utc::now);
    let has_scenario = hasAnyRaceScenario(&req.replay_payload);
    let (round_no, race_num, room_id, course_id, random_seed) = extractReplayMeta(&req);
    let mut setup_json = req.replay_payload.clone();
    stripRaceScenarios(&mut setup_json);

    let (r2_key, size, sim_status, recording_target) = if has_scenario {
        let month_bucket = recorded_at.format("%Y-%m");
        let json_bytes = serde_json::to_vec(&req.replay_payload)
            .map_err(|e| AppError::Internal(format!("Failed to serialize replay: {e}")))?;

        if let Some(wd) = work_dir.filter(|w| w.isConfigured()) {
            let key = format!("u/{account_id}/{month_bucket}/{replay_id}.json.zst");
            let zstd_bytes = zstdBytes(&json_bytes, WORK_DIR_ZSTD_LEVEL)
                .map_err(|e| AppError::Internal(format!("Failed to zstd-compress replay: {e}")))?;
            let zstd_size = zstd_bytes.len() as i64;

            if wd.writeReplay(&account_id, &key, &zstd_bytes).await {
                (
                    Some(key),
                    Some(zstd_size),
                    "pending",
                    ReplayRecordingTarget::WorkDir,
                )
            } else {
                let client = r2.ok_or_else(|| {
                    AppError::ServiceUnavailable(
                        "R2 storage is not configured for race replays".into(),
                    )
                })?;
                client
                    .putObject(
                        client.replaysBucket(),
                        &key,
                        zstd_bytes,
                        REPLAY_ZSTD_CONTENT_TYPE,
                        None,
                    )
                    .await
                    .map_err(|e| {
                        tracing::error!("R2 putObject failed for {key}: {e:?}");
                        AppError::ServiceUnavailable(format!("R2 upload failed: {e}"))
                    })?;
                (
                    Some(key),
                    Some(zstd_size),
                    "pending",
                    ReplayRecordingTarget::R2,
                )
            }
        } else {
            let client = r2.ok_or_else(|| {
                AppError::ServiceUnavailable("R2 storage is not configured for race replays".into())
            })?;
            let key = format!("u/{account_id}/{month_bucket}/{replay_id}.json.gz");
            let gz_bytes = gzipBytes(&json_bytes)
                .map_err(|e| AppError::Internal(format!("Failed to gzip replay: {e}")))?;
            let gz_size = gz_bytes.len() as i64;

            client
                .putObject(
                    client.replaysBucket(),
                    &key,
                    gz_bytes,
                    "application/json",
                    Some("gzip"),
                )
                .await
                .map_err(|e| {
                    tracing::error!("R2 putObject failed for {key}: {e:?}");
                    AppError::ServiceUnavailable(format!("R2 upload failed: {e}"))
                })?;
            (
                Some(key),
                Some(gz_size),
                "pending",
                ReplayRecordingTarget::R2,
            )
        }
    } else {
        (None, None, "setup_only", ReplayRecordingTarget::None)
    };

    let db_result: Result<u64> = async {
        let mut tx = db.begin().await?;
        lockAccountIngest(&mut tx, &account_id).await?;

        let normalized_race_kind =
            normalizeReplayRaceKind(&req.race_kind, req.race_id, req.cm_id);

        let inserted = match sqlx::query(
            r#"
            INSERT INTO race_replays (
                replay_id, account_id, race_kind, race_id, cm_id,
                round_no, race_num, room_id, course_id, random_seed,
                setup_json, sim_status, r2_key, r2_size_bytes,
                summary, visibility, redact_trainer, recorded_at, signed
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, 'private', FALSE, $16, $17)
            ON CONFLICT (replay_id) DO NOTHING
            "#,
        )
        .bind(replay_id)
        .bind(&account_id)
        .bind(normalized_race_kind)
        .bind(req.race_id)
        .bind(req.cm_id)
        .bind(round_no)
        .bind(race_num)
        .bind(room_id)
        .bind(course_id)
        .bind(random_seed)
        .bind(&setup_json)
        .bind(sim_status)
        .bind(&r2_key)
        .bind(size)
        .bind(&req.summary)
        .bind(recorded_at)
        .bind(req.is_signed)
        .execute(&mut *tx)
        .await
        {
            Ok(res) => res.rows_affected(),
            Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
                let fallback_key = r2_key.as_deref().ok_or_else(|| {
                    AppError::ServiceUnavailable(
                        "Database migration pending for setup-only race replays".into(),
                    )
                })?;
                sqlx::query(
                    r#"
                    INSERT INTO race_replays (
                        replay_id, account_id, race_kind, race_id, cm_id,
                        r2_key, r2_size_bytes, summary, visibility, redact_trainer, recorded_at
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'private', FALSE, $9)
                    ON CONFLICT (replay_id) DO NOTHING
                    "#,
                )
                .bind(replay_id)
                .bind(&account_id)
                .bind(normalized_race_kind)
                .bind(req.race_id)
                .bind(req.cm_id)
                .bind(fallback_key)
                .bind(size)
                .bind(&req.summary)
                .bind(recorded_at)
                .execute(&mut *tx)
                .await?
                .rows_affected()
            }
            Err(err) => return Err(err.into()),
        };

        if inserted > 0 {
            storeRaceSetup(&mut tx, replay_id, &setup_json).await?;
        }

        tx.commit().await?;
        Ok(inserted)
    }
    .await;

    let inserted = match db_result {
        Ok(rows) => rows,
        Err(err) => {
            deleteUploadedReplayRecording(recording_target, r2, work_dir, r2_key.as_deref()).await;
            return Err(err);
        }
    };
    if inserted == 0 {
        let owner: Option<String> =
            sqlx::query_scalar("SELECT account_id FROM race_replays WHERE replay_id = $1")
                .bind(replay_id)
                .fetch_optional(db)
                .await?;
        if owner.is_some_and(|owner| owner != account_id) {
            deleteUploadedReplayRecording(recording_target, r2, work_dir, r2_key.as_deref()).await;
            return Err(AppError::ServiceUnavailable(
                "This race is being stored right now".into(),
            ));
        }
    }
    race_check::noteRace(db, &account_id, replay_id, &req.replay_payload).await;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: inserted as i64,
        updated: 0,
        deleted: 0,
        total: 1,
        id: Some(replay_id),
        r2_key: if inserted > 0 { r2_key } else { None },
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
        sync_economy: bool,
        allow_anon_aggregates: bool,
        updated_at: chrono::DateTime<Utc>,
    }

    let row = sqlx::query_as::<_, PrefsRow>(
        r#"
        SELECT account_id, sync_support_roster, sync_cm_results, sync_achievements,
               sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
               sync_loh_results, sync_events, sync_trainees, sync_economy,
               allow_anon_aggregates, updated_at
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
            sync_economy: r.sync_economy,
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
            sync_economy: true,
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

    if !prepared_charas.is_empty() {
        refreshLohTeamSummary(&mut tx, &account_id, req.heroes_id).await?;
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

    let region = normalizeRegion(&req.region)?;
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
                account_id, cm_id, region, trained_chara_id, card_id,
                race_count, win_count, second_count, third_count, history_json, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
            ON CONFLICT (account_id, cm_id, trained_chara_id) DO UPDATE SET
                region = EXCLUDED.region,
                card_id = COALESCE(EXCLUDED.card_id, trainer_cm_chara_stats.card_id),
                race_count = EXCLUDED.race_count,
                win_count = EXCLUDED.win_count,
                second_count = EXCLUDED.second_count,
                third_count = EXCLUDED.third_count,
                history_json = EXCLUDED.history_json,
                updated_at = NOW()
            WHERE trainer_cm_chara_stats.region IS DISTINCT FROM EXCLUDED.region
               OR trainer_cm_chara_stats.card_id IS DISTINCT FROM COALESCE(EXCLUDED.card_id, trainer_cm_chara_stats.card_id)
               OR trainer_cm_chara_stats.race_count IS DISTINCT FROM EXCLUDED.race_count
               OR trainer_cm_chara_stats.win_count IS DISTINCT FROM EXCLUDED.win_count
               OR trainer_cm_chara_stats.second_count IS DISTINCT FROM EXCLUDED.second_count
               OR trainer_cm_chara_stats.third_count IS DISTINCT FROM EXCLUDED.third_count
               OR trainer_cm_chara_stats.history_json IS DISTINCT FROM EXCLUDED.history_json
            "#,
        )
        .bind(&account_id)
        .bind(req.cm_id)
        .bind(&region)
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

    if changed > 0 {
        refreshCmEventSummary(&mut tx, &account_id, req.cm_id).await?;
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

fn normalizeEventType(raw: &str) -> Option<&'static str> {
    match raw {
        "training_challenge" => Some("training_challenge"),
        "team_building" => Some("team_building"),
        "ultimate_race" => Some("ultimate_race"),
        "challenge_match" | "masters_challenge" => Some("challenge_match"),
        "story_event" => Some("story_event"),
        "collect_raid" => Some("collect_raid"),
        "factor_research" => Some("factor_research"),
        "legend_race" => Some("legend_race"),
        _ => None,
    }
}

pub async fn ingestEventRecord(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: EventRecordIngestRequest,
) -> Result<CompanionIngestResponse> {
    let event_type = normalizeEventType(req.event_type.as_str()).ok_or_else(|| {
        AppError::BadRequest(format!("Unsupported event_type '{}'", req.event_type))
    })?;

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
            account_id, event_type, event_id, region, score, rank,
            win_count, clear_count, details_json, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
        ON CONFLICT (account_id, event_type, event_id) DO UPDATE SET
            region = EXCLUDED.region,
            score = COALESCE(EXCLUDED.score, trainer_event_records.score),
            rank = COALESCE(EXCLUDED.rank, trainer_event_records.rank),
            win_count = COALESCE(EXCLUDED.win_count, trainer_event_records.win_count),
            clear_count = COALESCE(EXCLUDED.clear_count, trainer_event_records.clear_count),
            details_json = EXCLUDED.details_json,
            updated_at = NOW()
        WHERE trainer_event_records.region IS DISTINCT FROM EXCLUDED.region
           OR trainer_event_records.score IS DISTINCT FROM COALESCE(EXCLUDED.score, trainer_event_records.score)
           OR trainer_event_records.rank IS DISTINCT FROM COALESCE(EXCLUDED.rank, trainer_event_records.rank)
           OR trainer_event_records.win_count IS DISTINCT FROM COALESCE(EXCLUDED.win_count, trainer_event_records.win_count)
           OR trainer_event_records.clear_count IS DISTINCT FROM COALESCE(EXCLUDED.clear_count, trainer_event_records.clear_count)
           OR trainer_event_records.details_json IS DISTINCT FROM EXCLUDED.details_json
        "#,
    )
    .bind(&account_id)
    .bind(event_type)
    .bind(req.event_id)
    .bind(&region)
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
            .bind(event_type)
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
mod run_ownership_tests;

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
            source: None,
            is_signed: false,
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

    #[test]
    fn extractsNormalizedRunColumnsAcrossLegacyAndModernShapes() {
        let deck = serde_json::json!([
            30028,
            { "support_card_id": 30061, "limit_break_count": 4 },
            { "card_id": 30028 },
            { "id": 30137, "lb": 2 }
        ]);
        assert_eq!(extractDeckCardIds(&deck), vec![30028, 30061, 30137]);

        let obj_stats = serde_json::json!({
            "speed": 1500,
            "stamina": 1100,
            "power": 1200,
            "guts": 800,
            "wit": 1150
        });
        assert_eq!(
            extractFinalStats(&obj_stats),
            NormalizedFinalStats {
                speed: Some(1500),
                stamina: Some(1100),
                power: Some(1200),
                guts: Some(800),
                wit: Some(1150),
                total: Some(5750),
            }
        );

        let arr_stats = serde_json::json!([1200, 900, 1000, 700, 1050]);
        assert_eq!(
            extractFinalStats(&arr_stats),
            NormalizedFinalStats {
                speed: Some(1200),
                stamina: Some(900),
                power: Some(1000),
                guts: Some(700),
                wit: Some(1050),
                total: Some(4850),
            }
        );

        let sparks = serde_json::json!({ "blue_stars": 3, "pink_stars": "2" });
        assert_eq!(extractSparkStars(&sparks), (Some(3), Some(2)));

        let skills = serde_json::json!([
            { "skill_id": 1000013, "level": 4 },
            { "skill_id": 202051, "level": 1 }
        ]);
        assert_eq!(extractFinalSkillIds(Some(&skills)), Some(vec![1000013, 202051]));

        let lbs = extractDeckLimitBreaks(
            &serde_json::json!([30028, 30061]),
            Some(100101),
            2,
            &serde_json::json!({
                "career_static": {
                    "chara_info": {
                        "card_id": 100101,
                        "scenario_id": 2,
                        "support_card_array": [{ "support_card_id": 30061, "limit_break_count": 3 }]
                    }
                }
            }),
            Some(&serde_json::json!([
                { "support_card_id": 30028, "limit_break_count": 4 }
            ])),
        );
        assert_eq!(lbs, Some(vec![4, 3]));
    }

    #[test]
    fn normalizesMisclassifiedCmReplayRaceKind() {
        assert_eq!(normalizeReplayRaceKind("room_match", Some(600027), None), "cm");
        assert_eq!(normalizeReplayRaceKind("room_match", Some(10504), Some(24)), "cm");
        assert_eq!(
            normalizeReplayRaceKind("room_match", Some(800013), None),
            "room_match"
        );
        assert_eq!(normalizeReplayRaceKind("tt", Some(600027), None), "tt");
    }

    #[test]
    fn reconcilesCmRoundCountsWithoutTicketOverwrite() {
        assert_eq!(
            reconcileCmRoundCounts(Some((14, 6)), 3, 2, (0, 0), true),
            (14, 6)
        );
        assert_eq!(
            reconcileCmRoundCounts(Some((14, 6)), 0, 0, (15, 7), true),
            (15, 7)
        );
        assert_eq!(
            reconcileCmRoundCounts(Some((3, 2)), 18, 7, (0, 0), false),
            (18, 7)
        );
    }

    #[test]
    fn extractsReplayMetaAndStripsScenario() {
        let req = RaceReplayIngestRequest {
            replay_id: None,
            race_kind: "cm".into(),
            race_id: Some(600027),
            run_id: None,
            region: "global".into(),
            turn: None,
            cm_id: Some(23),
            round_no: None,
            race_num: None,
            room_id: None,
            course_id: None,
            random_seed: None,
            summary: serde_json::json!({ "round_no": 2, "race_num": 5 }),
            replay_payload: serde_json::json!({
                "room_info": {
                    "room_id": 999111,
                    "random_seed": -42,
                    "race_course_set": { "id": 10504 },
                    "race_scenario": "H4sIAAAAAAAA/fake"
                },
                "race_horse_data_array": [{ "frame_order": 1, "card_id": 100101 }]
            }),
            recorded_at: None,
            is_signed: false,
        };
        assert!(hasAnyRaceScenario(&req.replay_payload));
        assert_eq!(
            extractReplayMeta(&req),
            (Some(2), Some(5), Some(999111), Some(10504), Some(-42))
        );
        let mut setup = req.replay_payload.clone();
        stripRaceScenarios(&mut setup);
        assert!(!hasAnyRaceScenario(&setup));
        assert_eq!(setup["room_info"]["room_id"], 999111);
    }

    #[test]
    fn normalizesMastersChallengeEventType() {
        assert_eq!(normalizeEventType("masters_challenge"), Some("challenge_match"));
        assert_eq!(normalizeEventType("challenge_match"), Some("challenge_match"));
        assert_eq!(normalizeEventType("unknown"), None);
    }

    #[test]
    fn ignoresLateNonCompletedUpdatesForCompletedRuns() {
        assert!(shouldIgnoreRunUpdate(Some("completed"), "abandoned"));
        assert!(shouldIgnoreRunUpdate(Some("completed"), "in_progress"));
        assert!(!shouldIgnoreRunUpdate(Some("completed"), "completed"));
        assert!(!shouldIgnoreRunUpdate(Some("in_progress"), "abandoned"));
        assert!(!shouldIgnoreRunUpdate(Some("in_progress"), "completed"));
        assert!(!shouldIgnoreRunUpdate(Some("abandoned"), "completed"));
        assert!(!shouldIgnoreRunUpdate(None, "abandoned"));
    }

    #[test]
    fn localArchiveRequestMergesImportSourceAndUnwrapsTurnPayloads() {
        let parsed: TrainingRunIngestRequest = serde_json::from_value(serde_json::json!({
            "scenario_id": 2,
            "run_mode": "manual",
            "source": "local_archive",
            "is_signed": true,
            "summary_metrics": { "fans": 12000 }
        }))
        .unwrap();
        assert_eq!(parsed.source.as_deref(), Some("local_archive"));
        assert!(!parsed.is_signed);

        let merged = mergeLocalArchiveSummary(parsed.summary_metrics, true);
        assert_eq!(
            merged,
            serde_json::json!({
                "fans": 12000,
                "import_source": "local_archive"
            })
        );
        assert_eq!(
            mergeLocalArchiveSummary(serde_json::json!(null), true),
            serde_json::json!({ "import_source": "local_archive" })
        );
        assert_eq!(
            mergeLocalArchiveSummary(serde_json::json!([1, 2]), true),
            serde_json::json!({ "import_source": "local_archive" })
        );
        assert_eq!(
            mergeLocalArchiveSummary(serde_json::json!({ "fans": 5 }), false),
            serde_json::json!({ "fans": 5 })
        );

        let wrapped_log = serde_json::json!({
            "turns": [
                {
                    "turn": 1,
                    "capture_id": "cap-1",
                    "captured_at": "2026-12-05T00:01:00Z",
                    "payload": {
                        "schema": "cygames.single_mode.turn.v1",
                        "home": { "chara_info": { "speed": 150 } },
                        "events": []
                    }
                },
                {
                    "turn": 2,
                    "captured_at": "2026-12-05T00:01:01Z",
                    "home": { "chara_info": { "speed": 170 } },
                    "events": []
                }
            ]
        });
        let extracted = extractTurnItemsFromTurnLog(&wrapped_log);
        assert_eq!(extracted.len(), 2);
        assert_eq!(extracted[0].turn, 1);
        assert_eq!(extracted[0].capture_id.as_deref(), Some("cap-1"));
        assert!(extracted[0].captured_at.is_some());
        assert_eq!(extracted[0].payload["home"]["chara_info"]["speed"], 150);
        assert!(extracted[0].payload.get("payload").is_none());
        assert_eq!(extracted[1].turn, 2);
        assert_eq!(extracted[1].payload["home"]["chara_info"]["speed"], 170);

        assert!(!shouldIgnoreRunUpdate(Some("in_progress"), "completed"));
        assert!(!shouldIgnoreRunUpdate(Some("abandoned"), "completed"));
    }

    #[test]
    fn resolvesSavedTurnCountsWithoutListingR2() {
        let turns = |range: std::ops::RangeInclusive<i32>| range.collect::<BTreeSet<_>>();
        let empty = BTreeSet::new();

        // Single-PC incremental uploads, then contiguous cross-PC continuation.
        let (saved, count, last) = resolveTurnCounts(&[], 0, 0, &turns(1..=30), 0, 0);
        assert_eq!((saved.len(), count, last), (30, 30, 30));
        let (saved, count, last) = resolveTurnCounts(&saved, count, last, &turns(31..=72), 0, 0);
        assert_eq!((saved.len(), count, last), (72, 72, 72));

        // Out-of-order cross-PC backfill: PC B uploads 41..=72 first, PC A flushes 1..=30 later,
        // then missing 31..=40 arrive, then retries arrive without double-counting.
        let (saved, count, last) = resolveTurnCounts(&[], 0, 0, &turns(41..=72), 0, 0);
        assert_eq!((saved.len(), count, last), (32, 32, 72));
        let (saved, count, last) = resolveTurnCounts(&saved, count, last, &turns(1..=30), 0, 0);
        assert_eq!((saved.len(), count, last), (62, 62, 72));
        let (saved, count, last) = resolveTurnCounts(&saved, count, last, &turns(25..=30), 0, 0);
        assert_eq!((saved.len(), count, last), (62, 62, 72));
        // Final run summary from PC B (reporting only its own 32 turns) preserves exact count.
        let (saved, count, last) = resolveTurnCounts(&saved, count, last, &empty, 32, 72);
        assert_eq!((saved.len(), count, last), (62, 62, 72));
        let (saved, count, last) = resolveTurnCounts(&saved, count, last, &turns(31..=40), 0, 0);
        assert_eq!((saved.len(), count, last), (72, 72, 72));

        // Legacy pre-migration run (empty saved_turns, existing count 30) never under-reports.
        let (saved, count, last) = resolveTurnCounts(&[], 30, 30, &turns(31..=32), 0, 0);
        assert!(saved.is_empty());
        assert_eq!((count, last), (32, 32));

        // Single-shot turn_log with a gap counts unique turns rather than last_turn.
        let mut gapped = turns(1..=30);
        gapped.extend(41..=72);
        let (saved, count, last) = resolveTurnCounts(&[], 0, 0, &gapped, 0, 72);
        assert_eq!((saved.len(), count, last), (62, 62, 72));
    }
}
