use std::collections::HashSet;

use chrono::{DateTime, Timelike, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use crate::ingest::{isSyncEnabled, lockAccountIngest, resolveAccountId, AppError, Result};
use crate::r2::{gzipBytes, R2Client};
use crate::types::companion::{
    AchievementsIngestRequest, CmCharaStatsIngestRequest, CmResultIngestRequest,
    CompanionIngestResponse, CompanionSyncPrefs, EventRecordIngestRequest,
    GachaPullsIngestRequest, HeartbeatResponse, LohResultIngestRequest, LohRankingsIngestRequest,
    ProfileIngestRequest, RaceReplayIngestRequest, RunMode, SupportRosterIngestRequest,
    SyncCategory, TrainingRunIngestRequest, TtCutoffIngestRequest, MAX_ACHIEVEMENTS_BATCH,
    MAX_GACHA_PULLS_BATCH, MAX_ROSTER_CARDS,
};

fn skippedResponse(category: &str) -> CompanionIngestResponse {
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
    })
}

pub async fn ingestSupportRoster(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: SupportRosterIngestRequest,
) -> Result<CompanionIngestResponse> {
    if req.cards.is_empty() && !req.replace_all {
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
        if !seen.insert(card.support_card_id) {
            return Err(AppError::BadRequest(format!(
                "Duplicate support_card_id {} in upload",
                card.support_card_id
            )));
        }
    }

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::SupportRoster).await? {
        return Ok(skippedResponse("support_roster"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let mut deleted = 0i64;
    if req.replace_all {
        let keep_ids: Vec<i32> = req.cards.iter().map(|c| c.support_card_id).collect();
        let res = sqlx::query(
            "DELETE FROM trainer_support_roster WHERE account_id = $1 AND NOT (support_card_id = ANY($2))",
        )
        .bind(&account_id)
        .bind(&keep_ids)
        .execute(&mut *tx)
        .await?;
        deleted = res.rows_affected() as i64;
    }

    for card in &req.cards {
        sqlx::query(
            r#"
            INSERT INTO trainer_support_roster (
                account_id, support_card_id, limit_break, level, experience, updated_at
            ) VALUES ($1, $2, $3, $4, $5, NOW())
            ON CONFLICT (account_id, support_card_id) DO UPDATE SET
                limit_break = EXCLUDED.limit_break,
                level = EXCLUDED.level,
                experience = EXCLUDED.experience,
                updated_at = NOW()
            "#,
        )
        .bind(&account_id)
        .bind(card.support_card_id)
        .bind(card.limit_break)
        .bind(card.level)
        .bind(card.experience)
        .execute(&mut *tx)
        .await?;
    }

    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM trainer_support_roster WHERE account_id = $1",
    )
    .bind(&account_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: req.cards.len() as i64,
        updated: 0,
        deleted,
        total,
        id: None,
        r2_key: None,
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

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::CmResults).await? {
        return Ok(skippedResponse("cm_results"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let recorded_at = req.recorded_at.unwrap_or_else(Utc::now);
    sqlx::query(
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

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: 1,
        updated: 0,
        deleted: 0,
        total: 1,
        id: None,
        r2_key: None,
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
    for item in &req.items {
        if !matches!(item.kind.as_str(), "title" | "trophy" | "achievement") {
            return Err(AppError::BadRequest(format!(
                "Invalid achievement kind '{}': expected title, trophy, or achievement",
                item.kind
            )));
        }
    }

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::Achievements).await? {
        return Ok(skippedResponse("achievements"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    for item in &req.items {
        sqlx::query(
            r#"
            INSERT INTO trainer_achievements (
                account_id, kind, item_id, meta_json, unlocked_at, updated_at
            ) VALUES ($1, $2, $3, $4, $5, NOW())
            ON CONFLICT (account_id, kind, item_id) DO UPDATE SET
                meta_json = EXCLUDED.meta_json,
                unlocked_at = COALESCE(EXCLUDED.unlocked_at, trainer_achievements.unlocked_at),
                updated_at = NOW()
            "#,
        )
        .bind(&account_id)
        .bind(&item.kind)
        .bind(item.item_id)
        .bind(&item.meta_json)
        .bind(item.unlocked_at)
        .execute(&mut *tx)
        .await?;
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
        inserted: req.items.len() as i64,
        updated: 0,
        deleted: 0,
        total,
        id: None,
        r2_key: None,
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
    for pull in &req.pulls {
        if pull.pull_uid.trim().is_empty() || pull.pull_uid.len() > 128 {
            return Err(AppError::BadRequest("Invalid pull_uid".into()));
        }
    }

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::GachaPulls).await? {
        return Ok(skippedResponse("gacha_pulls"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let mut inserted = 0i64;
    for pull in &req.pulls {
        let pulled_at = pull.pulled_at.unwrap_or_else(Utc::now);
        let res = sqlx::query(
            r#"
            INSERT INTO trainer_gacha_pulls (
                account_id, pull_uid, banner_id, gacha_type, rarity, item_id,
                is_pickup, is_free, pity_count, pulled_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (account_id, pull_uid) DO NOTHING
            "#,
        )
        .bind(&account_id)
        .bind(pull.pull_uid.trim())
        .bind(pull.banner_id)
        .bind(&pull.gacha_type)
        .bind(pull.rarity)
        .bind(pull.item_id)
        .bind(pull.is_pickup)
        .bind(pull.is_free)
        .bind(pull.pity_count)
        .bind(pulled_at)
        .execute(&mut *tx)
        .await?;
        inserted += res.rows_affected() as i64;
    }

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
    })
}

pub fn validateTrainingRunPayload(req: &TrainingRunIngestRequest) -> Result<()> {
    match req.run_mode {
        RunMode::Manual => match &req.turn_log {
            Some(v) if !v.is_null() => Ok(()),
            _ => Err(AppError::BadRequest(
                "manual training runs require a non-empty turn_log payload".into(),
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

pub async fn ingestTrainingRun(
    db: &PgPool,
    r2: Option<&R2Client>,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: TrainingRunIngestRequest,
) -> Result<CompanionIngestResponse> {
    validateTrainingRunPayload(&req)?;

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::TrainingRuns).await? {
        return Ok(skippedResponse("training_runs"));
    }

    let run_id = req.run_id.unwrap_or_else(Uuid::new_v4);
    let now = Utc::now();
    let completed_at = req.completed_at.unwrap_or(now);

    let (has_turn_log, r2_key, r2_size_bytes, run_mode_str) = match req.run_mode {
        RunMode::Manual => {
            let client = r2.ok_or_else(|| {
                AppError::ServiceUnavailable("R2 storage is not configured for manual run logs".into())
            })?;
            let month_bucket = completed_at.format("%Y-%m");
            let key = format!("u/{account_id}/raw/{month_bucket}/{run_id}.json.gz");
            let wrapped = serde_json::json!({
                "v": 1,
                "run_id": run_id,
                "account_id": account_id,
                "scenario_id": req.scenario_id,
                "turn_log": req.turn_log,
            });
            let json_bytes = serde_json::to_vec(&wrapped)
                .map_err(|e| AppError::Internal(format!("Failed to serialize turn log: {e}")))?;
            let gz_bytes = gzipBytes(&json_bytes)
                .map_err(|e| AppError::Internal(format!("Failed to gzip turn log: {e}")))?;
            let size = gz_bytes.len() as i64;

            client
                .putObject(
                    client.runsBucket(),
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

            (true, Some(key), Some(size), "manual")
        }
        RunMode::Independent => (false, None, None, "independent"),
    };

    let db_result: Result<()> = async {
        let mut tx = db.begin().await?;
        lockAccountIngest(&mut tx, &account_id).await?;

        sqlx::query(
            r#"
            INSERT INTO training_runs (
                run_id, account_id, trained_chara_id, card_id, scenario_id, run_mode,
                has_turn_log, r2_key, r2_size_bytes, rank_score, luck_score,
                final_stats, deck, parents, sparks, summary_metrics,
                visibility, share_scope, redact_trainer, started_at, completed_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9, $10, $11,
                $12, $13, $14, $15, $16,
                'private', 'summary_only', FALSE, $17, $18
            )
            "#,
        )
        .bind(run_id)
        .bind(&account_id)
        .bind(req.trained_chara_id)
        .bind(req.card_id)
        .bind(req.scenario_id)
        .bind(run_mode_str)
        .bind(has_turn_log)
        .bind(&r2_key)
        .bind(r2_size_bytes)
        .bind(req.rank_score)
        .bind(req.luck_score)
        .bind(&req.final_stats)
        .bind(&req.deck)
        .bind(&req.parents)
        .bind(&req.sparks)
        .bind(&req.summary_metrics)
        .bind(req.started_at)
        .bind(completed_at)
        .execute(&mut *tx)
        .await?;

        let rank_val = req.rank_score.unwrap_or(0).max(0);
        let luck_add = req.luck_score.unwrap_or(0.0);
        let luck_inc = if req.luck_score.is_some() { 1i64 } else { 0i64 };
        let sparks_3star = req.sparks_3star_count.max(0);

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
        .bind(&account_id)
        .bind(req.scenario_id)
        .bind(run_mode_str)
        .bind(rank_val)
        .bind(sparks_3star)
        .bind(luck_add)
        .bind(luck_inc)
        .bind(completed_at)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }
    .await;

    if let Err(err) = db_result {
        if let (Some(client), Some(key)) = (r2, r2_key.as_deref()) {
            let _ = client.deleteObject(client.runsBucket(), key).await;
        }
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
        id: Some(run_id),
        r2_key,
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
        allow_anon_aggregates: bool,
        updated_at: chrono::DateTime<Utc>,
    }

    let row = sqlx::query_as::<_, PrefsRow>(
        r#"
        SELECT account_id, sync_support_roster, sync_cm_results, sync_achievements,
               sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
               sync_loh_results, sync_events, allow_anon_aggregates, updated_at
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

fn normalizeRegion(raw: &str) -> Result<String> {
    let val = raw.trim().to_ascii_lowercase();
    match val.as_str() {
        "" => Ok("global".to_string()),
        "global" | "jp" => Ok(val),
        _ => Err(AppError::BadRequest("region must be 'global' or 'jp'".into())),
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
    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::LohResults).await? {
        return Ok(skippedResponse("loh_results"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    sqlx::query(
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

    let mut written = 1i64;
    for past in &req.past_results {
        sqlx::query(
            r#"
            INSERT INTO trainer_loh_results (
                account_id, heroes_id, region, league_rank, league_score, is_finalist, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, NOW())
            ON CONFLICT (account_id, heroes_id) DO UPDATE SET
                league_rank = COALESCE(EXCLUDED.league_rank, trainer_loh_results.league_rank),
                league_score = GREATEST(trainer_loh_results.league_score, EXCLUDED.league_score),
                is_finalist = trainer_loh_results.is_finalist OR EXCLUDED.is_finalist,
                updated_at = NOW()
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
        written += 1;
    }

    for chara in &req.chara_stats {
        sqlx::query(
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
        .bind(&chara.trained_chara_json)
        .execute(&mut *tx)
        .await?;
        written += 1;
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

    for entry in &req.ranking_entries {
        sqlx::query(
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
        .bind(&entry.inspected_charas_json)
        .bind(observed_at)
        .execute(&mut *tx)
        .await?;
        inserted += 1;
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

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::CmResults).await? {
        return Ok(skippedResponse("cm_results"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    for stat in &req.stats {
        sqlx::query(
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
    }

    tx.commit().await?;
    let count = req.stats.len() as i64;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: count,
        updated: 0,
        deleted: 0,
        total: count,
        id: None,
        r2_key: None,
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
    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::Events).await? {
        return Ok(skippedResponse("events"));
    }

    let allow_anon = isSyncEnabled(db, &account_id, SyncCategory::AnonAggregates).await?;

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    sqlx::query(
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

    let mut total = 1i64;
    if allow_anon {
        for snap in &req.ranking_snapshots {
            sqlx::query(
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
            total += 1;
        }
    }

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: total,
        updated: 0,
        deleted: 0,
        total,
        id: None,
        r2_key: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn baseRun(run_mode: RunMode, turn_log: Option<serde_json::Value>) -> TrainingRunIngestRequest {
        TrainingRunIngestRequest {
            run_id: None,
            trained_chara_id: None,
            card_id: Some(100101),
            scenario_id: 2,
            run_mode,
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
        assert!(validateTrainingRunPayload(&baseRun(RunMode::Manual, None)).is_err());
        assert!(
            validateTrainingRunPayload(&baseRun(RunMode::Manual, Some(serde_json::Value::Null)))
                .is_err()
        );
        assert!(
            validateTrainingRunPayload(&baseRun(RunMode::Manual, Some(serde_json::json!([1]))))
                .is_ok()
        );

        assert!(validateTrainingRunPayload(&baseRun(RunMode::Independent, None)).is_ok());
        assert!(validateTrainingRunPayload(&baseRun(
            RunMode::Independent,
            Some(serde_json::json!({"turns": []}))
        ))
        .is_err());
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
        assert_eq!(estimateTtClassPlayers("global", 7, 100, 100, 100, None), None);
    }
}
