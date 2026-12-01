use std::collections::HashSet;

use chrono::Utc;
use sqlx::PgPool;
use uuid::Uuid;

use crate::ingest::{isSyncEnabled, lockAccountIngest, resolveAccountId, AppError, Result};
use crate::r2::{gzipBytes, R2Client};
use crate::types::companion::{
    AchievementsIngestRequest, CmResultIngestRequest, CompanionIngestResponse, CompanionSyncPrefs,
    GachaPullsIngestRequest, HeartbeatResponse, ProfileIngestRequest, RaceReplayIngestRequest,
    RunMode, SupportRosterIngestRequest, SyncCategory, TrainingRunIngestRequest,
    MAX_ACHIEVEMENTS_BATCH, MAX_GACHA_PULLS_BATCH, MAX_ROSTER_CARDS,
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
        allow_anon_aggregates: bool,
        updated_at: chrono::DateTime<Utc>,
    }

    let row = sqlx::query_as::<_, PrefsRow>(
        r#"
        SELECT account_id, sync_support_roster, sync_cm_results, sync_achievements,
               sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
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
}
