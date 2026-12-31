use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Cursor, Read, Write};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

use crate::ingest::{
    companion::{
        hasAnyRaceScenario, normalizeRegion, skippedResponse, stripRaceScenarios, validateJsonbSize,
    },
    isSyncEnabled, lockAccountIngest, resolveAccountId, AppError, Result,
};
use crate::r2::{decompressBytes, gzipBytes, R2Client};
use crate::types::career_races::{
    CareerRacePackThresholds, CareerRecordingTarget, DirtyCareerRaceFile, EncodedCareerRaceArchive,
    ExistingCareerRaceSet, PlannedCareerRaceSet, ReadyCareerCandidate, RemainingCareerRaceSet,
    WaitingCareerRaceRow, CAREER_RACES_FILE_PREFIX, CAREER_RACE_ARCHIVE_ZSTD_LEVEL,
    CAREER_RACE_DIRTY_REWRITE_INTERVAL_SECS, CAREER_RACE_PACK_INTERVAL_SECS,
    CAREER_RACE_UNKNOWN_SET_WINDOW_HOURS, CAREER_RACE_UNPACKED_LIMIT_BYTES,
    CAREER_RACE_ZSTD_CONTENT_TYPE, ENABLE_CAREER_RACE_INGEST_ENV,
};
use crate::types::companion::{
    CompanionIngestResponse, RaceReplayIngestRequest, SyncCategory, MAX_REPLAY_SUMMARY_BYTES,
};
use crate::types::workdir::WORK_DIR_ZSTD_LEVEL;
use crate::workdir::{zstdBytes as workdirZstdBytes, WorkDir};

pub fn isCareerRaceIngestEnabledFromEnv() -> bool {
    let Ok(val) = std::env::var(ENABLE_CAREER_RACE_INGEST_ENV) else {
        return true;
    };
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return true;
    }
    !matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "false" | "0" | "no" | "off"
    )
}

async fn deleteUploadedCareerRecording(
    target: CareerRecordingTarget,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
    key: Option<&str>,
) {
    let Some(key) = key else {
        return;
    };
    match target {
        CareerRecordingTarget::None => {}
        CareerRecordingTarget::WorkDir => {
            if let Some(wd) = work_dir {
                let _ = wd.deleteFile("replays", key).await;
            }
        }
        CareerRecordingTarget::R2 => {
            if let Some(client) = r2 {
                let _ = client.deleteObject(client.replaysBucket(), key).await;
            }
        }
    }
}

pub async fn ingestCareerRace(
    db: &PgPool,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
    career_races_enabled: bool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: RaceReplayIngestRequest,
) -> Result<CompanionIngestResponse> {
    if !career_races_enabled {
        return Ok(CompanionIngestResponse {
            status: "skipped",
            skipped: true,
            reason: Some("career_race_ingest_disabled".into()),
            inserted: 0,
            updated: 0,
            deleted: 0,
            total: 0,
            id: None,
            r2_key: None,
            r2_prefix: None,
            r2_turns_prefix: None,
        });
    }

    if req.replay_payload.is_null() {
        return Err(AppError::BadRequest(
            "replay_payload must not be null".into(),
        ));
    }
    validateJsonbSize("summary", &req.summary, MAX_REPLAY_SUMMARY_BYTES)?;
    let region = normalizeRegion(&req.region)?;

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::Replays).await? {
        return Ok(skippedResponse("replays"));
    }

    let replay_id = req.replay_id.unwrap_or_else(Uuid::new_v4);
    let existing_waiting: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT account_id, recording_key FROM career_races_waiting WHERE replay_id = $1",
    )
    .bind(replay_id)
    .fetch_optional(db)
    .await?;
    if let Some((existing_account, existing_recording_key)) = existing_waiting {
        if existing_account == account_id {
            return Ok(CompanionIngestResponse {
                status: "ok",
                skipped: false,
                reason: None,
                inserted: 0,
                updated: 0,
                deleted: 0,
                total: 1,
                id: Some(replay_id),
                r2_key: existing_recording_key,
                r2_prefix: None,
                r2_turns_prefix: None,
            });
        }
        return Err(AppError::BadRequest(
            "replay_id already exists for another account".into(),
        ));
    }

    let already_packed: Option<Uuid> = sqlx::query_scalar(
        "SELECT set_id FROM career_race_sets \
         WHERE account_id = $1 AND $2 = ANY(replay_ids) AND deleted_at IS NULL \
         LIMIT 1",
    )
    .bind(&account_id)
    .bind(replay_id)
    .fetch_optional(db)
    .await?;
    if already_packed.is_some() {
        return Ok(CompanionIngestResponse {
            status: "ok",
            skipped: false,
            reason: None,
            inserted: 0,
            updated: 0,
            deleted: 0,
            total: 1,
            id: Some(replay_id),
            r2_key: None,
            r2_prefix: None,
            r2_turns_prefix: None,
        });
    }

    let recorded_at = req.recorded_at.unwrap_or_else(Utc::now);
    let has_scenario = hasAnyRaceScenario(&req.replay_payload);
    let mut setup_json = req.replay_payload.clone();
    stripRaceScenarios(&mut setup_json);
    let race_id = req.race_id.and_then(|v| i32::try_from(v).ok());

    let (recording_key, packed_setup, recording_target) = if has_scenario {
        let month_bucket = recorded_at.format("%Y-%m");
        let json_bytes = serde_json::to_vec(&req.replay_payload)
            .map_err(|e| AppError::Internal(format!("Failed to serialize career race: {e}")))?;

        if let Some(wd) = work_dir.filter(|w| w.isConfigured()) {
            let key = format!("u/{account_id}/career/{month_bucket}/{replay_id}.json.zst");
            let zstd_bytes = workdirZstdBytes(&json_bytes, WORK_DIR_ZSTD_LEVEL).map_err(|e| {
                AppError::Internal(format!("Failed to zstd-compress career race: {e}"))
            })?;
            if wd.writeReplay(&account_id, &key, &zstd_bytes).await {
                (Some(key), None, CareerRecordingTarget::WorkDir)
            } else {
                let client = r2.ok_or_else(|| {
                    AppError::ServiceUnavailable(
                        "R2 storage is not configured for career races".into(),
                    )
                })?;
                client
                    .putObject(
                        client.replaysBucket(),
                        &key,
                        zstd_bytes,
                        CAREER_RACE_ZSTD_CONTENT_TYPE,
                        None,
                    )
                    .await
                    .map_err(|e| {
                        tracing::error!("R2 putObject failed for {key}: {e:?}");
                        AppError::ServiceUnavailable(format!("R2 upload failed: {e}"))
                    })?;
                (Some(key), None, CareerRecordingTarget::R2)
            }
        } else {
            let client = r2.ok_or_else(|| {
                AppError::ServiceUnavailable("R2 storage is not configured for career races".into())
            })?;
            let key = format!("u/{account_id}/career/{month_bucket}/{replay_id}.json.gz");
            let gz_bytes = gzipBytes(&json_bytes)
                .map_err(|e| AppError::Internal(format!("Failed to gzip career race: {e}")))?;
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
            (Some(key), None, CareerRecordingTarget::R2)
        }
    } else {
        let setup_bytes = serde_json::to_vec(&setup_json)
            .map_err(|e| AppError::Internal(format!("Failed to serialize setup: {e}")))?;
        let packed = workdirZstdBytes(&setup_bytes, WORK_DIR_ZSTD_LEVEL)
            .map_err(|e| AppError::Internal(format!("Failed to zstd-compress setup: {e}")))?;
        (None, Some(packed), CareerRecordingTarget::None)
    };

    let db_result: Result<(u64, bool)> = async {
        let mut tx = db.begin().await?;
        lockAccountIngest(&mut tx, &account_id).await?;

        let packed_now: Option<Uuid> = sqlx::query_scalar(
            "SELECT set_id FROM career_race_sets \
             WHERE account_id = $1 AND $2 = ANY(replay_ids) AND deleted_at IS NULL \
             LIMIT 1",
        )
        .bind(&account_id)
        .bind(replay_id)
        .fetch_optional(&mut *tx)
        .await?;
        if packed_now.is_some() {
            tx.commit().await?;
            return Ok((0, true));
        }

        let inserted = sqlx::query(
            r#"
            INSERT INTO career_races_waiting (
                replay_id, account_id, run_id, region, turn, race_id,
                recorded_at, signed, sim_status, recording_key, setup
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'pending', $9, $10)
            ON CONFLICT (replay_id) DO NOTHING
            "#,
        )
        .bind(replay_id)
        .bind(&account_id)
        .bind(req.run_id)
        .bind(&region)
        .bind(req.turn)
        .bind(race_id)
        .bind(recorded_at)
        .bind(req.is_signed)
        .bind(&recording_key)
        .bind(&packed_setup)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        tx.commit().await?;
        Ok((inserted, false))
    }
    .await;

    let (inserted, already_in_set) = match db_result {
        Ok(res) => res,
        Err(err) => {
            deleteUploadedCareerRecording(recording_target, r2, work_dir, recording_key.as_deref())
                .await;
            return Err(err);
        }
    };

    if already_in_set {
        deleteUploadedCareerRecording(recording_target, r2, work_dir, recording_key.as_deref())
            .await;
        return Ok(CompanionIngestResponse {
            status: "ok",
            skipped: false,
            reason: None,
            inserted: 0,
            updated: 0,
            deleted: 0,
            total: 1,
            id: Some(replay_id),
            r2_key: None,
            r2_prefix: None,
            r2_turns_prefix: None,
        });
    }

    if inserted == 0 {
        let owner: Option<String> =
            sqlx::query_scalar("SELECT account_id FROM career_races_waiting WHERE replay_id = $1")
                .bind(replay_id)
                .fetch_optional(db)
                .await?;
        if owner.is_some_and(|o| o != account_id) {
            deleteUploadedCareerRecording(recording_target, r2, work_dir, recording_key.as_deref())
                .await;
            return Err(AppError::ServiceUnavailable(
                "This race is being stored right now".into(),
            ));
        }
    }

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: inserted as i64,
        updated: 0,
        deleted: 0,
        total: 1,
        id: Some(replay_id),
        r2_key: if inserted > 0 { recording_key } else { None },
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

pub fn spawnCareerRacePackLoop(db: PgPool, r2: Arc<R2Client>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let thresholds = CareerRacePackThresholds::default();
        loop {
            match packCareerRacesRound(&db, &r2, thresholds).await {
                Ok(packed) if packed > 0 => {
                    tracing::info!(packed, "Packed career race sets");
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, "Career race packer failed");
                }
            }
            tokio::time::sleep(Duration::from_secs(CAREER_RACE_PACK_INTERVAL_SECS)).await;
        }
    })
}

pub fn spawnDirtyCareerRaceRewriteLoop(
    db: PgPool,
    r2: Arc<R2Client>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(Duration::from_secs(CAREER_RACE_DIRTY_REWRITE_INTERVAL_SECS));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            interval.tick().await;
            match rewriteDirtyCareerRaceFiles(&db, &r2, CareerRacePackThresholds::default()).await {
                Ok(rewritten) if rewritten > 0 => {
                    tracing::info!(rewritten, "Rewrote dirty career race files");
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, "Dirty career race rewrite failed");
                }
            }
            if let Err(error) = cleanupUnusedCareerRaceFiles(&db, &r2).await {
                tracing::warn!(%error, "Unused career race file sweep failed");
            }
        }
    })
}

pub async fn packCareerRacesRound(
    db: &PgPool,
    r2: &R2Client,
    thresholds: CareerRacePackThresholds,
) -> anyhow::Result<usize> {
    let Some(planned_sets) = planReadyCareerSets(db, r2, thresholds).await? else {
        return Ok(0);
    };
    if planned_sets.is_empty() {
        return Ok(0);
    }

    let file_key = newCareerRaceFileKey(Utc::now());
    let encoded = writeAndVerifyMultiFrameArchive(
        &planned_sets,
        thresholds.frame_target_races,
        r2,
        &file_key,
    )
    .await?;

    let total_races: i32 = planned_sets.iter().map(|s| s.lines.len() as i32).sum();
    let has_vis_fn: bool =
        sqlx::query_scalar("SELECT to_regproc('companion_default_visibility(text)') IS NOT NULL")
            .fetch_one(db)
            .await?;

    let mut tx = db.begin().await?;
    let file_id: i32 = sqlx::query_scalar(
        "INSERT INTO career_race_files (file_key, file_bytes, race_count) \
         VALUES ($1, $2, $3) RETURNING file_id",
    )
    .bind(&file_key)
    .bind(encoded.file_bytes)
    .bind(total_races)
    .fetch_one(&mut *tx)
    .await?;

    let mut waiting_to_delete: Vec<Uuid> = Vec::new();
    for (set, (block_offset, block_bytes)) in planned_sets.iter().zip(encoded.placements.iter()) {
        if set.is_update {
            sqlx::query(
                "UPDATE career_race_sets \
                 SET signed = $2, replay_ids = $3, turns = $4, race_ids = $5, ranks = $6, \
                     file_id = $7, block_offset = $8, block_bytes = $9 \
                 WHERE set_id = $1 AND deleted_at IS NULL",
            )
            .bind(set.set_id)
            .bind(set.signed)
            .bind(&set.replay_ids)
            .bind(&set.turns)
            .bind(&set.race_ids)
            .bind(&set.ranks)
            .bind(file_id)
            .bind(*block_offset)
            .bind(*block_bytes)
            .execute(&mut *tx)
            .await?;

            if let Some(old_file_id) = set.old_file_id {
                sqlx::query(
                    "UPDATE career_race_files \
                     SET dirty_since = COALESCE(dirty_since, NOW()) \
                     WHERE file_id = $1",
                )
                .bind(old_file_id)
                .execute(&mut *tx)
                .await?;
            }
        } else {
            let visibility: String = if has_vis_fn {
                sqlx::query_scalar("SELECT companion_default_visibility($1)")
                    .bind(&set.account_id)
                    .fetch_one(&mut *tx)
                    .await?
            } else {
                "private".to_string()
            };

            sqlx::query(
                "INSERT INTO career_race_sets ( \
                     set_id, account_id, is_career_known, region, recorded_at, signed, \
                     replay_ids, turns, race_ids, ranks, file_id, block_offset, block_bytes, \
                     visibility \
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) \
                 ON CONFLICT (set_id) DO UPDATE SET \
                     account_id = EXCLUDED.account_id, \
                     is_career_known = EXCLUDED.is_career_known, \
                     region = EXCLUDED.region, \
                     recorded_at = EXCLUDED.recorded_at, \
                     signed = EXCLUDED.signed, \
                     replay_ids = EXCLUDED.replay_ids, \
                     turns = EXCLUDED.turns, \
                     race_ids = EXCLUDED.race_ids, \
                     ranks = EXCLUDED.ranks, \
                     file_id = EXCLUDED.file_id, \
                     block_offset = EXCLUDED.block_offset, \
                     block_bytes = EXCLUDED.block_bytes, \
                     visibility = EXCLUDED.visibility, \
                     redact_trainer = FALSE, \
                     deleted_at = NULL \
                 WHERE career_race_sets.deleted_at IS NOT NULL",
            )
            .bind(set.set_id)
            .bind(&set.account_id)
            .bind(set.is_career_known)
            .bind(&set.region)
            .bind(set.recorded_at)
            .bind(set.signed)
            .bind(&set.replay_ids)
            .bind(&set.turns)
            .bind(&set.race_ids)
            .bind(&set.ranks)
            .bind(file_id)
            .bind(*block_offset)
            .bind(*block_bytes)
            .bind(&visibility)
            .execute(&mut *tx)
            .await?;
        }
        waiting_to_delete.extend(&set.waiting_replay_ids_to_delete);
    }

    if !waiting_to_delete.is_empty() {
        sqlx::query(
            "DELETE FROM career_races_waiting \
             WHERE replay_id = ANY($1) AND recording_key IS NULL",
        )
        .bind(&waiting_to_delete)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(planned_sets.len())
}

pub async fn rewriteDirtyCareerRaceFiles(
    db: &PgPool,
    r2: &R2Client,
    thresholds: CareerRacePackThresholds,
) -> anyhow::Result<usize> {
    let has_files: bool = sqlx::query_scalar("SELECT to_regclass('career_race_files') IS NOT NULL")
        .fetch_one(db)
        .await?;
    if !has_files {
        return Ok(0);
    }

    let dirty_files: Vec<DirtyCareerRaceFile> = sqlx::query_as(
        "SELECT file_id, file_key \
         FROM career_race_files \
         WHERE dirty_since IS NOT NULL \
         ORDER BY dirty_since ASC",
    )
    .fetch_all(db)
    .await?;

    let mut rewritten = 0usize;
    for old_file in dirty_files {
        let remaining: Vec<RemainingCareerRaceSet> = sqlx::query_as(
            "SELECT set_id, account_id, replay_ids, block_offset, block_bytes \
             FROM career_race_sets \
             WHERE file_id = $1 AND deleted_at IS NULL \
             ORDER BY block_offset ASC, set_id ASC",
        )
        .bind(old_file.file_id)
        .fetch_all(db)
        .await?;

        if remaining.is_empty() {
            let mut tx = db.begin().await?;
            sqlx::query(
                "DELETE FROM career_race_sets WHERE file_id = $1 AND deleted_at IS NOT NULL",
            )
            .bind(old_file.file_id)
            .execute(&mut *tx)
            .await?;

            let deleted_file = sqlx::query(
                "DELETE FROM career_race_files \
                 WHERE file_id = $1 \
                   AND NOT EXISTS (SELECT 1 FROM career_race_sets WHERE file_id = $1)",
            )
            .bind(old_file.file_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            tx.commit().await?;

            if deleted_file > 0 {
                let _ = r2
                    .deleteObject(r2.replaysBucket(), &old_file.file_key)
                    .await;
                rewritten += 1;
            }
            continue;
        }

        let mut frame_cache: HashMap<(i64, i32), Vec<Value>> = HashMap::new();
        let mut rewrite_sets: Vec<PlannedCareerRaceSet> = Vec::with_capacity(remaining.len());

        for set in &remaining {
            let cache_key = (set.block_offset, set.block_bytes);
            if let std::collections::hash_map::Entry::Vacant(entry) = frame_cache.entry(cache_key) {
                let frame_bytes = r2
                    .getObjectRange(
                        r2.replaysBucket(),
                        &old_file.file_key,
                        set.block_offset,
                        set.block_bytes,
                    )
                    .await?
                    .with_context(|| {
                        format!(
                            "missing frame bytes {}:{} in {}",
                            set.block_offset, set.block_bytes, old_file.file_key
                        )
                    })?;
                let lines = decodeMultiFrameJsonlLines(&frame_bytes)?;
                entry.insert(lines);
            }

            let wanted: HashSet<String> = set.replay_ids.iter().map(Uuid::to_string).collect();
            let filtered_lines: Vec<Value> = frame_cache
                .get(&cache_key)
                .into_iter()
                .flatten()
                .filter(|line| {
                    line.get("account_id").and_then(Value::as_str) == Some(set.account_id.as_str())
                        && line
                            .get("replay_id")
                            .and_then(Value::as_str)
                            .is_some_and(|id| wanted.contains(id))
                })
                .cloned()
                .collect();

            rewrite_sets.push(PlannedCareerRaceSet {
                set_id: set.set_id,
                account_id: set.account_id.clone(),
                is_career_known: true,
                region: String::new(),
                recorded_at: Utc::now(),
                signed: true,
                replay_ids: set.replay_ids.clone(),
                turns: Vec::new(),
                race_ids: Vec::new(),
                ranks: Vec::new(),
                lines: filtered_lines,
                waiting_replay_ids_to_delete: Vec::new(),
                old_file_id: Some(old_file.file_id),
                is_update: true,
            });
        }

        let new_file_key = newCareerRaceFileKey(Utc::now());
        let encoded = writeAndVerifyMultiFrameArchive(
            &rewrite_sets,
            thresholds.frame_target_races,
            r2,
            &new_file_key,
        )
        .await?;
        let new_race_count: i32 = rewrite_sets.iter().map(|s| s.lines.len() as i32).sum();

        let mut tx = db.begin().await?;
        let new_file_id: i32 = sqlx::query_scalar(
            "INSERT INTO career_race_files (file_key, file_bytes, race_count) \
             VALUES ($1, $2, $3) RETURNING file_id",
        )
        .bind(&new_file_key)
        .bind(encoded.file_bytes)
        .bind(new_race_count)
        .fetch_one(&mut *tx)
        .await?;

        for (set, (block_offset, block_bytes)) in rewrite_sets.iter().zip(encoded.placements.iter())
        {
            sqlx::query(
                "UPDATE career_race_sets \
                 SET file_id = $3, block_offset = $4, block_bytes = $5 \
                 WHERE set_id = $1 AND file_id = $2 AND deleted_at IS NULL",
            )
            .bind(set.set_id)
            .bind(old_file.file_id)
            .bind(new_file_id)
            .bind(*block_offset)
            .bind(*block_bytes)
            .execute(&mut *tx)
            .await?;
        }

        sqlx::query("DELETE FROM career_race_sets WHERE file_id = $1 AND deleted_at IS NOT NULL")
            .bind(old_file.file_id)
            .execute(&mut *tx)
            .await?;

        let deleted_old = sqlx::query(
            "DELETE FROM career_race_files \
             WHERE file_id = $1 \
               AND NOT EXISTS (SELECT 1 FROM career_race_sets WHERE file_id = $1)",
        )
        .bind(old_file.file_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        tx.commit().await?;

        if deleted_old > 0 {
            let _ = r2
                .deleteObject(r2.replaysBucket(), &old_file.file_key)
                .await;
            rewritten += 1;
        }
    }

    Ok(rewritten)
}

pub async fn cleanupUnusedCareerRaceFiles(db: &PgPool, r2: &R2Client) -> anyhow::Result<usize> {
    let has_files: bool = sqlx::query_scalar("SELECT to_regclass('career_race_files') IS NOT NULL")
        .fetch_one(db)
        .await?;
    if !has_files {
        return Ok(0);
    }

    let cutoff = Utc::now() - chrono::Duration::hours(24);
    let objects = r2
        .listObjects(r2.replaysBucket(), &format!("{CAREER_RACES_FILE_PREFIX}/"))
        .await?;
    let mut removed = 0usize;
    for (key, modified) in objects {
        if modified.is_some_and(|ts| ts > cutoff) {
            continue;
        }
        let referenced: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM career_race_files WHERE file_key = $1)",
        )
        .bind(&key)
        .fetch_one(db)
        .await?;
        if !referenced {
            r2.deleteObject(r2.replaysBucket(), &key).await?;
            removed += 1;
        }
    }
    Ok(removed)
}

async fn planReadyCareerSets(
    db: &PgPool,
    r2: &R2Client,
    thresholds: CareerRacePackThresholds,
) -> anyhow::Result<Option<Vec<PlannedCareerRaceSet>>> {
    let has_tables: bool = sqlx::query_scalar(
        "SELECT to_regclass('career_races_waiting') IS NOT NULL \
           AND to_regclass('career_race_sets') IS NOT NULL \
           AND to_regclass('career_race_files') IS NOT NULL",
    )
    .fetch_one(db)
    .await?;
    if !has_tables {
        return Ok(None);
    }

    let waiting: Vec<WaitingCareerRaceRow> = sqlx::query_as(
        "SELECT w.replay_id, w.account_id, w.run_id, w.region, w.turn, w.race_id, \
                w.recorded_at, w.signed, w.sim_status, w.sim_engine_build, \
                w.recording_key, w.setup \
         FROM career_races_waiting w \
         WHERE w.sim_status <> 'pending' \
           AND w.setup IS NOT NULL \
           AND NOT EXISTS ( \
               SELECT 1 FROM career_race_sets s \
               WHERE s.account_id = w.account_id \
                 AND w.replay_id = ANY(s.replay_ids) \
           ) \
         ORDER BY w.recorded_at ASC, w.replay_id ASC",
    )
    .fetch_all(db)
    .await?;
    if waiting.is_empty() {
        return Ok(None);
    }

    let pending_known: HashSet<(String, Uuid)> = sqlx::query_as::<_, (String, Uuid)>(
        "SELECT DISTINCT account_id, run_id \
         FROM career_races_waiting \
         WHERE sim_status = 'pending' AND run_id IS NOT NULL",
    )
    .fetch_all(db)
    .await?
    .into_iter()
    .collect();

    let pending_unknown_accounts: HashSet<String> = sqlx::query_scalar::<_, String>(
        "SELECT DISTINCT account_id \
         FROM career_races_waiting \
         WHERE sim_status = 'pending' AND run_id IS NULL",
    )
    .fetch_all(db)
    .await?
    .into_iter()
    .collect();

    let mut candidate_run_ids: Vec<Uuid> = Vec::new();
    let mut candidate_unknown_accounts: Vec<String> = Vec::new();
    let mut known_groups: BTreeMap<(String, Uuid), Vec<WaitingCareerRaceRow>> = BTreeMap::new();
    let mut unknown_groups: BTreeMap<String, Vec<WaitingCareerRaceRow>> = BTreeMap::new();

    for row in waiting {
        if let Some(run_id) = row.run_id {
            if pending_known.contains(&(row.account_id.clone(), run_id)) {
                continue;
            }
            candidate_run_ids.push(run_id);
            known_groups
                .entry((row.account_id.clone(), run_id))
                .or_default()
                .push(row);
        } else {
            if pending_unknown_accounts.contains(&row.account_id) {
                continue;
            }
            candidate_unknown_accounts.push(row.account_id.clone());
            unknown_groups
                .entry(row.account_id.clone())
                .or_default()
                .push(row);
        }
    }

    candidate_run_ids.sort_unstable();
    candidate_run_ids.dedup();
    candidate_unknown_accounts.sort();
    candidate_unknown_accounts.dedup();

    let ended_runs: HashSet<Uuid> = if candidate_run_ids.is_empty() {
        HashSet::new()
    } else {
        sqlx::query_scalar::<_, Uuid>(
            "SELECT run_id FROM training_runs \
             WHERE run_id = ANY($1) AND status IN ('completed', 'abandoned')",
        )
        .bind(&candidate_run_ids)
        .fetch_all(db)
        .await?
        .into_iter()
        .collect()
    };

    let existing_known_sets: HashMap<Uuid, ExistingCareerRaceSet> = if candidate_run_ids.is_empty()
    {
        HashMap::new()
    } else {
        sqlx::query_as::<_, ExistingCareerRaceSet>(
            "SELECT s.set_id, s.account_id, s.region, s.recorded_at, \
                    s.signed, s.replay_ids, s.turns, s.race_ids, s.ranks, s.file_id, \
                    s.block_offset, s.block_bytes, f.file_key \
             FROM career_race_sets s \
             JOIN career_race_files f ON f.file_id = s.file_id \
             WHERE s.set_id = ANY($1) AND s.deleted_at IS NULL",
        )
        .bind(&candidate_run_ids)
        .fetch_all(db)
        .await?
        .into_iter()
        .map(|s| (s.set_id, s))
        .collect()
    };

    let existing_unknown_sets: Vec<ExistingCareerRaceSet> = if candidate_unknown_accounts.is_empty()
    {
        Vec::new()
    } else {
        sqlx::query_as::<_, ExistingCareerRaceSet>(
            "SELECT s.set_id, s.account_id, s.region, s.recorded_at, \
                    s.signed, s.replay_ids, s.turns, s.race_ids, s.ranks, s.file_id, \
                    s.block_offset, s.block_bytes, f.file_key \
             FROM career_race_sets s \
             JOIN career_race_files f ON f.file_id = s.file_id \
             WHERE s.account_id = ANY($1) AND s.is_career_known = FALSE AND s.deleted_at IS NULL \
             ORDER BY s.recorded_at ASC",
        )
        .bind(&candidate_unknown_accounts)
        .fetch_all(db)
        .await?
    };

    let now = Utc::now();
    let idle_cutoff = now - chrono::Duration::days(thresholds.idle_days);
    let mut ready_candidates: Vec<ReadyCareerCandidate> = Vec::new();

    for ((_account_id, run_id), rows) in known_groups {
        let max_recorded = rows.iter().map(|r| r.recorded_at).max().unwrap_or(now);
        let existing = existing_known_sets.get(&run_id).cloned();
        let is_ready =
            ended_runs.contains(&run_id) || existing.is_some() || max_recorded <= idle_cutoff;
        if is_ready {
            ready_candidates.push(ReadyCareerCandidate {
                max_recorded,
                existing,
                is_career_known: true,
                rows,
            });
        }
    }

    for (account_id, mut rows) in unknown_groups {
        rows.sort_by_key(|r| (r.recorded_at, r.replay_id));
        let mut attached: HashMap<Uuid, Vec<WaitingCareerRaceRow>> = HashMap::new();
        let mut unattached: Vec<WaitingCareerRaceRow> = Vec::new();

        for row in rows {
            if let Some(target_set) = existing_unknown_sets.iter().find(|s| {
                s.account_id == account_id
                    && (row.recorded_at - s.recorded_at).num_hours().abs()
                        <= CAREER_RACE_UNKNOWN_SET_WINDOW_HOURS
            }) {
                attached.entry(target_set.set_id).or_default().push(row);
            } else {
                unattached.push(row);
            }
        }

        for (set_id, group) in attached {
            if let Some(existing) = existing_unknown_sets.iter().find(|s| s.set_id == set_id) {
                let max_recorded = group.iter().map(|r| r.recorded_at).max().unwrap_or(now);
                ready_candidates.push(ReadyCareerCandidate {
                    max_recorded,
                    existing: Some(existing.clone()),
                    is_career_known: false,
                    rows: group,
                });
            }
        }

        for cluster in clusterUnknownCareerRows(unattached) {
            let max_recorded = cluster.iter().map(|r| r.recorded_at).max().unwrap_or(now);
            if max_recorded <= idle_cutoff {
                ready_candidates.push(ReadyCareerCandidate {
                    max_recorded,
                    existing: None,
                    is_career_known: false,
                    rows: cluster,
                });
            }
        }
    }

    if ready_candidates.is_empty() {
        return Ok(None);
    }

    let oldest_ready = ready_candidates
        .iter()
        .map(|c| c.max_recorded)
        .min()
        .unwrap_or(now);
    let wait_cutoff = now - chrono::Duration::hours(thresholds.ready_max_wait_hours);
    if ready_candidates.len() < thresholds.ready_batch_count && oldest_ready > wait_cutoff {
        return Ok(None);
    }

    let mut planned = Vec::with_capacity(ready_candidates.len());
    for candidate in ready_candidates {
        planned.push(
            buildPlannedSet(
                r2,
                candidate.existing,
                candidate.is_career_known,
                candidate.rows,
            )
            .await?,
        );
    }
    Ok(Some(planned))
}

fn clusterUnknownCareerRows(mut rows: Vec<WaitingCareerRaceRow>) -> Vec<Vec<WaitingCareerRaceRow>> {
    rows.sort_by_key(|r| (r.recorded_at, r.replay_id));
    let mut clusters: Vec<Vec<WaitingCareerRaceRow>> = Vec::new();
    for row in rows {
        let attach = clusters
            .last()
            .and_then(|c| c.first())
            .is_some_and(|first| {
                (row.recorded_at - first.recorded_at).num_hours()
                    <= CAREER_RACE_UNKNOWN_SET_WINDOW_HOURS
            });
        if attach {
            clusters.last_mut().unwrap().push(row);
        } else {
            clusters.push(vec![row]);
        }
    }
    clusters
}

async fn buildPlannedSet(
    r2: &R2Client,
    existing: Option<ExistingCareerRaceSet>,
    is_career_known: bool,
    rows: Vec<WaitingCareerRaceRow>,
) -> anyhow::Result<PlannedCareerRaceSet> {
    struct Entry {
        replay_id: Uuid,
        turn: i16,
        race_id: i32,
        rank: i16,
        recorded_at: DateTime<Utc>,
        line: Value,
    }

    let mut entries: Vec<Entry> = Vec::new();
    let mut seen_ids: HashSet<Uuid> = HashSet::new();

    if let Some(ref ex) = existing {
        let frame_bytes = r2
            .getObjectRange(
                r2.replaysBucket(),
                &ex.file_key,
                ex.block_offset,
                ex.block_bytes,
            )
            .await?
            .with_context(|| format!("missing frame for existing set {}", ex.set_id))?;
        let old_lines = decodeMultiFrameJsonlLines(&frame_bytes)?;
        let mut line_by_id: HashMap<Uuid, Value> = HashMap::new();
        for line in old_lines {
            if line.get("account_id").and_then(Value::as_str) != Some(ex.account_id.as_str()) {
                continue;
            }
            if let Some(rid) = line
                .get("replay_id")
                .and_then(Value::as_str)
                .and_then(|s| Uuid::parse_str(s).ok())
            {
                line_by_id.insert(rid, line);
            }
        }

        for i in 0..ex.replay_ids.len() {
            let rid = ex.replay_ids[i];
            let Some(line) = line_by_id.remove(&rid) else {
                continue;
            };
            let turn = ex.turns.get(i).copied().unwrap_or(0);
            let race_id = ex.race_ids.get(i).copied().unwrap_or(0);
            let rank = ex.ranks.get(i).copied().unwrap_or(0);
            let rec_at = line
                .get("recorded_at")
                .and_then(Value::as_str)
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc))
                .unwrap_or(ex.recorded_at);
            seen_ids.insert(rid);
            entries.push(Entry {
                replay_id: rid,
                turn,
                race_id,
                rank,
                recorded_at: rec_at,
                line,
            });
        }
    }

    let first = &rows[0];
    let set_id = existing
        .as_ref()
        .map(|e| e.set_id)
        .or(first.run_id)
        .unwrap_or_else(Uuid::new_v4);
    let account_id = existing
        .as_ref()
        .map(|e| e.account_id.clone())
        .unwrap_or_else(|| first.account_id.clone());
    let region = existing
        .as_ref()
        .map(|e| e.region.clone())
        .unwrap_or_else(|| first.region.clone());
    let mut signed = existing.as_ref().is_none_or(|e| e.signed);
    let mut waiting_replay_ids_to_delete = Vec::with_capacity(rows.len());

    for row in rows {
        if row.recording_key.is_none() {
            waiting_replay_ids_to_delete.push(row.replay_id);
        }
        if !seen_ids.insert(row.replay_id) {
            continue;
        }
        signed &= row.signed;
        let setup_bytes = row
            .setup
            .as_deref()
            .context("career race waiting row missing setup bytes")?;
        let setup_val: Value = serde_json::from_slice(&decompressBytes(setup_bytes)?)?;
        let rank = extractOwnRankFromSetup(&setup_val);
        let line = json!({
            "v": 1,
            "replay_id": row.replay_id,
            "run_id": row.run_id,
            "account_id": row.account_id,
            "region": row.region,
            "turn": row.turn,
            "race_id": row.race_id,
            "recorded_at": row.recorded_at,
            "sim_status": row.sim_status,
            "engine_build": row.sim_engine_build,
            "setup": setup_val,
        });
        entries.push(Entry {
            replay_id: row.replay_id,
            turn: row.turn.unwrap_or(0),
            race_id: row.race_id.unwrap_or(0),
            rank,
            recorded_at: row.recorded_at,
            line,
        });
    }

    entries.sort_by_key(|e| {
        (
            if e.turn > 0 { e.turn } else { i16::MAX },
            e.recorded_at,
            e.replay_id,
        )
    });

    let recorded_at = existing.as_ref().map(|e| e.recorded_at).unwrap_or_else(|| {
        entries
            .first()
            .map(|e| e.recorded_at)
            .unwrap_or_else(Utc::now)
    });

    let mut replay_ids = Vec::with_capacity(entries.len());
    let mut turns = Vec::with_capacity(entries.len());
    let mut race_ids = Vec::with_capacity(entries.len());
    let mut ranks = Vec::with_capacity(entries.len());
    let mut lines = Vec::with_capacity(entries.len());

    for entry in entries {
        replay_ids.push(entry.replay_id);
        turns.push(entry.turn);
        race_ids.push(entry.race_id);
        ranks.push(entry.rank);
        lines.push(entry.line);
    }

    Ok(PlannedCareerRaceSet {
        set_id,
        account_id,
        is_career_known,
        region,
        recorded_at,
        signed,
        replay_ids,
        turns,
        race_ids,
        ranks,
        lines,
        waiting_replay_ids_to_delete,
        old_file_id: existing.as_ref().map(|e| e.file_id),
        is_update: existing.is_some(),
    })
}

pub(crate) async fn writeAndVerifyMultiFrameArchive(
    sets: &[PlannedCareerRaceSet],
    frame_target_races: usize,
    r2: &R2Client,
    file_key: &str,
) -> anyhow::Result<EncodedCareerRaceArchive> {
    let temp_path = std::env::temp_dir().join(format!(
        "umamoe-career-archive-{}.jsonl.zst",
        Uuid::new_v4()
    ));

    let mut placements: Vec<(i64, i32)> = vec![(0, 0); sets.len()];
    let mut expected_frames: Vec<(i64, i32, Vec<Value>)> = Vec::new();
    let mut current_offset = 0i64;

    let write_res: anyhow::Result<()> = (|| {
        let mut out_file = std::fs::File::create(&temp_path)?;
        let mut idx = 0usize;

        while idx < sets.len() {
            let mut encoder =
                zstd::stream::Encoder::new(Vec::new(), CAREER_RACE_ARCHIVE_ZSTD_LEVEL)?;
            let mut frame_races = 0usize;
            let mut frame_lines = Vec::new();
            let frame_start_idx = idx;

            while idx < sets.len() {
                for line in &sets[idx].lines {
                    let bytes = serde_json::to_vec(line)?;
                    encoder.write_all(&bytes)?;
                    encoder.write_all(b"\n")?;
                    frame_lines.push(line.clone());
                }
                frame_races += sets[idx].lines.len();
                idx += 1;
                if frame_races >= frame_target_races {
                    break;
                }
            }

            let frame_bytes = encoder.finish()?;
            let block_offset = current_offset;
            let block_len = i32::try_from(frame_bytes.len())?;
            out_file.write_all(&frame_bytes)?;
            current_offset += frame_bytes.len() as i64;

            for placement in &mut placements[frame_start_idx..idx] {
                *placement = (block_offset, block_len);
            }
            expected_frames.push((block_offset, block_len, frame_lines));
        }

        out_file.sync_data()?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&temp_path);
        return Err(err);
    }

    let archive_bytes = match std::fs::read(&temp_path) {
        Ok(b) => {
            let _ = std::fs::remove_file(&temp_path);
            b
        }
        Err(err) => {
            let _ = std::fs::remove_file(&temp_path);
            return Err(err.into());
        }
    };

    let file_bytes = archive_bytes.len() as i64;
    r2.putObject(
        r2.replaysBucket(),
        file_key,
        archive_bytes,
        CAREER_RACE_ZSTD_CONTENT_TYPE,
        None,
    )
    .await?;

    let read_back = r2
        .getObject(r2.replaysBucket(), file_key)
        .await?
        .context("read-back of uploaded career race archive returned NotFound")?;

    verifyMultiFrameArchiveBytes(
        &read_back,
        file_bytes,
        &expected_frames,
        CAREER_RACE_UNPACKED_LIMIT_BYTES,
    )?;

    Ok(EncodedCareerRaceArchive {
        file_bytes,
        placements,
    })
}

fn verifyMultiFrameArchiveBytes(
    read_back: &[u8],
    expected_file_bytes: i64,
    expected_frames: &[(i64, i32, Vec<Value>)],
    frame_unpacked_limit: usize,
) -> anyhow::Result<()> {
    if read_back.len() as i64 != expected_file_bytes {
        bail!("career race archive byte length mismatch after read-back");
    }

    let mut covered_bytes = 0usize;
    for (offset, len, expected_lines) in expected_frames {
        let start = usize::try_from(*offset)?;
        let frame_len = usize::try_from(*len)?;
        if start != covered_bytes {
            bail!("career race frame gap at offset {offset}");
        }
        let end = start + frame_len;
        let frame_slice = read_back
            .get(start..end)
            .context("career race frame slice out of bounds")?;
        let decoded_frame = decodeMultiFrameJsonlLinesWithLimit(frame_slice, frame_unpacked_limit)?;
        if decoded_frame.len() != expected_lines.len() {
            bail!("career race frame line count mismatch at offset {offset}");
        }
        for (actual, expected) in decoded_frame.iter().zip(expected_lines.iter()) {
            if actual != expected {
                bail!("career race frame line mismatch at offset {offset}");
            }
        }
        covered_bytes = end;
    }

    if covered_bytes != read_back.len() {
        bail!("career race archive trailing bytes after last verified frame");
    }
    Ok(())
}

pub fn decodeMultiFrameJsonlLines(data: &[u8]) -> anyhow::Result<Vec<Value>> {
    decodeMultiFrameJsonlLinesWithLimit(data, CAREER_RACE_UNPACKED_LIMIT_BYTES)
}

fn decodeMultiFrameJsonlLinesWithLimit(
    data: &[u8],
    unpacked_limit: usize,
) -> anyhow::Result<Vec<Value>> {
    let mut unpacked = Vec::new();
    let mut cursor = Cursor::new(data);
    while (cursor.position() as usize) < data.len() {
        let remaining = (unpacked_limit + 1).saturating_sub(unpacked.len());
        if remaining == 0 {
            bail!("career race archive exceeds unpacked size limit");
        }
        let decoder = zstd::stream::Decoder::new(&mut cursor)?;
        let mut frame_out = Vec::new();
        decoder.take(remaining as u64).read_to_end(&mut frame_out)?;
        unpacked.extend_from_slice(&frame_out);
        if unpacked.len() > unpacked_limit {
            bail!("career race archive exceeds unpacked size limit");
        }
    }

    let text = String::from_utf8(unpacked).context("career race archive is not valid UTF-8")?;
    let mut lines = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        lines.push(serde_json::from_str::<Value>(trimmed)?);
    }
    Ok(lines)
}

pub fn extractSingleLineFromFrame(
    frame_bytes: &[u8],
    account_id: &str,
    replay_id: Uuid,
) -> anyhow::Result<Option<Value>> {
    let target_id = replay_id.to_string();
    for line in decodeMultiFrameJsonlLines(frame_bytes)? {
        if line.get("account_id").and_then(Value::as_str) == Some(account_id)
            && line.get("replay_id").and_then(Value::as_str) == Some(target_id.as_str())
        {
            return Ok(Some(line));
        }
    }
    Ok(None)
}

pub fn extractOwnRankFromSetup(setup: &Value) -> i16 {
    let data = setup.get("data").filter(|v| v.is_object()).unwrap_or(setup);
    let room = data
        .get("room_info")
        .or_else(|| data.get("roomInfo"))
        .unwrap_or(&Value::Null);
    let own_gates: Vec<i64> = data
        .get("own_gates")
        .or_else(|| room.get("own_gates"))
        .or_else(|| setup.get("own_gates"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_i64)
        .collect();

    if own_gates.is_empty() {
        return 0;
    }

    let mut best_rank: Option<i16> = None;
    if let Some(ranks) = data
        .get("ranks")
        .or_else(|| room.get("ranks"))
        .or_else(|| setup.get("ranks"))
        .and_then(Value::as_array)
    {
        for &gate in &own_gates {
            if let Ok(idx) = usize::try_from(gate - 1) {
                if let Some(rank) = ranks
                    .get(idx)
                    .and_then(Value::as_i64)
                    .and_then(|r| i16::try_from(r).ok())
                    .filter(|&r| r > 0)
                {
                    best_rank = Some(best_rank.map_or(rank, |cur| cur.min(rank)));
                }
            }
        }
        if let Some(rank) = best_rank {
            return rank;
        }
    }

    let own_gate_set: HashSet<i64> = own_gates.into_iter().collect();
    let mut inspect_horses = |arr: &Vec<Value>| {
        for horse in arr {
            let frame_order = horse
                .get("frame_order")
                .or_else(|| horse.get("frameOrder"))
                .and_then(Value::as_i64);
            if !frame_order.is_some_and(|g| own_gate_set.contains(&g)) {
                continue;
            }
            let rank = horse
                .get("finish_order")
                .or_else(|| horse.get("finishOrder"))
                .or_else(|| horse.get("rank"))
                .and_then(Value::as_i64)
                .and_then(|r| i16::try_from(r).ok())
                .filter(|&r| r > 0);
            if let Some(r) = rank {
                best_rank = Some(best_rank.map_or(r, |cur| cur.min(r)));
            }
        }
    };

    if let Some(horses) = data
        .get("race_horse_data_array")
        .or_else(|| data.get("raceHorseDataArray"))
        .and_then(Value::as_array)
    {
        inspect_horses(horses);
    }
    if let Some(results) = data
        .get("race_result_array")
        .or_else(|| data.get("raceResultArray"))
        .and_then(Value::as_array)
    {
        for res in results {
            if let Some(horses) = res
                .get("race_horse_data_array")
                .or_else(|| res.get("raceHorseDataArray"))
                .and_then(Value::as_array)
            {
                inspect_horses(horses);
            }
        }
    }

    best_rank.unwrap_or(0)
}

fn newCareerRaceFileKey(now: DateTime<Utc>) -> String {
    format!(
        "{CAREER_RACES_FILE_PREFIX}/{}/{}.jsonl.zst",
        now.format("%Y/%m/%d"),
        Uuid::new_v4()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::career_races::CAREER_RACE_FRAME_TARGET_RACES;
    use crate::types::r2::R2Config;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{HeaderMap, Method, StatusCode, Uri};

    async fn spawnMockR2() -> (
        R2Client,
        std::sync::Arc<std::sync::Mutex<HashMap<String, Vec<u8>>>>,
    ) {
        type Store = std::sync::Arc<std::sync::Mutex<HashMap<String, Vec<u8>>>>;
        let store: Store = std::sync::Arc::new(std::sync::Mutex::new(HashMap::new()));
        let store_clone = Arc::clone(&store);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = listener.local_addr().unwrap().to_string();
        let app = axum::Router::new()
            .fallback(
                move |State(store): State<Store>,
                      method: Method,
                      uri: Uri,
                      headers: HeaderMap,
                      body: Bytes| async move {
                    let path = uri.path().trim_start_matches('/').to_string();
                    match method {
                        Method::PUT => {
                            store.lock().unwrap().insert(path, body.to_vec());
                            (StatusCode::OK, Vec::new())
                        }
                        Method::GET => {
                            let guard = store.lock().unwrap();
                            let Some(bytes) = guard.get(&path) else {
                                return (StatusCode::NOT_FOUND, Vec::new());
                            };
                            if let Some(range) = headers
                                .get(axum::http::header::RANGE)
                                .and_then(|v| v.to_str().ok())
                            {
                                if let Some(spec) = range.strip_prefix("bytes=") {
                                    if let Some((start_s, end_s)) = spec.split_once('-') {
                                        let start: usize = start_s.parse().unwrap_or(0);
                                        let end: usize = end_s.parse().unwrap_or(bytes.len());
                                        let slice = bytes
                                            .get(start..=end.min(bytes.len().saturating_sub(1)))
                                            .unwrap_or(&[]);
                                        return (StatusCode::PARTIAL_CONTENT, slice.to_vec());
                                    }
                                }
                            }
                            (StatusCode::OK, bytes.clone())
                        }
                        Method::DELETE => {
                            store.lock().unwrap().remove(&path);
                            (StatusCode::OK, Vec::new())
                        }
                        _ => (StatusCode::METHOD_NOT_ALLOWED, Vec::new()),
                    }
                },
            )
            .with_state(store_clone);
        tokio::spawn(async move { axum::serve(listener, app).await });
        let client = R2Client::forTests(R2Config {
            endpoint: format!("http://{host}"),
            host,
            access_key_id: "key".into(),
            secret_access_key: "secret".into(),
            runs_bucket: "runs".into(),
            replays_bucket: "replays".into(),
            shares_bucket: "shares".into(),
            crashes_bucket: "crashes".into(),
        });
        (client, store)
    }

    fn makeSet(account: &str, count: usize) -> PlannedCareerRaceSet {
        let set_id = Uuid::new_v4();
        let mut replay_ids = Vec::with_capacity(count);
        let mut turns = Vec::with_capacity(count);
        let mut race_ids = Vec::with_capacity(count);
        let mut ranks = Vec::with_capacity(count);
        let mut lines = Vec::with_capacity(count);
        for i in 0..count {
            let rid = Uuid::new_v4();
            let turn = (i as i16) + 1;
            replay_ids.push(rid);
            turns.push(turn);
            race_ids.push(910000 + i as i32);
            ranks.push(1);
            lines.push(json!({
                "v": 1,
                "replay_id": rid,
                "run_id": set_id,
                "account_id": account,
                "region": "global",
                "turn": turn,
                "race_id": 910000 + i as i32,
                "recorded_at": "2026-12-30T12:00:00Z",
                "sim_status": "verified",
                "engine_build": "sim-1",
                "setup": {
                    "own_gates": [3],
                    "race_horse_data_array": [
                        { "frame_order": 3, "finish_order": 1, "unknown_runner_attr": "kept" }
                    ]
                }
            }));
        }
        PlannedCareerRaceSet {
            set_id,
            account_id: account.into(),
            is_career_known: true,
            region: "global".into(),
            recorded_at: Utc::now(),
            signed: true,
            replay_ids,
            turns,
            race_ids,
            ranks,
            lines,
            waiting_replay_ids_to_delete: Vec::new(),
            old_file_id: None,
            is_update: false,
        }
    }

    #[tokio::test]
    async fn multiFrameArchiveNeverSplitsCareerAt400AndSupportsRangeExtraction() {
        let (r2, store) = spawnMockR2().await;
        let set_a = makeSet("111", 390);
        let set_b = makeSet("222", 25);
        let set_c = makeSet("333", 10);
        let target_replay = set_b.replay_ids[12];
        let target_set_c = set_c.replay_ids[3];

        let file_key = newCareerRaceFileKey(Utc::now());
        let encoded = writeAndVerifyMultiFrameArchive(
            &[set_a.clone(), set_b.clone(), set_c.clone()],
            CAREER_RACE_FRAME_TARGET_RACES,
            &r2,
            &file_key,
        )
        .await
        .unwrap();

        assert_eq!(encoded.placements.len(), 3);
        assert_eq!(encoded.placements[0], encoded.placements[1]);
        assert_ne!(encoded.placements[1], encoded.placements[2]);
        assert_eq!(encoded.placements[2].0, i64::from(encoded.placements[1].1));

        let full = store
            .lock()
            .unwrap()
            .get(&format!("replays/{file_key}"))
            .unwrap()
            .clone();
        let all_lines = decodeMultiFrameJsonlLines(&full).unwrap();
        assert_eq!(all_lines.len(), 425);

        let (off_b, len_b) = encoded.placements[1];
        let frame_b = r2
            .getObjectRange(r2.replaysBucket(), &file_key, off_b, len_b)
            .await
            .unwrap()
            .unwrap();
        let extracted_b = extractSingleLineFromFrame(&frame_b, "222", target_replay)
            .unwrap()
            .unwrap();
        assert_eq!(
            extracted_b["setup"]["race_horse_data_array"][0]["unknown_runner_attr"],
            "kept"
        );
        assert!(extractSingleLineFromFrame(&frame_b, "111", target_replay)
            .unwrap()
            .is_none());

        let (off_c, len_c) = encoded.placements[2];
        let frame_c = r2
            .getObjectRange(r2.replaysBucket(), &file_key, off_c, len_c)
            .await
            .unwrap()
            .unwrap();
        let extracted_c = extractSingleLineFromFrame(&frame_c, "333", target_set_c)
            .unwrap()
            .unwrap();
        assert_eq!(extracted_c["account_id"], "333");
    }

    #[tokio::test]
    async fn killSwitchReturnsSkippedWithoutTouchingDb() {
        let db = sqlx::PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        let req: RaceReplayIngestRequest = serde_json::from_value(json!({
            "race_kind": "career",
            "replay_payload": { "race_horse_data_array": [] }
        }))
        .unwrap();
        let resp = ingestCareerRace(&db, None, None, false, Uuid::new_v4(), None, req)
            .await
            .unwrap();
        assert!(resp.skipped);
        assert_eq!(resp.status, "skipped");
        assert_eq!(resp.reason.as_deref(), Some("career_race_ingest_disabled"));
    }

    #[test]
    fn extractsBestOwnRankFromSetup() {
        let extracted = json!({
            "own_gates": [2],
            "ranks": [4, 1, 3],
            "race_horse_data_array": [
                { "frame_order": 1 },
                { "frame_order": 2 },
                { "frame_order": 3 }
            ]
        });
        assert_eq!(extractOwnRankFromSetup(&extracted), 1);

        let setup = json!({
            "own_gates": [4, 7],
            "race_horse_data_array": [
                { "frame_order": 1, "finish_order": 1 },
                { "frame_order": 4, "finish_order": 5 },
                { "frame_order": 7, "finish_order": 2 }
            ]
        });
        assert_eq!(extractOwnRankFromSetup(&setup), 2);
        assert_eq!(extractOwnRankFromSetup(&json!({})), 0);
    }

    #[test]
    fn verifiesMultiFrameArchivePerFrameWithoutWholeArchiveLimit() {
        let line_a = json!({ "v": 1, "replay_id": Uuid::new_v4(), "pad": "a".repeat(200) });
        let line_b = json!({ "v": 1, "replay_id": Uuid::new_v4(), "pad": "b".repeat(200) });

        let mut enc1 = zstd::stream::Encoder::new(Vec::new(), 3).unwrap();
        enc1.write_all(&serde_json::to_vec(&line_a).unwrap())
            .unwrap();
        enc1.write_all(b"\n").unwrap();
        let frame1 = enc1.finish().unwrap();

        let mut enc2 = zstd::stream::Encoder::new(Vec::new(), 3).unwrap();
        enc2.write_all(&serde_json::to_vec(&line_b).unwrap())
            .unwrap();
        enc2.write_all(b"\n").unwrap();
        let frame2 = enc2.finish().unwrap();

        let mut combined = Vec::new();
        combined.extend_from_slice(&frame1);
        combined.extend_from_slice(&frame2);

        let expected_frames = vec![
            (0i64, i32::try_from(frame1.len()).unwrap(), vec![line_a]),
            (
                i64::try_from(frame1.len()).unwrap(),
                i32::try_from(frame2.len()).unwrap(),
                vec![line_b],
            ),
        ];

        verifyMultiFrameArchiveBytes(&combined, combined.len() as i64, &expected_frames, 350)
            .unwrap();
        assert!(decodeMultiFrameJsonlLinesWithLimit(&combined, 350).is_err());
    }
}
