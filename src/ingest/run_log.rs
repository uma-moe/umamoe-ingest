use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context};
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::ingest::companion::{
    firstOfMonthUtc, mergeRunDoc, rebuildDeck, rebuildFinalStats, rebuildSparks,
    rebuildSummaryMetrics, runFolderPrefix, runJsonlKey, runLogZstKey, runMetaKey,
    runPackingJsonlKey, runTurnKey, runTurnsPrefix,
};
use crate::r2::{decompressBytes, zstdBytes, R2Client, R2Error};
use crate::types::companion::{NormalizedCareerSparks, RunMode};
use crate::types::run_log::{
    ClaimedCareerLog, FetchedTurnObject, PackSourceError, TurnEntry, ARCHIVE_ZSTD_LEVEL,
    CAREER_COMPACTION_TASK_NAME, COMPACTION_FAILURE_MISSING_TURNS,
    COMPACTION_FAILURE_REASON_MAX_CHARS, IDLE_CAREER_SWEEP_INTERVAL_SECS, LOGS_AT_ONCE,
    LOGS_PER_ROUND, PACK_AFTER_RENAME_WAIT_SECS, PACK_LOOP_PAUSE_SECS, PACK_RETRY_DELAY_MINUTES,
    TURN_FETCHES_AT_ONCE, ZSTD_CONTENT_TYPE,
};
use crate::workdir::{parseJsonlBytes, WorkDir};

pub async fn packLogs(db: PgPool, r2: Arc<R2Client>, work_dir: WorkDir) {
    loop {
        match packRound(&db, &r2, &work_dir).await {
            Ok(claimed) if claimed == LOGS_PER_ROUND as usize => continue,
            Ok(_) => {}
            Err(error) => tracing::warn!(%error, "could not look for finished career logs"),
        }
        tokio::time::sleep(Duration::from_secs(PACK_LOOP_PAUSE_SECS)).await;
    }
}

pub fn spawnIdleCareerSweepLoop(db: PgPool) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(Duration::from_secs(IDLE_CAREER_SWEEP_INTERVAL_SECS));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            interval.tick().await;
            match markIdleCareersForPacking(&db).await {
                Ok(updated) if updated > 0 => {
                    tracing::info!(updated, "Queued idle careers for packing");
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, "Failed to mark idle careers for packing");
                }
            }
        }
    })
}

pub async fn markIdleCareersForPacking(db: &PgPool) -> Result<u64, sqlx::Error> {
    let has_tables: bool = sqlx::query_scalar(
        "SELECT to_regclass('careers') IS NOT NULL AND to_regclass('career_checks') IS NOT NULL",
    )
    .fetch_one(db)
    .await?;
    if !has_tables {
        return Ok(0);
    }

    let has_failures: bool =
        sqlx::query_scalar("SELECT to_regclass('storage_copy_failures') IS NOT NULL")
            .fetch_one(db)
            .await?;

    let res = if has_failures {
        sqlx::query(
            r#"
            UPDATE career_checks cc
            SET pack_due = date_trunc('second', NOW())
            FROM careers c
            WHERE c.run_id = cc.run_id
              AND c.status <> 'completed'
              AND c.has_turn_log = TRUE
              AND cc.pack_due IS NULL
              AND c.file_format = 0
              AND c.updated_at < NOW() - INTERVAL '7 days'
              AND NOT EXISTS (
                  SELECT 1
                  FROM storage_copy_failures f
                  WHERE f.name = $1 AND f.id = cc.run_id
              )
            "#,
        )
        .bind(CAREER_COMPACTION_TASK_NAME)
        .execute(db)
        .await?
    } else {
        sqlx::query(
            r#"
            UPDATE career_checks cc
            SET pack_due = date_trunc('second', NOW())
            FROM careers c
            WHERE c.run_id = cc.run_id
              AND c.status <> 'completed'
              AND c.has_turn_log = TRUE
              AND cc.pack_due IS NULL
              AND c.file_format = 0
              AND c.updated_at < NOW() - INTERVAL '7 days'
            "#,
        )
        .execute(db)
        .await?
    };

    Ok(res.rows_affected())
}

pub(crate) async fn packRound(
    db: &PgPool,
    r2: &Arc<R2Client>,
    work_dir: &WorkDir,
) -> anyhow::Result<usize> {
    let logs = claimDueBatch(db, LOGS_PER_ROUND).await?;
    let found = logs.len();
    let mut jobs = JoinSet::new();

    for log in logs {
        if jobs.len() == LOGS_AT_ONCE {
            jobs.join_next().await;
        }
        let (db, r2, work_dir) = (db.clone(), r2.clone(), work_dir.clone());
        jobs.spawn(async move {
            let run_id = log.run_id;
            let wait = Duration::from_secs(PACK_AFTER_RENAME_WAIT_SECS);
            if let Err(error) = packOne(&db, &r2, &work_dir, &log, wait).await {
                tracing::warn!(%error, %run_id, "could not pack career log; retrying later");
                let _ = markPackRetry(&db, run_id, log.pack_due).await;
            }
        });
    }
    while jobs.join_next().await.is_some() {}
    Ok(found)
}

pub(crate) async fn claimDueBatch(
    db: &PgPool,
    limit: i64,
) -> Result<Vec<ClaimedCareerLog>, sqlx::Error> {
    let has_tables: bool = sqlx::query_scalar(
        "SELECT to_regclass('careers') IS NOT NULL AND to_regclass('career_checks') IS NOT NULL",
    )
    .fetch_one(db)
    .await?;
    if !has_tables {
        return Ok(Vec::new());
    }

    let mut tx = db.begin().await?;
    let rows: Vec<ClaimedCareerLog> = sqlx::query_as(
        r#"
        WITH due AS (
            SELECT cc.run_id
            FROM career_checks cc
            JOIN careers c ON c.run_id = cc.run_id
            WHERE cc.pack_due IS NOT NULL
              AND cc.pack_due <= NOW()
              AND (cc.packing_until IS NULL OR cc.packing_until < NOW())
              AND c.run_mode IN ('manual', 'independent')
            ORDER BY
                (c.completed_at IS NOT NULL AND c.completed_at > NOW() - INTERVAL '1 day') DESC,
                cc.pack_due ASC
            LIMIT $1
            FOR UPDATE OF cc SKIP LOCKED
        ),
        claimed AS (
            UPDATE career_checks cc
            SET packing_until = NOW() + INTERVAL '5 minutes'
            FROM due
            WHERE cc.run_id = due.run_id
            RETURNING cc.run_id, cc.saved_turns, cc.pack_due
        )
        SELECT
            c.run_id,
            c.account_id,
            c.region,
            c.scenario_id,
            c.run_mode,
            c.status,
            c.card_id,
            c.trained_chara_id,
            c.has_turn_log,
            c.turn_count,
            c.last_turn,
            c.rank_score,
            c.luck_score,
            c.speed,
            c.stamina,
            c.power,
            c.guts,
            c.wit,
            c.deck_card_ids,
            c.deck_limit_breaks,
            c.talent_level,
            c.fans,
            c.races_run,
            c.unspent_sp,
            c.blue_type,
            c.blue_stars,
            c.pink_type,
            c.pink_stars,
            c.green_stars,
            c.white_count,
            c.sparks_3star,
            c.factor_ids,
            c.factor_levels,
            c.extra,
            claimed.saved_turns,
            c.file_format,
            c.file_month,
            c.share_id,
            c.started_at,
            c.completed_at,
            c.created_at,
            claimed.pack_due
        FROM claimed
        JOIN careers c ON c.run_id = claimed.run_id
        "#,
    )
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(rows)
}

pub(crate) async fn markPackRetry(
    db: &PgPool,
    run_id: Uuid,
    claimed_due: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let retry_at = Utc::now() + chrono::Duration::minutes(PACK_RETRY_DELAY_MINUTES);
    sqlx::query(
        "UPDATE career_checks SET packing_until = NULL, pack_due = $3 \
         WHERE run_id = $1 \
           AND (pack_due IS NULL OR pack_due::timestamptz(0) = $2::timestamptz(0))",
    )
    .bind(run_id)
    .bind(claimed_due)
    .bind(retry_at)
    .execute(db)
    .await?;
    Ok(())
}

pub(crate) async fn packOne(
    db: &PgPool,
    r2: &Arc<R2Client>,
    work_dir: &WorkDir,
    log: &ClaimedCareerLog,
    rename_wait: Duration,
) -> anyhow::Result<()> {
    let mode = if log.run_mode == "independent" {
        RunMode::Independent
    } else {
        RunMode::Manual
    };
    let month_date = resolveFileMonthDate(log);
    let month_str = month_date.format("%Y-%m").to_string();
    let prefix = runFolderPrefix(&log.account_id, mode, &month_str, log.run_id);
    let jsonl_key = runJsonlKey(&prefix);
    let packing_key = runPackingJsonlKey(&prefix);

    let has_packing_file = if work_dir.isConfigured() {
        let found = work_dir.renameToPacking(&jsonl_key, &packing_key).await?;
        if found && !rename_wait.is_zero() {
            tokio::time::sleep(rename_wait).await;
        }
        found
    } else {
        false
    };

    let (turns_map, latest_run_doc) = match collectCareerSources(
        r2,
        work_dir,
        log,
        &prefix,
        &packing_key,
        has_packing_file,
    )
    .await
    {
        Ok(collected) => collected,
        Err(PackSourceError::Permanent(reason)) => {
            tracing::warn!(
                run_id = %log.run_id,
                account_id = %log.account_id,
                %reason,
                "career compaction hit permanent source failure"
            );
            recordPermanentCompactionFailure(db, log, &reason).await?;
            return Ok(());
        }
        Err(PackSourceError::Transient(err)) => return Err(err),
    };

    let sorted_turns: Vec<Value> = turns_map.into_values().map(|entry| entry.doc).collect();
    if log.run_mode == "manual" && sorted_turns.is_empty() && claimsTurnLog(log) {
        tracing::warn!(
            run_id = %log.run_id,
            account_id = %log.account_id,
            has_turn_log = log.has_turn_log,
            turn_count = log.turn_count,
            saved_turns_len = log.saved_turns.len(),
            last_turn = log.last_turn,
            "manual career claims turn log but no turns were found across all sources"
        );
        recordPermanentCompactionFailure(db, log, COMPACTION_FAILURE_MISSING_TURNS).await?;
        return Ok(());
    }

    let key = runLogZstKey(&prefix);
    let run_doc = resolveRunDoc(log, latest_run_doc, sorted_turns.len());
    let merged_doc = json!({
        "v": 3,
        "run_id": log.run_id,
        "account_id": log.account_id,
        "region": log.region,
        "scenario_id": log.scenario_id,
        "run_mode": log.run_mode,
        "turn_count": sorted_turns.len(),
        "turns": sorted_turns,
        "run": run_doc,
    });
    let packed_size = uploadAndVerifyCareerLog(r2, &key, &merged_doc).await?;
    let packed_bytes = i32::try_from(packed_size.clamp(0, i64::from(i32::MAX))).ok();

    let mut tx = db.begin().await?;
    let updated = sqlx::query(
        "UPDATE careers \
         SET file_format = 1, \
             file_month = COALESCE(file_month, $2), \
             file_bytes = COALESCE($3, file_bytes) \
         WHERE run_id = $1",
    )
    .bind(log.run_id)
    .bind(month_date)
    .bind(packed_bytes)
    .execute(&mut *tx)
    .await?
    .rows_affected();

    sqlx::query(
        "UPDATE career_checks \
         SET packing_until = NULL, \
             pack_due = CASE \
                 WHEN pack_due::timestamptz(0) IS DISTINCT FROM $2::timestamptz(0) THEN pack_due \
                 ELSE NULL \
             END \
         WHERE run_id = $1",
    )
    .bind(log.run_id)
    .bind(log.pack_due)
    .execute(&mut *tx)
    .await?;

    clearCompactionFailure(&mut tx, log.run_id).await?;
    tx.commit().await?;

    if updated == 0 {
        r2.deleteObject(r2.runsBucket(), &key).await?;
    }

    if has_packing_file {
        let _ = work_dir.deleteFile("runs", &packing_key).await;
    }

    Ok(())
}

async fn collectCareerSources(
    r2: &Arc<R2Client>,
    work_dir: &WorkDir,
    log: &ClaimedCareerLog,
    prefix: &str,
    packing_key: &str,
    has_packing_file: bool,
) -> Result<(BTreeMap<i32, TurnEntry>, Option<Value>), PackSourceError> {
    let mut turns_map: BTreeMap<i32, TurnEntry> = BTreeMap::new();
    let mut latest_run_doc: Option<Value> = None;

    let zst_key = runLogZstKey(prefix);
    let mut loaded_zst = false;
    if let Some(val) = fetchR2JsonVerified(r2, r2.runsBucket(), &zst_key).await? {
        loaded_zst = true;
        if let Some(run_obj) = val.get("run").filter(|v| v.is_object()) {
            latest_run_doc = Some(mergeRunDoc(latest_run_doc, run_obj.clone()));
        }
        collectTurnsFromValue(log, &val, 0, &mut turns_map);
    }

    if !loaded_zst && log.file_format == 0 {
        let legacy_gz_key = format!("{prefix}/log.json.gz");
        if let Some(val) = fetchR2JsonVerified(r2, r2.runsBucket(), &legacy_gz_key).await? {
            if let Some(run_obj) = val.get("run").filter(|v| v.is_object()) {
                latest_run_doc = Some(mergeRunDoc(latest_run_doc, run_obj.clone()));
            }
            collectTurnsFromValue(log, &val, 1, &mut turns_map);
        }
    }

    let meta_key = runMetaKey(prefix);
    if log.run_mode == "manual" {
        let turns_prefix = runTurnsPrefix(prefix);
        fetchTurnsUnderPrefix(r2, log, &turns_prefix, &mut turns_map).await?;

        if let Some(meta_val) = fetchR2JsonVerified(r2, r2.runsBucket(), &meta_key).await? {
            if meta_val.is_object() {
                latest_run_doc = Some(mergeRunDoc(latest_run_doc, meta_val));
            }
        }
    } else if latest_run_doc.is_none() {
        if let Some(meta_val) = fetchR2JsonVerified(r2, r2.runsBucket(), &meta_key).await? {
            if let Some(run_obj) = meta_val.get("run").filter(|v| v.is_object()) {
                latest_run_doc = Some(mergeRunDoc(latest_run_doc, run_obj.clone()));
            } else if looksLikeRunDoc(&meta_val) {
                latest_run_doc = Some(mergeRunDoc(latest_run_doc, meta_val));
            }
        }
    }

    if let Some(share_id) = log.share_id.as_deref() {
        let share_key = format!("runs/{share_id}.json.gz");
        if let Some(share_val) = fetchR2JsonVerified(r2, r2.sharesBucket(), &share_key).await? {
            if let Some(run_obj) = share_val.get("run").filter(|v| v.is_object()) {
                latest_run_doc = Some(match latest_run_doc {
                    Some(existing) => mergeRunDoc(Some(run_obj.clone()), existing),
                    None => run_obj.clone(),
                });
            }
            if let Some(turn_log) = share_val.get("turn_log") {
                collectTurnsFromValue(log, turn_log, 4, &mut turns_map);
            }
        }
    }

    if has_packing_file {
        if let Some(raw) = work_dir
            .readBytes("runs", packing_key)
            .await
            .map_err(|err| PackSourceError::Transient(err.into()))?
        {
            for line in parseJsonlBytes(&raw) {
                if let Some(td) = line.get("turn_doc") {
                    collectTurnsFromValue(log, td, 5, &mut turns_map);
                }
                if let Some(rd) = line.get("run_doc").filter(|v| v.is_object()) {
                    latest_run_doc = Some(mergeRunDoc(latest_run_doc, rd.clone()));
                }
            }
        }
    }

    Ok((turns_map, latest_run_doc))
}

fn claimsTurnLog(log: &ClaimedCareerLog) -> bool {
    log.has_turn_log
        || log.turn_count > 0
        || !log.saved_turns.is_empty()
        || log.last_turn.unwrap_or(0) > 0
}

async fn recordPermanentCompactionFailure(
    db: &PgPool,
    log: &ClaimedCareerLog,
    reason: &str,
) -> Result<(), sqlx::Error> {
    let mut tx = db.begin().await?;
    let has_failures_table: bool =
        sqlx::query_scalar("SELECT to_regclass('storage_copy_failures') IS NOT NULL")
            .fetch_one(&mut *tx)
            .await?;
    if has_failures_table {
        sqlx::query(
            "INSERT INTO storage_copy_failures (name, id, reason, tried_at) \
             VALUES ($1, $2, $3, NOW()) \
             ON CONFLICT (name, id) DO UPDATE SET \
                 reason = EXCLUDED.reason, \
                 tried_at = NOW()",
        )
        .bind(CAREER_COMPACTION_TASK_NAME)
        .bind(log.run_id)
        .bind(reason)
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query(
        "UPDATE career_checks \
         SET packing_until = NULL, \
             pack_due = CASE \
                 WHEN pack_due::timestamptz(0) IS DISTINCT FROM $2::timestamptz(0) THEN pack_due \
                 ELSE NULL \
             END \
         WHERE run_id = $1",
    )
    .bind(log.run_id)
    .bind(log.pack_due)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(())
}

async fn clearCompactionFailure(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: Uuid,
) -> Result<(), sqlx::Error> {
    let has_failures_table: bool =
        sqlx::query_scalar("SELECT to_regclass('storage_copy_failures') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await?;
    if has_failures_table {
        sqlx::query("DELETE FROM storage_copy_failures WHERE name = $1 AND id = $2")
            .bind(CAREER_COMPACTION_TASK_NAME)
            .bind(run_id)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

fn normalizeTurnsPrefix(turns_prefix: &str) -> String {
    format!("{}/", turns_prefix.trim_end_matches('/'))
}

fn isTurnObjectKey(key: &str) -> bool {
    key.ends_with(".json.gz") || key.ends_with(".json.zst")
}

fn parseTurnFromKey(key: &str) -> Option<i32> {
    let filename = key.rsplit('/').next()?;
    let stem = filename
        .strip_suffix(".json.gz")
        .or_else(|| filename.strip_suffix(".json.zst"))?;
    let turn = stem.parse::<i32>().ok()?;
    (1..=999).contains(&turn).then_some(turn)
}

fn deterministicTurnKeys(log: &ClaimedCareerLog, normalized_prefix: &str) -> Vec<String> {
    let turn_numbers: Vec<i32> = if log.saved_turns.is_empty() {
        let max_turn = i32::from(log.last_turn.unwrap_or(0)).clamp(0, 999);
        (1..=max_turn).collect()
    } else {
        log.saved_turns
            .iter()
            .map(|&t| i32::from(t))
            .filter(|&t| (1..=999).contains(&t))
            .collect()
    };
    turn_numbers
        .into_iter()
        .map(|turn| runTurnKey(normalized_prefix, turn))
        .collect()
}

async fn listTurnKeysUnderPrefix(
    r2: &R2Client,
    normalized_prefix: &str,
) -> Result<Vec<String>, PackSourceError> {
    if normalized_prefix.trim_matches('/').is_empty() {
        return Ok(Vec::new());
    }
    match r2.listObjects(r2.runsBucket(), normalized_prefix).await {
        Ok(objects) => Ok(objects
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| isTurnObjectKey(key))
            .collect()),
        Err(R2Error::Upstream {
            status: 404 | 405, ..
        }) => {
            tracing::debug!(
                prefix = normalized_prefix,
                "listObjects returned 404/405; falling back to deterministic turn keys"
            );
            Ok(Vec::new())
        }
        Err(err) => Err(PackSourceError::Transient(err.into())),
    }
}

fn joinTurnReadResult(
    res: Result<Result<Option<FetchedTurnObject>, PackSourceError>, tokio::task::JoinError>,
) -> Result<Option<FetchedTurnObject>, PackSourceError> {
    match res {
        Ok(inner) => inner,
        Err(join_err) => Err(PackSourceError::Transient(join_err.into())),
    }
}

async fn fetchTurnsUnderPrefix(
    r2: &Arc<R2Client>,
    log: &ClaimedCareerLog,
    turns_prefix: &str,
    turns_map: &mut BTreeMap<i32, TurnEntry>,
) -> Result<(), PackSourceError> {
    let normalized_prefix = normalizeTurnsPrefix(turns_prefix);
    let mut keys: BTreeSet<String> = listTurnKeysUnderPrefix(r2, &normalized_prefix)
        .await?
        .into_iter()
        .collect();
    for key in deterministicTurnKeys(log, &normalized_prefix) {
        keys.insert(key);
    }

    let mut reads = JoinSet::new();
    let mut fetched: Vec<FetchedTurnObject> = Vec::new();
    for (idx, key) in keys.into_iter().enumerate() {
        if reads.len() >= TURN_FETCHES_AT_ONCE {
            if let Some(res) = reads.join_next().await {
                if let Some(item) = joinTurnReadResult(res)? {
                    fetched.push(item);
                }
            }
        }
        let r2 = Arc::clone(r2);
        reads.spawn(async move {
            let val = fetchR2JsonVerified(&r2, r2.runsBucket(), &key).await?;
            Ok::<_, PackSourceError>(val.map(|v| (idx, key, v)))
        });
    }
    while let Some(res) = reads.join_next().await {
        if let Some(item) = joinTurnReadResult(res)? {
            fetched.push(item);
        }
    }

    fetched.sort_by_key(|(idx, _, _)| *idx);
    for (_, key, val) in fetched {
        let turn = val
            .get("turn")
            .and_then(Value::as_i64)
            .and_then(|n| i32::try_from(n).ok())
            .filter(|&n| (1..=999).contains(&n))
            .or_else(|| parseTurnFromKey(&key));
        if let Some(turn) = turn {
            insertTurnCandidate(log, turn, val, 2, turns_map);
        } else {
            collectTurnsFromValue(log, &val, 2, turns_map);
        }
    }

    Ok(())
}

async fn uploadAndVerifyCareerLog(
    r2: &R2Client,
    key: &str,
    merged_doc: &Value,
) -> anyhow::Result<i64> {
    let raw_json = serde_json::to_vec(merged_doc)?;
    let compressed = zstdBytes(&raw_json, ARCHIVE_ZSTD_LEVEL)?;
    let size = compressed.len() as i64;

    r2.putObject(r2.runsBucket(), key, compressed, ZSTD_CONTENT_TYPE, None)
        .await?;

    let read_back = fetchR2Json(r2, r2.runsBucket(), key)
        .await?
        .context("read-back of uploaded log.json.zst returned NotFound")?;
    if &read_back != merged_doc {
        bail!("read-back comparison failed for {key}");
    }
    Ok(size)
}

fn parseCapturedAt(val: &Value) -> Option<DateTime<Utc>> {
    val.get("captured_at")
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn insertTurnCandidate(
    log: &ClaimedCareerLog,
    turn: i32,
    val: Value,
    source_rank: usize,
    turns_map: &mut BTreeMap<i32, TurnEntry>,
) {
    if !(1..=999).contains(&turn) {
        return;
    }
    let captured_at = parseCapturedAt(&val);
    let doc = normalizeTurnDoc(log, turn, val);
    let replace = match turns_map.get(&turn) {
        None => true,
        Some(existing) => {
            (captured_at, source_rank) >= (existing.captured_at, existing.source_rank)
        }
    };
    if replace {
        turns_map.insert(
            turn,
            TurnEntry {
                captured_at,
                source_rank,
                doc,
            },
        );
    }
}

fn normalizeTurnDoc(log: &ClaimedCareerLog, turn: i32, val: Value) -> Value {
    if val.is_object() && val.get("payload").is_some() && val.get("turn").is_some() {
        return val;
    }
    json!({
        "v": 2,
        "run_id": log.run_id,
        "account_id": log.account_id,
        "region": log.region,
        "scenario_id": log.scenario_id,
        "card_id": log.card_id,
        "turn": turn,
        "capture_id": val.get("capture_id").cloned().unwrap_or(Value::Null),
        "captured_at": val.get("captured_at").cloned().unwrap_or(Value::Null),
        "payload": val,
    })
}

fn collectTurnsFromValue(
    log: &ClaimedCareerLog,
    val: &Value,
    source_rank: usize,
    turns_map: &mut BTreeMap<i32, TurnEntry>,
) {
    if let Some(arr) = val
        .as_array()
        .or_else(|| val.get("turns").and_then(Value::as_array))
        .or_else(|| {
            val.get("turn_log").and_then(|tl| {
                tl.as_array()
                    .or_else(|| tl.get("turns").and_then(Value::as_array))
            })
        })
    {
        for (idx, item) in arr.iter().enumerate() {
            let turn = item
                .get("turn")
                .and_then(Value::as_i64)
                .and_then(|n| i32::try_from(n).ok())
                .filter(|&n| (1..=999).contains(&n))
                .unwrap_or_else(|| (idx + 1).min(999) as i32);
            insertTurnCandidate(log, turn, item.clone(), source_rank, turns_map);
        }
        return;
    }

    if let Some(turn) = val
        .get("turn")
        .and_then(Value::as_i64)
        .and_then(|n| i32::try_from(n).ok())
        .filter(|&n| (1..=999).contains(&n))
    {
        insertTurnCandidate(log, turn, val.clone(), source_rank, turns_map);
    }
}

fn looksLikeRunDoc(val: &Value) -> bool {
    let Some(obj) = val.as_object() else {
        return false;
    };
    obj.contains_key("status")
        || obj.contains_key("parents")
        || obj.contains_key("summary_metrics")
        || obj.contains_key("final_stats")
}

fn resolveRunDoc(
    log: &ClaimedCareerLog,
    latest_run_doc: Option<Value>,
    resolved_turn_count: usize,
) -> Value {
    let turn_count = resolved_turn_count
        .max(usize::try_from(log.turn_count).unwrap_or(0))
        .max(log.saved_turns.len());
    let final_stats = rebuildFinalStats(
        log.speed,
        log.stamina,
        log.power,
        log.guts,
        log.wit,
        log.extra.as_ref(),
    );
    let deck = rebuildDeck(&log.deck_card_ids, log.extra.as_ref());
    let sparks = rebuildSparks(
        &NormalizedCareerSparks {
            blue_type: log.blue_type.clone(),
            blue_stars: log.blue_stars,
            pink_type: log.pink_type.clone(),
            pink_stars: log.pink_stars,
            green_stars: log.green_stars,
            white_count: log.white_count,
            sparks_3star: log.sparks_3star,
            factor_ids: log.factor_ids.clone(),
            factor_levels: log.factor_levels.clone(),
        },
        log.extra.as_ref(),
    );
    let summary_metrics = rebuildSummaryMetrics(
        log.fans,
        log.races_run,
        log.unspent_sp,
        log.talent_level,
        &log.deck_card_ids,
        log.deck_limit_breaks.as_deref(),
    );

    let fallback = json!({
        "v": 2,
        "run_id": log.run_id,
        "account_id": log.account_id,
        "region": log.region,
        "scenario_id": log.scenario_id,
        "card_id": log.card_id,
        "trained_chara_id": log.trained_chara_id,
        "run_mode": log.run_mode,
        "status": log.status,
        "turn_count": turn_count,
        "last_turn": log.last_turn,
        "rank_score": log.rank_score,
        "luck_score": log.luck_score,
        "final_stats": final_stats,
        "deck": deck,
        "parents": [],
        "sparks": sparks,
        "summary_metrics": summary_metrics,
        "started_at": log.started_at,
        "completed_at": log.completed_at,
    });

    let Some(doc) = latest_run_doc else {
        return fallback;
    };
    let Some(mut resolved) = doc.as_object().cloned() else {
        return fallback;
    };
    let Some(fallback_obj) = fallback.as_object() else {
        return Value::Object(resolved);
    };

    let db_completed = log.status == "completed";

    for key in [
        "v",
        "run_id",
        "account_id",
        "region",
        "scenario_id",
        "run_mode",
    ] {
        if resolved.get(key).is_none_or(Value::is_null) {
            if let Some(val) = fallback_obj.get(key) {
                resolved.insert(key.into(), val.clone());
            }
        }
    }

    let doc_status = resolved.get("status").and_then(Value::as_str);
    if db_completed
        || doc_status.is_none()
        || (log.status == "abandoned" && doc_status == Some("in_progress"))
    {
        resolved.insert("status".into(), Value::from(log.status.as_str()));
    }

    let existing_turn_count = resolved
        .get("turn_count")
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    if resolved.get("turn_count").is_none_or(Value::is_null) || turn_count > existing_turn_count {
        resolved.insert("turn_count".into(), Value::from(turn_count));
    }

    for key in [
        "card_id",
        "trained_chara_id",
        "last_turn",
        "rank_score",
        "luck_score",
        "started_at",
        "completed_at",
    ] {
        if let Some(db_val) = fallback_obj.get(key).filter(|v| !v.is_null()) {
            let doc_missing = resolved.get(key).is_none_or(Value::is_null);
            if doc_missing || (db_completed && key != "started_at") {
                resolved.insert(key.into(), db_val.clone());
            }
        }
    }

    let has_non_empty_value = |v: &Value| match v {
        Value::Null => false,
        Value::Array(arr) => !arr.is_empty(),
        Value::Object(map) => !map.is_empty(),
        _ => true,
    };

    for key in ["final_stats", "deck", "sparks"] {
        if let Some(db_val) = fallback_obj.get(key).filter(|v| has_non_empty_value(v)) {
            let doc_empty = resolved.get(key).is_none_or(|v| !has_non_empty_value(v));
            if doc_empty || db_completed {
                resolved.insert(key.into(), db_val.clone());
            }
        } else if !resolved.contains_key(key) {
            if let Some(db_val) = fallback_obj.get(key) {
                resolved.insert(key.into(), db_val.clone());
            }
        }
    }

    if resolved.get("parents").is_none_or(Value::is_null) {
        resolved.insert("parents".into(), Value::Array(Vec::new()));
    }

    let db_metrics = fallback_obj
        .get("summary_metrics")
        .and_then(Value::as_object);
    match (
        resolved
            .get("summary_metrics")
            .and_then(Value::as_object)
            .cloned(),
        db_metrics,
    ) {
        (Some(mut doc_metrics), Some(db_map)) => {
            for (k, v) in db_map {
                let doc_missing = doc_metrics.get(k).is_none_or(Value::is_null);
                if doc_missing || db_completed {
                    doc_metrics.insert(k.clone(), v.clone());
                }
            }
            resolved.insert("summary_metrics".into(), Value::Object(doc_metrics));
        }
        (None, Some(db_map)) => {
            resolved.insert("summary_metrics".into(), Value::Object(db_map.clone()));
        }
        _ => {}
    }

    Value::Object(resolved)
}

pub fn resolveFileMonthDate(log: &ClaimedCareerLog) -> NaiveDate {
    log.file_month.unwrap_or_else(|| {
        firstOfMonthUtc(
            log.started_at
                .or(log.completed_at)
                .unwrap_or(log.created_at),
        )
    })
}

pub fn resolveFileMonth(log: &ClaimedCareerLog) -> String {
    resolveFileMonthDate(log).format("%Y-%m").to_string()
}

pub fn resolveLogZstKey(log: &ClaimedCareerLog) -> String {
    let month = resolveFileMonth(log);
    format!(
        "u/{}/runs/{}/{}/{}/log.json.zst",
        log.account_id, log.run_mode, month, log.run_id
    )
}

fn formatFailureReason(kind: &str, key: &str, detail: &str) -> String {
    let full = format!("{kind}: {key}: {detail}");
    if full.chars().count() <= COMPACTION_FAILURE_REASON_MAX_CHARS {
        return full;
    }
    full.chars()
        .take(COMPACTION_FAILURE_REASON_MAX_CHARS)
        .collect()
}

async fn fetchR2Decoded<T, F>(
    r2: &R2Client,
    bucket: &str,
    key: &str,
    decode: F,
) -> Result<Option<T>, PackSourceError>
where
    F: Fn(&[u8]) -> Result<T, (&'static str, String)>,
{
    let Some(first_bytes) = r2
        .getObject(bucket, key)
        .await
        .map_err(|err| PackSourceError::Transient(err.into()))?
    else {
        return Ok(None);
    };
    if let Ok(decoded) = decode(&first_bytes) {
        return Ok(Some(decoded));
    }

    let Some(verify_bytes) = r2
        .getObject(bucket, key)
        .await
        .map_err(|err| PackSourceError::Transient(err.into()))?
    else {
        return Ok(None);
    };
    match decode(&verify_bytes) {
        Ok(decoded) => Ok(Some(decoded)),
        Err((kind, detail)) => Err(PackSourceError::Permanent(formatFailureReason(
            kind, key, &detail,
        ))),
    }
}

async fn fetchR2JsonVerified(
    r2: &R2Client,
    bucket: &str,
    key: &str,
) -> Result<Option<Value>, PackSourceError> {
    fetchR2Decoded(r2, bucket, key, |packed| {
        let raw = decompressBytes(packed).map_err(|err| ("corrupt_r2_object", err.to_string()))?;
        serde_json::from_slice(&raw).map_err(|err| ("invalid_r2_json", err.to_string()))
    })
    .await
}

async fn fetchR2Decompressed(
    r2: &R2Client,
    bucket: &str,
    key: &str,
) -> anyhow::Result<Option<Vec<u8>>> {
    let Some(packed) = r2.getObject(bucket, key).await? else {
        return Ok(None);
    };
    Ok(Some(decompressBytes(&packed)?))
}

async fn fetchR2Json(r2: &R2Client, bucket: &str, key: &str) -> anyhow::Result<Option<Value>> {
    let Some(raw) = fetchR2Decompressed(r2, bucket, key).await? else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_slice(&raw)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::r2::gzipBytes;
    use crate::types::r2::R2Config;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{Method, StatusCode, Uri};
    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;

    fn sampleLog() -> ClaimedCareerLog {
        ClaimedCareerLog {
            run_id: Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap(),
            account_id: "123456789".into(),
            region: "global".into(),
            scenario_id: 5,
            run_mode: "manual".into(),
            status: "completed".into(),
            card_id: Some(100101),
            trained_chara_id: Some(42),
            has_turn_log: true,
            turn_count: 2,
            last_turn: Some(2),
            rank_score: Some(21000),
            luck_score: Some(1.5),
            speed: Some(1400),
            stamina: None,
            power: None,
            guts: None,
            wit: None,
            deck_card_ids: vec![30028],
            deck_limit_breaks: None,
            talent_level: None,
            fans: Some(100000),
            races_run: None,
            unspent_sp: None,
            blue_type: None,
            blue_stars: Some(3),
            pink_type: None,
            pink_stars: None,
            green_stars: None,
            white_count: None,
            sparks_3star: None,
            factor_ids: None,
            factor_levels: None,
            extra: None,
            saved_turns: vec![1, 2],
            file_format: 0,
            file_month: NaiveDate::from_ymd_opt(2026, 11, 1),
            share_id: None,
            started_at: None,
            completed_at: None,
            created_at: DateTime::parse_from_rfc3339("2026-12-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            pack_due: Utc::now(),
        }
    }

    #[derive(Default)]
    struct MockR2State {
        objects: BTreeMap<String, Vec<u8>>,
        scripted_gets: HashMap<String, VecDeque<(StatusCode, Vec<u8>)>>,
        get_counts: HashMap<String, usize>,
        list_status: Option<StatusCode>,
        list_page_size: Option<usize>,
    }

    fn decodePercent(input: &str) -> String {
        let bytes = input.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                    if let Ok(val) = u8::from_str_radix(hex_str, 16) {
                        out.push(val);
                        i += 3;
                        continue;
                    }
                }
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    fn parseQueryPairs(query: &str) -> HashMap<String, String> {
        query
            .split('&')
            .filter(|part| !part.is_empty())
            .filter_map(|part| part.split_once('='))
            .map(|(k, v)| (decodePercent(k), decodePercent(v)))
            .collect()
    }

    fn escapeXml(input: &str) -> String {
        input
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    }

    async fn spawnMockR2(state: Arc<Mutex<MockR2State>>) -> Arc<R2Client> {
        let state_clone = Arc::clone(&state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = listener.local_addr().unwrap().to_string();
        let app = axum::Router::new()
            .fallback(
                move |State(state): State<Arc<Mutex<MockR2State>>>,
                      method: Method,
                      uri: Uri,
                      body: Bytes| async move {
                    let path = decodePercent(uri.path().trim_start_matches('/'));
                    let query = uri.query().map(parseQueryPairs).unwrap_or_default();
                    let mut guard = state.lock().unwrap();

                    if method == Method::GET && query.get("list-type").map(String::as_str) == Some("2")
                    {
                        if let Some(status) = guard.list_status {
                            return (status, Vec::new());
                        }
                        let bucket_prefix = format!("{path}/");
                        let key_prefix = query.get("prefix").cloned().unwrap_or_default();
                        let full_prefix = format!("{bucket_prefix}{key_prefix}");
                        let mut matching: Vec<String> = guard
                            .objects
                            .keys()
                            .filter(|k| k.starts_with(&full_prefix))
                            .filter_map(|k| k.strip_prefix(&bucket_prefix).map(str::to_string))
                            .collect();
                        matching.sort();

                        let start_idx: usize = query
                            .get("continuation-token")
                            .and_then(|t| t.parse().ok())
                            .unwrap_or(0);
                        let page_size = guard.list_page_size.unwrap_or(1000).max(1);
                        let end_idx = (start_idx + page_size).min(matching.len());
                        let is_truncated = end_idx < matching.len();

                        let mut xml = String::from("<ListBucketResult>");
                        for key in &matching[start_idx..end_idx] {
                            xml.push_str("<Contents><Key>");
                            xml.push_str(&escapeXml(key));
                            xml.push_str("</Key><LastModified>2026-12-01T00:00:00Z</LastModified></Contents>");
                        }
                        xml.push_str(&format!(
                            "<IsTruncated>{}</IsTruncated>",
                            if is_truncated { "true" } else { "false" }
                        ));
                        if is_truncated {
                            xml.push_str(&format!(
                                "<NextContinuationToken>{end_idx}</NextContinuationToken>"
                            ));
                        }
                        xml.push_str("</ListBucketResult>");
                        return (StatusCode::OK, xml.into_bytes());
                    }

                    match method {
                        Method::PUT => {
                            guard.objects.insert(path, body.to_vec());
                            (StatusCode::OK, Vec::new())
                        }
                        Method::DELETE => {
                            guard.objects.remove(&path);
                            (StatusCode::OK, Vec::new())
                        }
                        Method::GET => {
                            *guard.get_counts.entry(path.clone()).or_insert(0) += 1;
                            if let Some(queue) = guard.scripted_gets.get_mut(&path) {
                                if let Some(resp) = queue.pop_front() {
                                    return resp;
                                }
                            }
                            match guard.objects.get(&path).cloned() {
                                Some(bytes) => (StatusCode::OK, bytes),
                                None => (StatusCode::NOT_FOUND, Vec::new()),
                            }
                        }
                        _ => (StatusCode::METHOD_NOT_ALLOWED, Vec::new()),
                    }
                },
            )
            .with_state(state_clone);
        tokio::spawn(async move { axum::serve(listener, app).await });
        Arc::new(R2Client::forTests(R2Config {
            endpoint: format!("http://{host}"),
            host,
            access_key_id: "key".into(),
            secret_access_key: "secret".into(),
            runs_bucket: "runs".into(),
            replays_bucket: "replays".into(),
            shares_bucket: "shares".into(),
            crashes_bucket: "crashes".into(),
        }))
    }

    #[test]
    fn resolvesFileMonthFromFileMonthColumnOrTimestamps() {
        let mut log = sampleLog();
        assert_eq!(
            resolveLogZstKey(&log),
            "u/123456789/runs/manual/2026-11/11111111-1111-1111-1111-111111111111/log.json.zst"
        );

        log.file_month = NaiveDate::from_ymd_opt(2026, 9, 1);
        log.run_mode = "independent".into();
        assert_eq!(
            resolveLogZstKey(&log),
            "u/123456789/runs/independent/2026-09/11111111-1111-1111-1111-111111111111/log.json.zst"
        );

        log.file_month = None;
        log.completed_at = Some(
            DateTime::parse_from_rfc3339("2026-08-20T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        );
        assert_eq!(resolveFileMonth(&log), "2026-08");

        log.completed_at = None;
        assert_eq!(resolveFileMonth(&log), "2026-12");
    }

    #[test]
    fn claimsTurnLogDistinguishesZeroTurnFromTurnClaimingManualCareers() {
        let mut log = sampleLog();
        log.has_turn_log = false;
        log.turn_count = 0;
        log.saved_turns.clear();
        log.last_turn = None;
        assert!(!claimsTurnLog(&log));

        log.has_turn_log = true;
        assert!(claimsTurnLog(&log));

        log.has_turn_log = false;
        log.turn_count = 1;
        assert!(claimsTurnLog(&log));

        log.turn_count = 0;
        log.saved_turns = vec![3];
        assert!(claimsTurnLog(&log));

        log.saved_turns.clear();
        log.last_turn = Some(1);
        assert!(claimsTurnLog(&log));
    }

    #[test]
    fn mergesTurnsKeepingNewestCapturedAtAndLaterSourceOnTie() {
        let log = sampleLog();
        let mut map = BTreeMap::new();

        collectTurnsFromValue(
            &log,
            &json!({
                "turns": [
                    { "turn": 1, "captured_at": "2026-12-01T00:01:00Z", "payload": { "v": "r2_older" } },
                    { "turn": 2, "captured_at": "2026-12-01T00:02:00Z", "payload": { "v": "r2_tie" } }
                ]
            }),
            2,
            &mut map,
        );
        collectTurnsFromValue(
            &log,
            &json!({
                "turn": 1,
                "captured_at": "2026-12-01T00:00:30Z",
                "payload": { "v": "stale_from_later_source" }
            }),
            5,
            &mut map,
        );
        collectTurnsFromValue(
            &log,
            &json!({
                "turn": 2,
                "captured_at": "2026-12-01T00:02:00Z",
                "payload": { "v": "packing_wins_tie" }
            }),
            5,
            &mut map,
        );

        assert_eq!(map[&1].doc["payload"]["v"], "r2_older");
        assert_eq!(map[&2].doc["payload"]["v"], "packing_wins_tie");
    }

    #[test]
    fn fillsMissingSummaryMetricsFromCareersRowWhilePreservingRunDocParents() {
        let log = sampleLog();
        let resolved = resolveRunDoc(
            &log,
            Some(json!({
                "v": 2,
                "status": "completed",
                "parents": [{"card_id": 100201}],
                "summary_metrics": {}
            })),
            2,
        );
        assert_eq!(resolved["parents"], json!([{"card_id": 100201}]));
        assert_eq!(resolved["summary_metrics"]["fans"], 100000);
        assert_eq!(resolved["final_stats"], json!({"speed": 1400}));
        assert_eq!(resolved["deck"], json!([30028]));
    }

    #[test]
    fn completedResolveRunDocPreservesParentsAndMetricsFromInProgressAndStatuslessDocs() {
        let log = sampleLog();

        let from_in_progress = resolveRunDoc(
            &log,
            Some(json!({
                "v": 2,
                "status": "in_progress",
                "parents": [{"card_id": 100201, "blue_stars": 3}],
                "final_stats": {"speed": 200},
                "summary_metrics": {
                    "career_static": {"origin": "turn1"},
                    "fans": 500
                },
                "custom_note": "keep_me"
            })),
            2,
        );
        assert_eq!(from_in_progress["status"], "completed");
        assert_eq!(from_in_progress["final_stats"], json!({"speed": 1400}));
        assert_eq!(from_in_progress["deck"], json!([30028]));
        assert_eq!(
            from_in_progress["parents"],
            json!([{"card_id": 100201, "blue_stars": 3}])
        );
        assert_eq!(
            from_in_progress["summary_metrics"]["career_static"]["origin"],
            "turn1"
        );
        assert_eq!(from_in_progress["summary_metrics"]["fans"], 100000);
        assert_eq!(from_in_progress["custom_note"], "keep_me");

        let from_statusless = resolveRunDoc(
            &log,
            Some(json!({
                "share_note": "from_share",
                "parents": [{"card_id": 100301}],
                "summary_metrics": {"career_static": {"from": "share"}}
            })),
            2,
        );
        assert_eq!(from_statusless["status"], "completed");
        assert_eq!(from_statusless["share_note"], "from_share");
        assert_eq!(from_statusless["parents"], json!([{"card_id": 100301}]));
        assert_eq!(
            from_statusless["summary_metrics"]["career_static"]["from"],
            "share"
        );
        assert_eq!(from_statusless["summary_metrics"]["fans"], 100000);
    }

    #[test]
    fn zstdLogDocumentRoundTripsCleanly() {
        let log = sampleLog();
        let doc = json!({
            "v": 3,
            "run_id": log.run_id,
            "account_id": log.account_id,
            "region": log.region,
            "scenario_id": log.scenario_id,
            "run_mode": log.run_mode,
            "turn_count": 1,
            "turns": [{ "v": 2, "turn": 1, "payload": { "speed": 100 } }],
            "run": resolveRunDoc(&log, None, 1),
        });
        let raw = serde_json::to_vec(&doc).unwrap();
        let compressed = zstdBytes(&raw, ARCHIVE_ZSTD_LEVEL).unwrap();
        assert!(compressed.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]));
        let unpacked = decompressBytes(&compressed).unwrap();
        let parsed: Value = serde_json::from_slice(&unpacked).unwrap();
        assert_eq!(parsed, doc);
    }

    #[tokio::test]
    async fn readBackComparisonAcceptsExactMatchAndRejectsMismatch() {
        let log = sampleLog();
        let key = resolveLogZstKey(&log);
        let doc = json!({
            "v": 3,
            "run_id": log.run_id,
            "account_id": log.account_id,
            "region": log.region,
            "scenario_id": log.scenario_id,
            "run_mode": log.run_mode,
            "turn_count": 1,
            "turns": [{ "v": 2, "turn": 1, "payload": { "speed": 100 } }],
            "run": resolveRunDoc(&log, None, 1),
        });

        let ok_state = Arc::new(Mutex::new(MockR2State::default()));
        let ok_r2 = spawnMockR2(Arc::clone(&ok_state)).await;
        let size = uploadAndVerifyCareerLog(&ok_r2, &key, &doc).await.unwrap();
        assert!(size > 0);
        assert!(ok_state
            .lock()
            .unwrap()
            .objects
            .contains_key(&format!("runs/{key}")));

        let bad_state = Arc::new(Mutex::new(MockR2State::default()));
        bad_state
            .lock()
            .unwrap()
            .scripted_gets
            .entry(format!("runs/{key}"))
            .or_default()
            .push_back((
                StatusCode::OK,
                zstdBytes(br#"{"v":3,"turns":[]}"#, 3).unwrap(),
            ));
        let bad_r2 = spawnMockR2(bad_state).await;
        let err = uploadAndVerifyCareerLog(&bad_r2, &key, &doc)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("read-back comparison failed"));
    }

    #[tokio::test]
    async fn listObjectsDiscoversZstAndUnlistedTurnsAndExtractsShareRunDoc() {
        let mut log = sampleLog();
        log.saved_turns = vec![1];
        log.last_turn = None;
        log.share_id = Some("legacyshare1".into());
        let prefix = format!("u/{}/runs/manual/2026-11/{}", log.account_id, log.run_id);
        let turns_prefix = format!("{prefix}/turns");

        let state = Arc::new(Mutex::new(MockR2State {
            list_page_size: Some(4),
            ..Default::default()
        }));
        {
            let mut guard = state.lock().unwrap();
            for turn in 1..=20 {
                let payload = json!({
                    "v": 2,
                    "turn": turn,
                    "captured_at": format!("2026-12-01T00:{turn:02}:00Z"),
                    "payload": { "turn_marker": turn }
                });
                let raw = serde_json::to_vec(&payload).unwrap();
                let (ext, bytes) = if turn % 2 == 0 {
                    ("json.zst", zstdBytes(&raw, 3).unwrap())
                } else {
                    ("json.gz", gzipBytes(&raw).unwrap())
                };
                guard
                    .objects
                    .insert(format!("runs/{turns_prefix}/{turn:03}.{ext}"), bytes);
            }
            let extra_zst = serde_json::to_vec(&json!({ "events": ["raw_turn_75"] })).unwrap();
            guard.objects.insert(
                format!("runs/{turns_prefix}/075.json.zst"),
                zstdBytes(&extra_zst, 3).unwrap(),
            );
            guard.objects.insert(
                format!("runs/{turns_prefix}/ignored.txt"),
                b"not a turn".to_vec(),
            );
            let share_bytes = gzipBytes(
                &serde_json::to_vec(&json!({
                    "run": {
                        "v": 2,
                        "status": "completed",
                        "share_note": "preserved_from_share",
                        "parents": [{"card_id": 100201}],
                        "summary_metrics": {}
                    },
                    "turn_log": {
                        "turns": [
                            { "turn": 76, "payload": { "source": "share_snapshot" } }
                        ]
                    }
                }))
                .unwrap(),
            )
            .unwrap();
            guard
                .objects
                .insert("shares/runs/legacyshare1.json.gz".into(), share_bytes);
        }

        let r2 = spawnMockR2(Arc::clone(&state)).await;
        let work_dir = WorkDir::disabled();
        let (turns_map, latest_run_doc) = collectCareerSources(
            &r2,
            &work_dir,
            &log,
            &prefix,
            &runPackingJsonlKey(&prefix),
            false,
        )
        .await
        .unwrap();

        let mut expected_turns: Vec<i32> = (1..=20).collect();
        expected_turns.push(75);
        expected_turns.push(76);
        let actual_turns: Vec<i32> = turns_map.keys().copied().collect();
        assert_eq!(actual_turns, expected_turns);
        assert_eq!(turns_map[&75].doc["payload"]["events"][0], "raw_turn_75");
        assert_eq!(turns_map[&76].doc["payload"]["source"], "share_snapshot");

        let resolved_run = resolveRunDoc(&log, latest_run_doc, turns_map.len());
        assert_eq!(resolved_run["share_note"], "preserved_from_share");
        assert_eq!(resolved_run["parents"], json!([{"card_id": 100201}]));
        assert_eq!(resolved_run["summary_metrics"]["fans"], 100000);
    }

    #[tokio::test]
    async fn listObjects404FallsBackToDeterministicKeysWhile500RemainsTransient() {
        let log = sampleLog();
        let prefix = format!("u/{}/runs/manual/2026-11/{}", log.account_id, log.run_id);
        let turns_prefix = format!("{prefix}/turns/");

        let state = Arc::new(Mutex::new(MockR2State {
            list_status: Some(StatusCode::NOT_FOUND),
            ..Default::default()
        }));
        {
            let mut guard = state.lock().unwrap();
            for turn in [1, 2] {
                let bytes = gzipBytes(
                    &serde_json::to_vec(&json!({
                        "v": 2,
                        "turn": turn,
                        "payload": { "ok": turn }
                    }))
                    .unwrap(),
                )
                .unwrap();
                guard
                    .objects
                    .insert(format!("runs/{turns_prefix}{turn:03}.json.gz"), bytes);
            }
        }
        let r2 = spawnMockR2(Arc::clone(&state)).await;
        let work_dir = WorkDir::disabled();

        let (turns_map, _) = collectCareerSources(
            &r2,
            &work_dir,
            &log,
            &prefix,
            &runPackingJsonlKey(&prefix),
            false,
        )
        .await
        .unwrap();
        assert_eq!(turns_map.keys().copied().collect::<Vec<_>>(), vec![1, 2]);

        state.lock().unwrap().list_status = Some(StatusCode::INTERNAL_SERVER_ERROR);
        let err = collectCareerSources(
            &r2,
            &work_dir,
            &log,
            &prefix,
            &runPackingJsonlKey(&prefix),
            false,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, PackSourceError::Transient(_)));
    }

    #[tokio::test]
    async fn corruptR2ObjectVerifiesOnRefetchWhileFlakyObjectRecoversAnd500Retries() {
        let mut log = sampleLog();
        log.saved_turns = vec![1];
        log.last_turn = Some(1);
        let prefix = format!("u/{}/runs/manual/2026-11/{}", log.account_id, log.run_id);
        let turns_prefix = format!("{prefix}/turns/");
        let turn_key = format!("runs/{turns_prefix}001.json.gz");

        let state = Arc::new(Mutex::new(MockR2State::default()));
        {
            let mut guard = state.lock().unwrap();
            guard
                .objects
                .insert(turn_key.clone(), vec![0x1f, 0x8b, 0xff, 0x00, 0xde, 0xad]);
        }
        let r2 = spawnMockR2(Arc::clone(&state)).await;
        let work_dir = WorkDir::disabled();

        let err = collectCareerSources(
            &r2,
            &work_dir,
            &log,
            &prefix,
            &runPackingJsonlKey(&prefix),
            false,
        )
        .await
        .unwrap_err();
        match err {
            PackSourceError::Permanent(reason) => {
                assert!(reason.starts_with("corrupt_r2_object:"));
                assert!(reason.contains("001.json.gz"));
            }
            other => panic!("expected permanent failure, got {other:?}"),
        }
        assert_eq!(state.lock().unwrap().get_counts.get(&turn_key), Some(&2));

        let valid_bytes = gzipBytes(
            &serde_json::to_vec(&json!({ "v": 2, "turn": 1, "payload": { "recovered": true } }))
                .unwrap(),
        )
        .unwrap();
        {
            let mut guard = state.lock().unwrap();
            guard.objects.insert(turn_key.clone(), valid_bytes.clone());
            guard.get_counts.clear();
            let q = guard.scripted_gets.entry(turn_key.clone()).or_default();
            q.push_back((StatusCode::OK, b"{not valid json".to_vec()));
            q.push_back((StatusCode::OK, valid_bytes));
        }
        let (turns_map, _) = collectCareerSources(
            &r2,
            &work_dir,
            &log,
            &prefix,
            &runPackingJsonlKey(&prefix),
            false,
        )
        .await
        .unwrap();
        assert_eq!(turns_map[&1].doc["payload"]["recovered"], true);
        assert_eq!(state.lock().unwrap().get_counts.get(&turn_key), Some(&2));

        {
            let mut guard = state.lock().unwrap();
            let q = guard.scripted_gets.entry(turn_key.clone()).or_default();
            q.push_back((StatusCode::SERVICE_UNAVAILABLE, b"upstream down".to_vec()));
        }
        let transient_err = collectCareerSources(
            &r2,
            &work_dir,
            &log,
            &prefix,
            &runPackingJsonlKey(&prefix),
            false,
        )
        .await
        .unwrap_err();
        assert!(matches!(transient_err, PackSourceError::Transient(_)));
    }

    async fn openRunLogTestDb() -> anyhow::Result<PgPool> {
        use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

        let connection: PgConnectOptions = std::env::var("ACCOUNT_TEST_DATABASE_URL")?.parse()?;
        anyhow::ensure!(matches!(
            connection.get_host(),
            "localhost" | "127.0.0.1" | "::1"
        ));

        let db = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(connection)
            .await?;
        sqlx::raw_sql(
            "CREATE TEMP TABLE careers (
                 run_id uuid PRIMARY KEY,
                 account_id varchar NOT NULL,
                 region varchar NOT NULL DEFAULT 'global',
                 run_mode varchar NOT NULL,
                 status varchar NOT NULL DEFAULT 'completed',
                 scenario_id int NOT NULL,
                 card_id int,
                 trained_chara_id bigint,
                 started_at timestamptz(0),
                 completed_at timestamptz(0),
                 created_at timestamptz(0) NOT NULL DEFAULT NOW(),
                 updated_at timestamptz(0) NOT NULL DEFAULT NOW(),
                 has_turn_log boolean NOT NULL DEFAULT FALSE,
                 turn_count smallint NOT NULL DEFAULT 0,
                 last_turn smallint,
                 rank_score int,
                 luck_score double precision,
                 speed smallint,
                 stamina smallint,
                 power smallint,
                 guts smallint,
                 wit smallint,
                 deck_card_ids int[] NOT NULL DEFAULT '{}',
                 deck_limit_breaks smallint[],
                 talent_level smallint,
                 final_skill_ids int[],
                 fans bigint,
                 races_run smallint,
                 unspent_sp int,
                 blue_type varchar(16),
                 blue_stars smallint,
                 pink_type varchar(16),
                 pink_stars smallint,
                 green_stars smallint,
                 white_count smallint,
                 sparks_3star smallint,
                 factor_ids int[],
                 factor_levels smallint[],
                 extra jsonb,
                 signed boolean NOT NULL DEFAULT FALSE,
                 bot_verification varchar(16) NOT NULL DEFAULT 'unseen',
                 file_format smallint NOT NULL DEFAULT 0,
                 file_month date,
                 file_bytes int,
                 share_id varchar,
                 visibility varchar NOT NULL DEFAULT 'private',
                 share_scope varchar NOT NULL DEFAULT 'summary_only',
                 redact_trainer boolean NOT NULL DEFAULT FALSE,
                 auto_shared boolean NOT NULL DEFAULT FALSE,
                 sharing_decided boolean NOT NULL DEFAULT FALSE
             );
             CREATE TEMP TABLE career_checks (
                 run_id uuid PRIMARY KEY,
                 saved_turns smallint[] NOT NULL DEFAULT '{}',
                 pack_due timestamptz(0),
                 packing_until timestamptz(0),
                 rollup_counted boolean NOT NULL DEFAULT FALSE,
                 log_check jsonb,
                 log_prints int[]
             );
             CREATE TEMP TABLE storage_copy_failures (
                 name text NOT NULL,
                 id uuid NOT NULL,
                 reason text NOT NULL,
                 tried_at timestamptz(0) NOT NULL DEFAULT NOW(),
                 PRIMARY KEY (name, id)
             );",
        )
        .execute(&db)
        .await?;
        Ok(db)
    }

    #[tokio::test]
    #[ignore = "uses temporary tables in a local PostgreSQL database"]
    async fn packOneDiscoversLegacyAndZstTurnsViaListObjectsAndShareRunDoc() -> anyhow::Result<()> {
        let db = openRunLogTestDb().await?;
        let state = Arc::new(Mutex::new(MockR2State::default()));
        let run_id = Uuid::new_v4();
        let prefix = format!("u/123456789/runs/manual/2026-10/{run_id}");
        let turns_prefix = format!("{prefix}/turns/");

        {
            let mut guard = state.lock().unwrap();
            let t1 = gzipBytes(&serde_json::to_vec(
                &json!({ "v": 2, "turn": 1, "payload": { "s": 100 } }),
            )?)?;
            let t5 = zstdBytes(
                &serde_json::to_vec(&json!({ "v": 2, "turn": 5, "payload": { "s": 500 } }))?,
                3,
            )?;
            let t72 = gzipBytes(&serde_json::to_vec(
                &json!({ "v": 2, "turn": 72, "payload": { "s": 1200 } }),
            )?)?;
            let share = gzipBytes(&serde_json::to_vec(&json!({
                "run": {
                    "v": 2,
                    "status": "completed",
                    "origin": "legacy_share",
                    "parents": [{"card_id": 100201}],
                    "summary_metrics": {}
                },
                "turn_log": { "turns": [{ "turn": 73, "payload": { "s": 1300 } }] }
            }))?)?;
            guard
                .objects
                .insert(format!("runs/{turns_prefix}001.json.gz"), t1);
            guard
                .objects
                .insert(format!("runs/{turns_prefix}005.json.zst"), t5);
            guard
                .objects
                .insert(format!("runs/{turns_prefix}072.json.gz"), t72);
            guard
                .objects
                .insert("shares/runs/sh_legacy.json.gz".into(), share);
        }

        let r2 = spawnMockR2(Arc::clone(&state)).await;
        let work_dir = WorkDir::disabled();
        let due = Utc::now() - chrono::Duration::minutes(1);

        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, scenario_id, region, run_mode, status,
                 has_turn_log, turn_count, last_turn, fans,
                 file_format, file_month, share_id
             ) VALUES (
                 $1, '123456789', 5, 'global', 'manual', 'completed',
                 TRUE, 1, NULL, 88000,
                 0, DATE '2026-10-01', 'sh_legacy'
             )",
        )
        .bind(run_id)
        .execute(&db)
        .await?;
        sqlx::query(
            "INSERT INTO career_checks (run_id, saved_turns, pack_due) VALUES ($1, '{1}', $2)",
        )
        .bind(run_id)
        .bind(due)
        .execute(&db)
        .await?;

        let claimed = claimDueBatch(&db, 10).await?;
        assert_eq!(claimed.len(), 1);
        packOne(&db, &r2, &work_dir, &claimed[0], Duration::ZERO).await?;

        let (file_format, file_bytes, pack_due): (i16, Option<i32>, Option<DateTime<Utc>>) =
            sqlx::query_as(
                "SELECT c.file_format, c.file_bytes, cc.pack_due \
                 FROM careers c JOIN career_checks cc ON cc.run_id = c.run_id \
                 WHERE c.run_id = $1",
            )
            .bind(run_id)
            .fetch_one(&db)
            .await?;
        assert_eq!(file_format, 1);
        assert!(file_bytes.unwrap_or(0) > 0);
        assert!(pack_due.is_none());

        let expected_key = format!("{prefix}/log.json.zst");
        let packed_bytes = state
            .lock()
            .unwrap()
            .objects
            .get(&format!("runs/{expected_key}"))
            .unwrap()
            .clone();
        let packed: Value = serde_json::from_slice(&decompressBytes(&packed_bytes)?)?;
        let turns: Vec<i64> = packed["turns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["turn"].as_i64().unwrap())
            .collect();
        assert_eq!(turns, vec![1, 5, 72, 73]);
        assert_eq!(packed["turn_count"], 4);
        assert_eq!(packed["run"]["origin"], "legacy_share");
        assert_eq!(packed["run"]["parents"], json!([{"card_id": 100201}]));
        assert_eq!(packed["run"]["summary_metrics"]["fans"], 88000);

        let failures: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM storage_copy_failures")
            .fetch_one(&db)
            .await?;
        assert_eq!(failures, 0);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "uses temporary tables in a local PostgreSQL database"]
    async fn packOneArchivesZeroTurnManualCareerPreservingRunDocMetadata() -> anyhow::Result<()> {
        let db = openRunLogTestDb().await?;
        let state = Arc::new(Mutex::new(MockR2State::default()));
        let run_id = Uuid::new_v4();
        let prefix = format!("u/123456789/runs/manual/2026-08/{run_id}");
        let meta_key = runMetaKey(&prefix);

        {
            let mut guard = state.lock().unwrap();
            let run_gz = gzipBytes(&serde_json::to_vec(&json!({
                "v": 2,
                "status": "completed",
                "parents": [{"card_id": 100301, "blue_stars": 3}],
                "summary_metrics": {"fans": 125000, "career_static": {"ok": true}}
            }))?)?;
            guard.objects.insert(format!("runs/{meta_key}"), run_gz);
        }

        let r2 = spawnMockR2(Arc::clone(&state)).await;
        let work_dir = WorkDir::disabled();

        let started_at = DateTime::parse_from_rfc3339("2026-08-15T12:00:00Z")?.with_timezone(&Utc);
        let due = Utc::now() - chrono::Duration::minutes(1);

        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, scenario_id, region, run_mode, status,
                 has_turn_log, turn_count, last_turn, fans, started_at, file_format
             ) VALUES (
                 $1, '123456789', 5, 'global', 'manual', 'completed',
                 FALSE, 0, NULL, 125000, $2, 0
             )",
        )
        .bind(run_id)
        .bind(started_at)
        .execute(&db)
        .await?;
        sqlx::query("INSERT INTO career_checks (run_id, pack_due) VALUES ($1, $2)")
            .bind(run_id)
            .bind(due)
            .execute(&db)
            .await?;

        let claimed = claimDueBatch(&db, 10).await?;
        assert_eq!(claimed.len(), 1);
        packOne(&db, &r2, &work_dir, &claimed[0], Duration::ZERO).await?;

        let (file_format, file_month, file_bytes, pack_due): (
            i16,
            Option<NaiveDate>,
            Option<i32>,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT c.file_format, c.file_month, c.file_bytes, cc.pack_due \
             FROM careers c JOIN career_checks cc ON cc.run_id = c.run_id \
             WHERE c.run_id = $1",
        )
        .bind(run_id)
        .fetch_one(&db)
        .await?;
        assert_eq!(file_format, 1);
        assert_eq!(file_month, NaiveDate::from_ymd_opt(2026, 8, 1));
        assert!(file_bytes.unwrap_or(0) > 0);
        assert!(pack_due.is_none());

        let expected_key = format!("{prefix}/log.json.zst");
        let packed_bytes = state
            .lock()
            .unwrap()
            .objects
            .get(&format!("runs/{expected_key}"))
            .unwrap()
            .clone();
        let packed: Value = serde_json::from_slice(&decompressBytes(&packed_bytes)?)?;
        assert_eq!(packed["v"], 3);
        assert_eq!(packed["turn_count"], 0);
        assert_eq!(packed["turns"], json!([]));
        assert_eq!(
            packed["run"]["parents"],
            json!([{"card_id": 100301, "blue_stars": 3}])
        );
        assert_eq!(
            packed["run"]["summary_metrics"],
            json!({"fans": 125000, "career_static": {"ok": true}})
        );

        let failures: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM storage_copy_failures")
            .fetch_one(&db)
            .await?;
        assert_eq!(failures, 0);
        assert!(claimDueBatch(&db, 10).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "uses temporary tables in a local PostgreSQL database"]
    async fn packOneRecordsMissingTurnsWithoutWritingEmptyLogOrLooping() -> anyhow::Result<()> {
        let db = openRunLogTestDb().await?;
        let state = Arc::new(Mutex::new(MockR2State::default()));
        let r2 = spawnMockR2(Arc::clone(&state)).await;
        let work_dir = WorkDir::disabled();

        let run_id = Uuid::new_v4();
        let due = Utc::now() - chrono::Duration::minutes(1);
        let old_updated = Utc::now() - chrono::Duration::days(10);

        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, scenario_id, region, run_mode, status,
                 has_turn_log, turn_count, last_turn, file_format, file_month, updated_at
             ) VALUES (
                 $1, '123456789', 5, 'global', 'manual', 'abandoned',
                 TRUE, 12, 12, 0, DATE '2026-11-01', $2
             )",
        )
        .bind(run_id)
        .bind(old_updated)
        .execute(&db)
        .await?;
        sqlx::query(
            "INSERT INTO career_checks (run_id, saved_turns, pack_due) VALUES ($1, '{1, 2}', $2)",
        )
        .bind(run_id)
        .bind(due)
        .execute(&db)
        .await?;

        let claimed = claimDueBatch(&db, 10).await?;
        assert_eq!(claimed.len(), 1);
        packOne(&db, &r2, &work_dir, &claimed[0], Duration::ZERO).await?;

        assert!(state.lock().unwrap().objects.is_empty());

        let (file_format, pack_due, packing_until): (
            i16,
            Option<DateTime<Utc>>,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT c.file_format, cc.pack_due, cc.packing_until \
             FROM careers c JOIN career_checks cc ON cc.run_id = c.run_id \
             WHERE c.run_id = $1",
        )
        .bind(run_id)
        .fetch_one(&db)
        .await?;
        assert_eq!(file_format, 0);
        assert!(pack_due.is_none());
        assert!(packing_until.is_none());

        let reason: String = sqlx::query_scalar(
            "SELECT reason FROM storage_copy_failures WHERE name = $1 AND id = $2",
        )
        .bind(CAREER_COMPACTION_TASK_NAME)
        .bind(run_id)
        .fetch_one(&db)
        .await?;
        assert_eq!(reason, COMPACTION_FAILURE_MISSING_TURNS);

        assert!(claimDueBatch(&db, 10).await?.is_empty());
        assert_eq!(markIdleCareersForPacking(&db).await?, 0);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "uses temporary tables in a local PostgreSQL database"]
    async fn packOneRecordsVerifiedCorruptObjectWhileTransient500UsesRetry() -> anyhow::Result<()> {
        let db = openRunLogTestDb().await?;
        let state = Arc::new(Mutex::new(MockR2State::default()));

        let corrupt_id = Uuid::new_v4();
        let corrupt_turns = format!("u/123456789/runs/manual/2026-11/{corrupt_id}/turns/");

        let transient_id = Uuid::new_v4();
        let transient_turns = format!("u/123456789/runs/manual/2026-11/{transient_id}/turns/");

        {
            let mut guard = state.lock().unwrap();
            guard.objects.insert(
                format!("runs/{corrupt_turns}001.json.gz"),
                vec![0x1f, 0x8b, 0x00, 0xff],
            );
            guard
                .scripted_gets
                .entry(format!("runs/{transient_turns}001.json.gz"))
                .or_default()
                .push_back((StatusCode::SERVICE_UNAVAILABLE, b"try again".to_vec()));
        }

        let r2 = spawnMockR2(Arc::clone(&state)).await;
        let work_dir = WorkDir::disabled();
        let due = Utc::now() - chrono::Duration::minutes(1);

        for id in [corrupt_id, transient_id] {
            sqlx::query(
                "INSERT INTO careers (
                     run_id, account_id, scenario_id, region, run_mode, status,
                     has_turn_log, turn_count, last_turn, file_format, file_month
                 ) VALUES (
                     $1, '123456789', 5, 'global', 'manual', 'completed',
                     TRUE, 1, 1, 0, DATE '2026-11-01'
                 )",
            )
            .bind(id)
            .execute(&db)
            .await?;
            sqlx::query(
                "INSERT INTO career_checks (run_id, saved_turns, pack_due) VALUES ($1, '{1}', $2)",
            )
            .bind(id)
            .bind(due)
            .execute(&db)
            .await?;
        }

        assert_eq!(packRound(&db, &r2, &work_dir).await?, 2);

        let corrupt_reason: String = sqlx::query_scalar(
            "SELECT reason FROM storage_copy_failures WHERE name = $1 AND id = $2",
        )
        .bind(CAREER_COMPACTION_TASK_NAME)
        .bind(corrupt_id)
        .fetch_one(&db)
        .await?;
        assert!(corrupt_reason.starts_with("corrupt_r2_object:"));

        let corrupt_due: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT pack_due FROM career_checks WHERE run_id = $1")
                .bind(corrupt_id)
                .fetch_one(&db)
                .await?;
        assert!(corrupt_due.is_none());

        let transient_failures: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM storage_copy_failures WHERE name = $1 AND id = $2",
        )
        .bind(CAREER_COMPACTION_TASK_NAME)
        .bind(transient_id)
        .fetch_one(&db)
        .await?;
        assert_eq!(transient_failures, 0);

        let (transient_due, transient_lease): (Option<DateTime<Utc>>, Option<DateTime<Utc>>) =
            sqlx::query_as("SELECT pack_due, packing_until FROM career_checks WHERE run_id = $1")
                .bind(transient_id)
                .fetch_one(&db)
                .await?;
        assert!(transient_due.unwrap() > due);
        assert!(transient_lease.is_none());
        Ok(())
    }
}
