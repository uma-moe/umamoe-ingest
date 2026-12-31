use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::ingest::companion::{
    runFolderPrefix, runJsonlKey, runMetaKey, runPackingJsonlKey, runTurnKey,
};
use crate::r2::{decompressBytes, zstdBytes, R2Client};
use crate::types::companion::RunMode;
use crate::types::run_log::{
    ClaimedCareerLog, TurnEntry, ARCHIVE_ZSTD_LEVEL, IDLE_CAREER_SWEEP_INTERVAL_SECS, LOGS_AT_ONCE,
    LOGS_PER_ROUND, PACK_AFTER_RENAME_WAIT_SECS, PACK_LOOP_PAUSE_SECS, PACK_RETRY_DELAY_MINUTES,
    ZSTD_CONTENT_TYPE,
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
    let has_careers: bool = sqlx::query_scalar("SELECT to_regclass('careers') IS NOT NULL")
        .fetch_one(db)
        .await?;
    if !has_careers {
        return Ok(0);
    }

    let res = sqlx::query(
        r#"
        UPDATE training_runs tr
        SET compaction_due = NOW()
        FROM careers c
        WHERE c.run_id = tr.run_id
          AND tr.status <> 'completed'
          AND tr.has_turn_log = TRUE
          AND tr.compaction_due IS NULL
          AND c.file_format = 0
          AND tr.updated_at < NOW() - INTERVAL '7 days'
        "#,
    )
    .execute(db)
    .await?;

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
                let _ = markPackRetry(&db, run_id, log.compaction_due).await;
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
    let has_checks: bool = sqlx::query_scalar("SELECT to_regclass('career_checks') IS NOT NULL")
        .fetch_one(db)
        .await?;
    if !has_checks {
        return Ok(Vec::new());
    }

    let mut tx = db.begin().await?;
    let rows: Vec<ClaimedCareerLog> = sqlx::query_as(
        r#"
        WITH due AS (
            SELECT cc.run_id
            FROM career_checks cc
            JOIN training_runs tr ON tr.run_id = cc.run_id
            WHERE cc.pack_due IS NOT NULL
              AND cc.pack_due <= NOW()
              AND (cc.packing_until IS NULL OR cc.packing_until < NOW())
              AND tr.run_mode IN ('manual', 'independent')
            ORDER BY
                (tr.completed_at IS NOT NULL AND tr.completed_at > NOW() - INTERVAL '1 day') DESC,
                cc.pack_due ASC
            LIMIT $1
            FOR UPDATE OF cc SKIP LOCKED
        ),
        claimed AS (
            UPDATE career_checks cc
            SET packing_until = NOW() + INTERVAL '5 minutes'
            FROM due
            WHERE cc.run_id = due.run_id
            RETURNING cc.run_id, cc.pack_due
        )
        SELECT
            tr.run_id,
            tr.account_id,
            tr.region,
            tr.scenario_id,
            tr.run_mode,
            tr.status,
            tr.card_id,
            tr.trained_chara_id,
            tr.rank_score,
            tr.luck_score,
            tr.final_stats,
            tr.deck,
            tr.parents,
            tr.sparks,
            tr.summary_metrics,
            tr.saved_turns,
            tr.last_turn,
            tr.r2_key,
            tr.r2_prefix,
            tr.r2_turns_prefix,
            tr.r2_log_key,
            tr.r2_archived_key,
            tr.share_id,
            tr.started_at,
            tr.completed_at,
            tr.created_at,
            claimed.pack_due AS compaction_due
        FROM claimed
        JOIN training_runs tr ON tr.run_id = claimed.run_id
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
    let mut tx = db.begin().await?;
    sqlx::query(
        "UPDATE training_runs SET compaction_due = $3 \
         WHERE run_id = $1 \
           AND (compaction_due IS NULL OR compaction_due::timestamptz(0) = $2::timestamptz(0))",
    )
    .bind(run_id)
    .bind(claimed_due)
    .bind(retry_at)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE career_checks SET packing_until = NULL, pack_due = $3 \
         WHERE run_id = $1 \
           AND (pack_due IS NULL OR pack_due::timestamptz(0) = $2::timestamptz(0))",
    )
    .bind(run_id)
    .bind(claimed_due)
    .bind(retry_at)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn packOne(
    db: &PgPool,
    r2: &Arc<R2Client>,
    work_dir: &WorkDir,
    log: &ClaimedCareerLog,
    rename_wait: Duration,
) -> anyhow::Result<()> {
    let prefix = log.r2_prefix.clone().unwrap_or_else(|| {
        let mode = if log.run_mode == "independent" {
            RunMode::Independent
        } else {
            RunMode::Manual
        };
        let month = resolveFileMonth(log);
        runFolderPrefix(&log.account_id, mode, &month, log.run_id)
    });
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

    let mut turns_map: BTreeMap<i32, TurnEntry> = BTreeMap::new();
    let mut latest_run_doc: Option<Value> = None;

    if let Some(existing_log_key) = log.r2_log_key.as_deref().or_else(|| {
        log.r2_key
            .as_deref()
            .filter(|k| k.ends_with("/log.json.zst") || k.ends_with("/log.json.gz"))
    }) {
        if let Some(val) = fetchR2Json(r2, r2.runsBucket(), existing_log_key).await? {
            if let Some(run_obj) = val.get("run").filter(|v| v.is_object()) {
                latest_run_doc = Some(run_obj.clone());
            }
            collectTurnsFromValue(log, &val, 0, &mut turns_map);
        }
    }

    if let Some(archive_key) = log.r2_archived_key.as_deref() {
        if let Some(raw) = fetchR2Decompressed(r2, r2.runsBucket(), archive_key).await? {
            let text = String::from_utf8(raw).context("archive JSONL is not UTF-8")?;
            if let Some(entry) = extractRunFromArchiveJsonl(&text, log.run_id) {
                if let Some(run_obj) = entry.get("run").filter(|v| v.is_object()) {
                    latest_run_doc = Some(run_obj.clone());
                } else if looksLikeRunDoc(&entry) {
                    latest_run_doc = Some(entry.clone());
                }
                collectTurnsFromValue(log, &entry, 1, &mut turns_map);
            }
        }
    }

    if log.run_mode == "manual" {
        if let Some(turns_prefix) = log.r2_turns_prefix.as_deref() {
            let turn_numbers: Vec<i32> = if log.saved_turns.is_empty() {
                (1..=log.last_turn.unwrap_or(0)).collect()
            } else {
                log.saved_turns.iter().map(|&t| i32::from(t)).collect()
            };
            let mut reads = JoinSet::new();
            for turn in turn_numbers {
                let (r2, key) = (r2.clone(), runTurnKey(turns_prefix, turn));
                reads.spawn(async move {
                    anyhow::Ok((turn, fetchR2Json(&r2, r2.runsBucket(), &key).await?))
                });
            }
            while let Some(res) = reads.join_next().await {
                if let (turn, Some(val)) = res?? {
                    insertTurnCandidate(log, turn, val, 2, &mut turns_map);
                }
            }
        }

        let meta_key = runMetaKey(&prefix);
        if let Some(meta_val) = fetchR2Json(r2, r2.runsBucket(), &meta_key).await? {
            if meta_val.is_object() {
                latest_run_doc = Some(meta_val);
            }
        }
    }

    if let Some(raw_key) = log.r2_key.as_deref() {
        let already_loaded = log.r2_log_key.as_deref() == Some(raw_key)
            || raw_key.ends_with("/log.json.zst")
            || raw_key.ends_with("/log.json.gz")
            || (log.run_mode == "manual" && raw_key == runMetaKey(&prefix));
        if !already_loaded {
            if let Some(val) = fetchR2Json(r2, r2.runsBucket(), raw_key).await? {
                if let Some(run_obj) = val.get("run").filter(|v| v.is_object()) {
                    latest_run_doc = Some(run_obj.clone());
                } else if looksLikeRunDoc(&val) {
                    latest_run_doc = Some(val.clone());
                }
                collectTurnsFromValue(log, &val, 3, &mut turns_map);
            }
        }
    }

    if let Some(share_id) = log.share_id.as_deref() {
        let share_key = format!("runs/{share_id}.json.gz");
        if let Some(share_val) = fetchR2Json(r2, r2.sharesBucket(), &share_key).await? {
            if let Some(turn_log) = share_val.get("turn_log") {
                collectTurnsFromValue(log, turn_log, 4, &mut turns_map);
            }
        }
    }

    if has_packing_file {
        if let Some(raw) = work_dir.readBytes("runs", &packing_key).await? {
            for line in parseJsonlBytes(&raw) {
                if let Some(td) = line.get("turn_doc") {
                    collectTurnsFromValue(log, td, 5, &mut turns_map);
                }
                if let Some(rd) = line.get("run_doc").filter(|v| v.is_object()) {
                    latest_run_doc = Some(rd.clone());
                }
            }
        }
    }

    let sorted_turns: Vec<Value> = turns_map.into_values().map(|entry| entry.doc).collect();
    let is_empty = log.run_mode == "manual" && sorted_turns.is_empty();
    let key = resolveLogZstKey(log);
    let mut packed_size: Option<i64> = None;

    if !is_empty {
        let run_doc = resolveRunDoc(log, latest_run_doc);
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
        packed_size = Some(uploadAndVerifyCareerLog(r2, &key, &merged_doc).await?);
    }

    let mut tx = db.begin().await?;
    let updated = if log.run_mode == "independent" {
        sqlx::query(
            "UPDATE training_runs \
             SET r2_key = COALESCE($2, r2_key), \
                 r2_size_bytes = COALESCE($3, r2_size_bytes), \
                 compaction_due = CASE \
                     WHEN compaction_due::timestamptz(0) IS DISTINCT FROM $4::timestamptz(0) \
                     THEN compaction_due \
                 END \
             WHERE run_id = $1",
        )
        .bind(log.run_id)
        .bind((!is_empty).then_some(&key))
        .bind(packed_size)
        .bind(log.compaction_due)
        .execute(&mut *tx)
        .await?
        .rows_affected()
    } else {
        sqlx::query(
            "UPDATE training_runs \
             SET r2_log_key = COALESCE($2, r2_log_key), \
                 r2_size_bytes = COALESCE($3, r2_size_bytes), \
                 compaction_due = CASE \
                     WHEN compaction_due::timestamptz(0) IS DISTINCT FROM $4::timestamptz(0) \
                     THEN compaction_due \
                 END \
             WHERE run_id = $1",
        )
        .bind(log.run_id)
        .bind((!is_empty).then_some(&key))
        .bind(packed_size)
        .bind(log.compaction_due)
        .execute(&mut *tx)
        .await?
        .rows_affected()
    };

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
    .bind(log.compaction_due)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    if updated == 0 && !is_empty {
        r2.deleteObject(r2.runsBucket(), &key).await?;
    }

    if has_packing_file {
        let _ = work_dir.deleteFile("runs", &packing_key).await;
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

fn isMissingParents(val: Option<&Value>) -> bool {
    match val {
        None | Some(Value::Null) => true,
        Some(Value::Array(arr)) => arr.is_empty(),
        _ => false,
    }
}

fn isMissingSummaryMetrics(val: Option<&Value>) -> bool {
    match val {
        None | Some(Value::Null) => true,
        Some(Value::Object(obj)) => obj.is_empty(),
        _ => false,
    }
}

fn resolveRunDoc(log: &ClaimedCareerLog, latest_run_doc: Option<Value>) -> Value {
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
        "turn_count": log.saved_turns.len(),
        "last_turn": log.last_turn,
        "rank_score": log.rank_score,
        "luck_score": log.luck_score,
        "final_stats": log.final_stats,
        "deck": log.deck,
        "parents": log.parents,
        "sparks": log.sparks,
        "summary_metrics": log.summary_metrics,
        "started_at": log.started_at,
        "completed_at": log.completed_at,
    });

    let Some(mut doc) = latest_run_doc else {
        return fallback;
    };
    if let Some(obj) = doc.as_object_mut() {
        if isMissingParents(obj.get("parents")) && !isMissingParents(Some(&log.parents)) {
            obj.insert("parents".into(), log.parents.clone());
        }
        if isMissingSummaryMetrics(obj.get("summary_metrics"))
            && !isMissingSummaryMetrics(Some(&log.summary_metrics))
        {
            obj.insert("summary_metrics".into(), log.summary_metrics.clone());
        }
    }
    doc
}

pub fn resolveFileMonth(log: &ClaimedCareerLog) -> String {
    for candidate in [
        log.r2_prefix.as_deref(),
        log.r2_log_key.as_deref(),
        log.r2_key.as_deref(),
    ] {
        if let Some(month) = candidate.and_then(extractMonthFromPath) {
            return month;
        }
    }
    log.started_at
        .or(log.completed_at)
        .unwrap_or(log.created_at)
        .format("%Y-%m")
        .to_string()
}

pub fn resolveLogZstKey(log: &ClaimedCareerLog) -> String {
    let month = resolveFileMonth(log);
    format!(
        "u/{}/runs/{}/{}/{}/log.json.zst",
        log.account_id, log.run_mode, month, log.run_id
    )
}

fn extractMonthFromPath(path: &str) -> Option<String> {
    for seg in path.split('/') {
        let bytes = seg.as_bytes();
        if bytes.len() == 7
            && bytes[0..4].iter().all(u8::is_ascii_digit)
            && bytes[4] == b'-'
            && bytes[5..7].iter().all(u8::is_ascii_digit)
        {
            let month: u32 = seg[5..7].parse().ok()?;
            if (1..=12).contains(&month) {
                return Some(seg.to_string());
            }
        }
    }
    None
}

fn extractRunFromArchiveJsonl(jsonl: &str, run_id: Uuid) -> Option<Value> {
    let target = run_id.to_string();
    for line in jsonl.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(entry) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if entry.get("run_id").and_then(Value::as_str) == Some(target.as_str()) {
            return entry.get("payload").cloned().or(Some(entry));
        }
    }
    None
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
            rank_score: Some(21000),
            luck_score: Some(1.5),
            final_stats: json!({"speed": 1400}),
            deck: json!([30028]),
            parents: json!([{"card_id": 100201}]),
            sparks: json!({"blue_stars": 3}),
            summary_metrics: json!({"fans": 100000}),
            saved_turns: vec![1, 2],
            last_turn: Some(2),
            r2_key: None,
            r2_prefix: Some(
                "u/123456789/runs/manual/2026-11/11111111-1111-1111-1111-111111111111".into(),
            ),
            r2_turns_prefix: Some(
                "u/123456789/runs/manual/2026-11/11111111-1111-1111-1111-111111111111/turns/"
                    .into(),
            ),
            r2_log_key: None,
            r2_archived_key: None,
            share_id: None,
            started_at: None,
            completed_at: None,
            created_at: DateTime::parse_from_rfc3339("2026-12-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            compaction_due: Utc::now(),
        }
    }

    #[test]
    fn resolvesFileMonthFromPrefixLogKeyR2KeyOrTimestamps() {
        let mut log = sampleLog();
        assert_eq!(
            resolveLogZstKey(&log),
            "u/123456789/runs/manual/2026-11/11111111-1111-1111-1111-111111111111/log.json.zst"
        );

        log.r2_prefix = None;
        log.run_mode = "independent".into();
        log.r2_key = Some(
            "u/123456789/runs/independent/2026-09/11111111-1111-1111-1111-111111111111/run.json.gz"
                .into(),
        );
        assert_eq!(
            resolveLogZstKey(&log),
            "u/123456789/runs/independent/2026-09/11111111-1111-1111-1111-111111111111/log.json.zst"
        );

        log.r2_key = None;
        assert_eq!(resolveFileMonth(&log), "2026-12");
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
    fn fillsMissingParentsAndSummaryMetricsFromDbRow() {
        let log = sampleLog();
        let resolved = resolveRunDoc(
            &log,
            Some(json!({
                "v": 2,
                "status": "completed",
                "parents": [],
                "summary_metrics": {}
            })),
        );
        assert_eq!(resolved["parents"], log.parents);
        assert_eq!(resolved["summary_metrics"], log.summary_metrics);
    }

    #[test]
    fn zstdArchiveRoundTripsV3WithoutDictionary() {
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
            "run": resolveRunDoc(&log, None),
        });
        let raw = serde_json::to_vec(&doc).unwrap();
        let compressed = zstdBytes(&raw, ARCHIVE_ZSTD_LEVEL).unwrap();
        assert!(compressed.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]));
        let unpacked: Value =
            serde_json::from_slice(&decompressBytes(&compressed).unwrap()).unwrap();
        assert_eq!(unpacked, doc);
    }

    #[tokio::test]
    async fn readBackComparisonAcceptsExactMatchAndRejectsMismatch() {
        use crate::types::r2::R2Config;
        use axum::body::Bytes;
        use axum::extract::State;
        use axum::http::{Method, StatusCode, Uri};
        use std::collections::HashMap;
        use std::sync::Mutex;

        type Store = Arc<Mutex<HashMap<String, Vec<u8>>>>;

        async fn spawnMock(corrupt_get: bool) -> (R2Client, Store) {
            let store: Store = Arc::new(Mutex::new(HashMap::new()));
            let store_clone = Arc::clone(&store);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let host = listener.local_addr().unwrap().to_string();
            let app = axum::Router::new()
                .fallback(
                    move |State(store): State<Store>, method: Method, uri: Uri, body: Bytes| async move {
                        let path = uri.path().trim_start_matches('/').to_string();
                        match method {
                            Method::PUT => {
                                store.lock().unwrap().insert(path, body.to_vec());
                                (StatusCode::OK, Vec::new())
                            }
                            Method::GET => {
                                if corrupt_get {
                                    let bad = zstdBytes(br#"{"v":3,"turns":[]}"#, 3).unwrap();
                                    return (StatusCode::OK, bad);
                                }
                                match store.lock().unwrap().get(&path).cloned() {
                                    Some(bytes) => (StatusCode::OK, bytes),
                                    None => (StatusCode::NOT_FOUND, Vec::new()),
                                }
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
            "run": resolveRunDoc(&log, None),
        });

        let (ok_r2, ok_store) = spawnMock(false).await;
        let size = uploadAndVerifyCareerLog(&ok_r2, &key, &doc).await.unwrap();
        assert!(size > 0);
        assert!(ok_store
            .lock()
            .unwrap()
            .contains_key(&format!("runs/{key}")));

        let (bad_r2, _) = spawnMock(true).await;
        let err = uploadAndVerifyCareerLog(&bad_r2, &key, &doc)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("read-back comparison failed"));
    }
}
