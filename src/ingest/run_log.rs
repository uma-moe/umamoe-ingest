//! Turns arrive one file each. A finished career becomes one file, so opening it is one request.

use std::{io::Read, sync::Arc, time::Duration};

use flate2::read::GzDecoder;
use sqlx::PgPool;
use tokio::task::JoinSet;

use crate::{
    ingest::companion::runTurnKey,
    r2::{gzipBytes, R2Client},
    types::run_log::{FinishedLog, LOGS_AT_ONCE, LOGS_PER_ROUND, MERGE_PAUSE},
};

/// Beta and production may merge the same log. Both write the same file then.
pub async fn mergeLogs(db: PgPool, r2: Arc<R2Client>) {
    loop {
        match mergeRound(&db, &r2).await {
            Ok(merged) if merged == LOGS_PER_ROUND as usize => continue,
            Ok(_) => {}
            Err(error) => tracing::warn!(%error, "could not look for finished logs"),
        }
        tokio::time::sleep(Duration::from_secs(MERGE_PAUSE)).await;
    }
}

pub(crate) async fn mergeRound(db: &PgPool, r2: &Arc<R2Client>) -> Result<usize, sqlx::Error> {
    let logs: Vec<FinishedLog> = sqlx::query_as(
        "SELECT run_id, account_id, region, scenario_id, saved_turns, last_turn, \
                r2_prefix, r2_turns_prefix, compaction_due \
         FROM training_runs \
         WHERE run_mode = 'manual' AND status = 'completed' AND has_turn_log = TRUE \
           AND compaction_due IS NOT NULL AND r2_prefix IS NOT NULL AND r2_turns_prefix IS NOT NULL \
         ORDER BY compaction_due \
         LIMIT $1",
    )
    .bind(LOGS_PER_ROUND)
    .fetch_all(db)
    .await?;

    let found = logs.len();
    let mut merges = JoinSet::new();
    for log in logs {
        if merges.len() == LOGS_AT_ONCE {
            merges.join_next().await;
        }
        let (db, r2) = (db.clone(), r2.clone());
        merges.spawn(async move {
            let run_id = log.run_id;
            if let Err(error) = merge(&db, &r2, &log).await {
                tracing::warn!(%error, %run_id, "could not merge a log, trying again later");
                let _ = sqlx::query(
                    "UPDATE training_runs SET compaction_due = now() \
                     WHERE run_id = $1 AND compaction_due = $2",
                )
                .bind(run_id)
                .bind(log.compaction_due)
                .execute(&db)
                .await;
            }
        });
    }
    while merges.join_next().await.is_some() {}
    Ok(found)
}

async fn merge(db: &PgPool, r2: &Arc<R2Client>, log: &FinishedLog) -> anyhow::Result<()> {
    let turns = readTurns(r2, log).await?;
    let key = format!("{}/log.json.gz", log.r2_prefix.trim_end_matches('/'));
    let is_empty = turns.is_empty();
    if !is_empty {
        let packed = gzipBytes(&joinTurns(log, &turns)?)?;
        r2.putObject(
            r2.runsBucket(),
            &key,
            packed,
            "application/json",
            Some("gzip"),
        )
        .await?;
    }

    // A turn that came in meanwhile set a new time, so the log is merged once more.
    let updated = sqlx::query(
        "UPDATE training_runs \
         SET r2_log_key = COALESCE($2, r2_log_key), \
             compaction_due = CASE WHEN compaction_due <> $3 THEN compaction_due END \
         WHERE run_id = $1",
    )
    .bind(log.run_id)
    .bind((!is_empty).then_some(&key))
    .bind(log.compaction_due)
    .execute(db)
    .await?
    .rows_affected();

    // Its owner deleted the career while it was merged.
    if updated == 0 && !is_empty {
        r2.deleteObject(r2.runsBucket(), &key).await?;
    }
    Ok(())
}

async fn readTurns(r2: &Arc<R2Client>, log: &FinishedLog) -> anyhow::Result<Vec<Vec<u8>>> {
    let turns: Vec<i32> = if log.saved_turns.is_empty() {
        (1..=log.last_turn.unwrap_or(0)).collect()
    } else {
        log.saved_turns
            .iter()
            .map(|&turn| i32::from(turn))
            .collect()
    };

    let mut reads = JoinSet::new();
    for turn in turns {
        let (r2, key) = (r2.clone(), runTurnKey(&log.r2_turns_prefix, turn));
        reads.spawn(async move { anyhow::Ok((turn, r2.getObject(r2.runsBucket(), &key).await?)) });
    }

    let mut documents = Vec::with_capacity(reads.len());
    while let Some(read) = reads.join_next().await {
        if let (turn, Some(packed)) = read?? {
            let mut document = Vec::new();
            GzDecoder::new(packed.as_slice()).read_to_end(&mut document)?;
            documents.push((turn, document));
        }
    }
    documents.sort_unstable_by_key(|(turn, _)| *turn);
    Ok(documents
        .into_iter()
        .map(|(_, document)| document)
        .collect())
}

/// The turn files are JSON we wrote ourselves, so they are joined as they are.
fn joinTurns(log: &FinishedLog, turns: &[Vec<u8>]) -> serde_json::Result<Vec<u8>> {
    let mut joined = serde_json::to_vec(&serde_json::json!({
        "v": 2,
        "run_id": log.run_id,
        "account_id": log.account_id,
        "region": log.region,
        "scenario_id": log.scenario_id,
        "run_mode": "manual",
        "turn_count": turns.len(),
    }))?;
    joined.pop();
    joined.extend_from_slice(b",\"turns\":[");
    joined.extend_from_slice(&turns.join(&b","[..]));
    joined.extend_from_slice(b"]}");
    Ok(joined)
}
