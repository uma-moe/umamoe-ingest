use chrono::{DateTime, Utc};
use sqlx::{types::Json, PgPool};
use uuid::Uuid;

use super::{applyArchiveTurns, Finding, RunLog, RunResult, Verdict, COPIED_PRINTS};
use crate::types::companion::TrainingTurnInput;

/// `None` if the log cannot be read. The upload then works as before, only without a check.
pub async fn load(db: &PgPool, account_id: &str, run_id: Uuid) -> Option<RunLog> {
    let log = sqlx::query_scalar::<_, Option<Json<RunLog>>>(
        "SELECT cc.log_check \
         FROM careers c \
         JOIN career_checks cc ON cc.run_id = c.run_id \
         WHERE c.run_id = $1 AND c.account_id = $2",
    )
    .bind(run_id)
    .bind(account_id)
    .fetch_optional(db)
    .await;
    match log {
        Ok(log) => Some(log.flatten().map(|log| log.0).unwrap_or_default()),
        Err(error) => {
            tracing::warn!(%error, %run_id, "could not read the log check of a run");
            None
        }
    }
}

/// A turn is closed once a later one was stored. Uploading it again changes nothing.
pub fn closeTurns(
    turns: &mut Vec<TrainingTurnInput>,
    log: Option<&RunLog>,
    saved_turns: &[i16],
    is_finished: bool,
) {
    let Some(last) = log.map(|log| log.turn).filter(|&turn| turn > 0) else {
        return;
    };
    turns.retain(|entry| {
        let is_saved = saved_turns
            .iter()
            .any(|&turn| i32::from(turn) == entry.turn);
        let is_open = entry.turn > last || (entry.turn == last && !is_finished);
        is_open || !is_saved
    });
}

pub async fn noteTurns(
    db: &PgPool,
    run_id: Uuid,
    log: Option<RunLog>,
    turns: &[TrainingTurnInput],
    build: (Option<i32>, &[i32]),
    seen_at: DateTime<Utc>,
) {
    let Some(mut log) = log else {
        return;
    };
    log.observeBuild(build.0, build.1);
    let mut turns: Vec<&TrainingTurnInput> = turns.iter().collect();
    turns.sort_by_key(|entry| entry.turn);
    for entry in turns {
        log.observe(entry, seen_at);
    }

    storeLog(db, run_id, &log).await;
}

pub async fn noteArchiveTurns(
    db: &PgPool,
    run_id: Uuid,
    log: Option<RunLog>,
    existing_is_completed: bool,
    turns: &[TrainingTurnInput],
    build: (Option<i32>, &[i32]),
    fallback_at: DateTime<Utc>,
) -> Option<RunLog> {
    let log = log?;
    let log = applyArchiveTurns(log, existing_is_completed, turns, build, fallback_at);
    storeLog(db, run_id, &log).await;
    Some(log)
}

async fn storeLog(db: &PgPool, run_id: Uuid, log: &RunLog) {
    let stored = sqlx::query("UPDATE career_checks SET log_check = $2 WHERE run_id = $1")
        .bind(run_id)
        .bind(Json(log))
        .execute(db)
        .await;
    if let Err(error) = stored {
        tracing::warn!(%error, %run_id, "could not store the log check of a run");
    }
}

pub async fn noteResult(db: &PgPool, run_id: Uuid, log: Option<RunLog>, result: &RunResult) {
    let Some(log) = log else {
        return;
    };
    if let Err(error) = storeVerdict(db, run_id, &log, result, true).await {
        tracing::warn!(%error, %run_id, "could not store the verdict of a run");
    }
}

pub async fn noteArchiveResult(db: &PgPool, run_id: Uuid, log: Option<RunLog>, result: &RunResult) {
    let Some(log) = log else {
        return;
    };
    if let Err(error) = storeVerdict(db, run_id, &log, result, false).await {
        tracing::warn!(%error, %run_id, "could not store the verdict of a run");
    }
}

async fn storeVerdict(
    db: &PgPool,
    run_id: Uuid,
    log: &RunLog,
    result: &RunResult,
    check_rushed: bool,
) -> Result<(), sqlx::Error> {
    let (_, mut findings) = if check_rushed {
        log.judge(result)
    } else {
        log.judgeArchive(result)
    };
    if isCopy(db, run_id, &log.prints).await? {
        findings.push(Finding::Copied);
    }
    let verdict = super::verdict(&findings);
    tracing::info!(%run_id, ?verdict, ?findings, "checked a run");
    sqlx::query(
        "WITH updated_career AS ( \
             UPDATE careers SET log_verdict = $2, log_findings = $3 \
             WHERE run_id = $1 \
             RETURNING run_id \
         ) \
         UPDATE career_checks \
         SET log_prints = $4 \
         FROM updated_career \
         WHERE career_checks.run_id = updated_career.run_id",
    )
    .bind(run_id)
    .bind(verdict.asStr())
    .bind(findings.iter().map(Finding::name).collect::<Vec<_>>())
    .bind(&log.prints)
    .execute(db)
    .await?;
    Ok(())
}

/// The first run with these trainings is the original, so it stays one when it is uploaded again.
///
/// `OFFSET 0` looks each print up by itself. Without it PostgreSQL reads every run there is.
/// The operator is written out, because the one of `intarray` cannot use the index.
async fn isCopy(db: &PgPool, run_id: Uuid, prints: &[i32]) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM unnest($1) print \
             CROSS JOIN LATERAL ( \
                 SELECT cc.run_id FROM career_checks cc \
                 WHERE cc.log_prints OPERATOR(pg_catalog.@>) ARRAY[print] OFFSET 0 \
             ) hit \
             JOIN careers earlier ON earlier.run_id = hit.run_id \
             WHERE earlier.created_at < (SELECT created_at FROM careers WHERE run_id = $2) \
             GROUP BY earlier.run_id \
             HAVING count(DISTINCT print) >= $3 \
         )",
    )
    .bind(prints)
    .bind(run_id)
    .bind(COPIED_PRINTS)
    .fetch_one(db)
    .await
}

impl Verdict {
    pub fn asStr(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Incomplete => "incomplete",
            Self::Failed => "failed",
        }
    }
}

impl Finding {
    pub fn name(&self) -> String {
        serde_json::to_value(self)
            .ok()
            .and_then(|name| name.as_str().map(str::to_owned))
            .unwrap_or_default()
    }
}
