//! Reads finished runs back, to try the checks on logs we already have.

use std::io::Read;

use flate2::read::GzDecoder;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use super::RunResult;
use crate::{
    ingest::companion::{extractTurnItemsFromTurnLog, runTurnKey},
    r2::R2Client,
    types::companion::TrainingTurnInput,
};

#[derive(Debug, sqlx::FromRow)]
pub struct StoredRun {
    pub run_id: Uuid,
    pub scenario_id: i32,
    card_id: Option<i32>,
    rank_score: Option<i64>,
    deck_card_ids: Vec<i32>,
    stats: Option<Vec<i32>>,
    saved_turns: Vec<i16>,
    last_turn: Option<i32>,
    r2_log_key: Option<String>,
    r2_turns_prefix: Option<String>,
}

impl StoredRun {
    pub fn result(&self) -> RunResult {
        RunResult {
            stats: self.stats.clone().and_then(|stats| stats.try_into().ok()),
            rating: self.rank_score,
            card_id: self.card_id,
            deck: self.deck_card_ids.clone(),
        }
    }
}

pub async fn newestRuns(db: &PgPool, count: i64) -> Result<Vec<StoredRun>, sqlx::Error> {
    sqlx::query_as(
        "SELECT run_id, scenario_id, card_id, rank_score, deck_card_ids, saved_turns, last_turn, \
                r2_log_key, r2_turns_prefix, \
                CASE WHEN total_stats IS NOT NULL \
                     THEN ARRAY[speed, stamina, power, guts, wit]::int[] END AS stats \
         FROM training_runs \
         WHERE run_mode = 'manual' AND status = 'completed' AND has_turn_log \
         ORDER BY created_at DESC \
         LIMIT $1",
    )
    .bind(count)
    .fetch_all(db)
    .await
}

/// A finished log is one file after a while, and one file per turn before that.
pub async fn readTurns(r2: &R2Client, run: &StoredRun) -> anyhow::Result<Vec<TrainingTurnInput>> {
    if let Some(key) = &run.r2_log_key {
        if let Some(log) = readJson(r2, key).await? {
            let log = log.get("turn_log").unwrap_or(&log);
            return Ok(extractTurnItemsFromTurnLog(log)
                .into_iter()
                .map(unwrapPayload)
                .collect());
        }
    }

    let Some(prefix) = &run.r2_turns_prefix else {
        return Ok(Vec::new());
    };
    let saved: Vec<i32> = if run.saved_turns.is_empty() {
        (1..=run.last_turn.unwrap_or(0)).collect()
    } else {
        run.saved_turns
            .iter()
            .map(|&turn| i32::from(turn))
            .collect()
    };
    let mut turns = Vec::with_capacity(saved.len());
    for turn in saved {
        if let Some(document) = readJson(r2, &runTurnKey(prefix, turn)).await? {
            turns.extend(
                extractTurnItemsFromTurnLog(&Value::Array(vec![document]))
                    .into_iter()
                    .map(unwrapPayload),
            );
        }
    }
    Ok(turns)
}

/// Prints say nothing about whether a run is real, only that its trainings are known.
pub async fn rememberPrints(db: &PgPool, run_id: Uuid, prints: &[i32]) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE training_runs SET log_prints = $2 WHERE run_id = $1 AND log_prints IS NULL",
    )
    .bind(run_id)
    .bind(prints)
    .execute(db)
    .await?;
    Ok(())
}

fn unwrapPayload(mut entry: TrainingTurnInput) -> TrainingTurnInput {
    if let Some(payload) = entry.payload.get_mut("payload") {
        entry.payload = payload.take();
    }
    entry
}

async fn readJson(r2: &R2Client, key: &str) -> anyhow::Result<Option<Value>> {
    let Some(packed) = r2.getObject(r2.runsBucket(), key).await? else {
        return Ok(None);
    };
    let mut text = Vec::new();
    if packed.starts_with(&[0x1f, 0x8b]) {
        GzDecoder::new(packed.as_slice()).read_to_end(&mut text)?;
    } else {
        text = packed;
    }
    Ok(Some(serde_json::from_slice(&text)?))
}
