use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, Utc};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use super::RunResult;
use crate::{
    ingest::companion::{
        extractTurnItemsFromTurnLog, runFolderPrefix, runJsonlKey, runLogZstKey,
        runPackingJsonlKey, runTurnKey, runTurnsPrefix,
    },
    r2::{decompressBytes, R2Client},
    types::companion::{RunMode, TrainingTurnInput},
    workdir::{parseJsonlBytes, WorkDir},
};

#[derive(Debug, sqlx::FromRow)]
pub struct StoredRun {
    pub run_id: Uuid,
    pub scenario_id: i32,
    account_id: String,
    run_mode: String,
    card_id: Option<i32>,
    rank_score: Option<i32>,
    deck_card_ids: Vec<i32>,
    stats: Option<Vec<i32>>,
    saved_turns: Vec<i16>,
    last_turn: Option<i16>,
    file_format: i16,
    file_month: Option<NaiveDate>,
}

impl StoredRun {
    pub fn result(&self) -> RunResult {
        RunResult {
            stats: self.stats.clone().and_then(|stats| stats.try_into().ok()),
            rating: self.rank_score.map(i64::from),
            card_id: self.card_id,
            deck: self.deck_card_ids.clone(),
        }
    }

    fn folderPrefix(&self) -> Option<String> {
        let month = self.file_month?;
        let mode = if self.run_mode == "independent" {
            RunMode::Independent
        } else {
            RunMode::Manual
        };
        Some(runFolderPrefix(
            &self.account_id,
            mode,
            &month.format("%Y-%m").to_string(),
            self.run_id,
        ))
    }
}

pub async fn newestRuns(db: &PgPool, count: i64) -> Result<Vec<StoredRun>, sqlx::Error> {
    sqlx::query_as(
        "SELECT c.run_id, c.scenario_id, c.account_id, c.run_mode, c.card_id, c.rank_score, \
                c.deck_card_ids, COALESCE(cc.saved_turns, '{}') AS saved_turns, c.last_turn, \
                c.file_format, c.file_month, \
                CASE WHEN c.speed IS NOT NULL AND c.stamina IS NOT NULL AND c.power IS NOT NULL \
                          AND c.guts IS NOT NULL AND c.wit IS NOT NULL \
                     THEN ARRAY[c.speed, c.stamina, c.power, c.guts, c.wit]::int[] END AS stats \
         FROM careers c \
         LEFT JOIN career_checks cc ON cc.run_id = c.run_id \
         WHERE c.run_mode = 'manual' AND c.status = 'completed' AND c.has_turn_log \
         ORDER BY c.created_at DESC \
         LIMIT $1",
    )
    .bind(count)
    .fetch_all(db)
    .await
}

pub async fn readTurns(
    r2: &R2Client,
    work_dir: Option<&WorkDir>,
    run: &StoredRun,
) -> anyhow::Result<Vec<TrainingTurnInput>> {
    let mut by_turn: BTreeMap<i32, (Option<DateTime<Utc>>, usize, TrainingTurnInput)> =
        BTreeMap::new();
    let mut has_r2_log = false;
    let prefix = run.folderPrefix();

    if let Some(prefix) = prefix.as_deref() {
        let log_key = if run.file_format == 1 {
            Some(runLogZstKey(prefix))
        } else {
            None
        };
        if let Some(key) = log_key {
            if let Some(log) = readJson(r2, &key).await? {
                has_r2_log = true;
                let turns_val = log
                    .get("turns")
                    .or_else(|| log.get("turn_log"))
                    .unwrap_or(&log);
                for entry in extractTurnItemsFromTurnLog(turns_val) {
                    insertTurn(&mut by_turn, 0, unwrapPayload(entry));
                }
            }
        }

        if !has_r2_log {
            let legacy_gz = format!("{prefix}/log.json.gz");
            if let Some(log) = readJson(r2, &legacy_gz).await? {
                has_r2_log = true;
                let turns_val = log
                    .get("turns")
                    .or_else(|| log.get("turn_log"))
                    .unwrap_or(&log);
                for entry in extractTurnItemsFromTurnLog(turns_val) {
                    insertTurn(&mut by_turn, 0, unwrapPayload(entry));
                }
            }
        }

        if !has_r2_log {
            let turns_prefix = runTurnsPrefix(prefix);
            let saved: Vec<i32> = if run.saved_turns.is_empty() {
                (1..=i32::from(run.last_turn.unwrap_or(0))).collect()
            } else {
                run.saved_turns
                    .iter()
                    .map(|&turn| i32::from(turn))
                    .collect()
            };
            for turn in saved {
                if let Some(document) = readJson(r2, &runTurnKey(&turns_prefix, turn)).await? {
                    for entry in extractTurnItemsFromTurnLog(&Value::Array(vec![document])) {
                        insertTurn(&mut by_turn, 1, unwrapPayload(entry));
                    }
                }
            }
        }

        if let Some(wd) = work_dir.filter(|w| w.isConfigured()) {
            for (rank, key) in [
                (2usize, runPackingJsonlKey(prefix)),
                (3usize, runJsonlKey(prefix)),
            ] {
                if let Some(raw) = wd.readBytes("runs", &key).await? {
                    for line in parseJsonlBytes(&raw) {
                        let Some(td) = line.get("turn_doc") else {
                            continue;
                        };
                        for entry in extractTurnItemsFromTurnLog(&Value::Array(vec![td.clone()])) {
                            insertTurn(&mut by_turn, rank, unwrapPayload(entry));
                        }
                    }
                }
            }
        }
    }

    Ok(by_turn.into_values().map(|(_, _, entry)| entry).collect())
}

pub async fn rememberPrints(db: &PgPool, run_id: Uuid, prints: &[i32]) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE career_checks SET log_prints = $2 WHERE run_id = $1 AND log_prints IS NULL",
    )
    .bind(run_id)
    .bind(prints)
    .execute(db)
    .await?;
    Ok(())
}

fn insertTurn(
    by_turn: &mut BTreeMap<i32, (Option<DateTime<Utc>>, usize, TrainingTurnInput)>,
    rank: usize,
    entry: TrainingTurnInput,
) {
    let captured_at = entry.captured_at;
    let replace = match by_turn.get(&entry.turn) {
        None => true,
        Some((prev_ts, prev_rank, _)) => (captured_at, rank) >= (*prev_ts, *prev_rank),
    };
    if replace {
        by_turn.insert(entry.turn, (captured_at, rank, entry));
    }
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
    let text = decompressBytes(&packed)?;
    Ok(Some(serde_json::from_slice(&text)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::r2::{gzipBytes, zstdBytes};
    use crate::types::r2::R2Config;
    use crate::types::workdir::WORK_DIR_SENTINEL;
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    async fn mockR2(objects: HashMap<String, Vec<u8>>) -> R2Client {
        let store = Arc::new(Mutex::new(objects));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = listener.local_addr().unwrap().to_string();
        let app = axum::Router::new().fallback(move |uri: axum::http::Uri| {
            let store = Arc::clone(&store);
            async move {
                let key = uri.path().trim_start_matches('/').to_string();
                match store.lock().unwrap().get(&key).cloned() {
                    Some(bytes) => (axum::http::StatusCode::OK, bytes),
                    None => (axum::http::StatusCode::NOT_FOUND, Vec::new()),
                }
            }
        });
        tokio::spawn(async move { axum::serve(listener, app).await });
        R2Client::forTests(R2Config {
            endpoint: format!("http://{host}"),
            host,
            access_key_id: "key".into(),
            secret_access_key: "secret".into(),
            runs_bucket: "runs".into(),
            replays_bucket: "replays".into(),
            shares_bucket: "shares".into(),
            crashes_bucket: "crashes".into(),
        })
    }

    #[tokio::test]
    async fn readsZstdGzipAndWorkDirJsonlMergedTurns() {
        let run_id = Uuid::new_v4();
        let prefix = format!("u/12345/runs/manual/2026-12/{run_id}");
        let zst_key = format!("{prefix}/log.json.zst");
        let gz_key = format!("{prefix}/log.json.gz");

        let zst_doc = serde_json::to_vec(&json!({
            "v": 3,
            "run_id": run_id,
            "turns": [
                { "v": 2, "turn": 1, "captured_at": "2026-12-01T00:01:00Z", "payload": { "speed": 100 } },
                { "v": 2, "turn": 2, "captured_at": "2026-12-01T00:02:00Z", "payload": { "speed": 110 } }
            ],
            "run": { "status": "completed" }
        }))
        .unwrap();
        let gz_doc = serde_json::to_vec(&json!({
            "v": 2,
            "run_id": run_id,
            "turns": [
                { "v": 2, "turn": 1, "captured_at": "2026-12-01T00:01:00Z", "payload": { "speed": 99 } }
            ]
        }))
        .unwrap();

        let mut objects = HashMap::new();
        objects.insert(format!("runs/{zst_key}"), zstdBytes(&zst_doc, 11).unwrap());
        objects.insert(format!("runs/{gz_key}"), gzipBytes(&gz_doc).unwrap());
        let r2 = mockR2(objects).await;

        let root = std::env::temp_dir().join(format!("umamoe-stored-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::File::create(root.join(WORK_DIR_SENTINEL)).unwrap();
        let work_dir = WorkDir::new(
            Some(root.clone()),
            Duration::from_secs(2),
            Duration::from_secs(30),
        );

        let line_turn2 = serde_json::to_vec(&json!({
            "turn_doc": {
                "v": 2,
                "turn": 2,
                "captured_at": "2026-12-01T00:03:00Z",
                "payload": { "speed": 120 }
            }
        }))
        .unwrap();
        let line_turn3 = serde_json::to_vec(&json!({
            "turn_doc": {
                "v": 2,
                "turn": 3,
                "captured_at": "2026-12-01T00:04:00Z",
                "payload": { "speed": 130 }
            }
        }))
        .unwrap();
        assert!(
            work_dir
                .appendJsonlLines("12345", &runJsonlKey(&prefix), &[line_turn2, line_turn3])
                .await
        );

        let run_zst = StoredRun {
            run_id,
            scenario_id: 5,
            account_id: "12345".into(),
            run_mode: "manual".into(),
            card_id: None,
            rank_score: None,
            deck_card_ids: Vec::new(),
            stats: None,
            saved_turns: vec![1, 2, 3],
            last_turn: Some(3),
            file_format: 1,
            file_month: NaiveDate::from_ymd_opt(2026, 12, 1),
        };
        let merged = readTurns(&r2, Some(&work_dir), &run_zst).await.unwrap();
        assert_eq!(merged.len(), 3);
        assert_eq!(merged[0].payload["speed"], 100);
        assert_eq!(merged[1].payload["speed"], 120);
        assert_eq!(merged[2].payload["speed"], 130);

        let run_gz = StoredRun {
            file_format: 0,
            ..run_zst
        };
        let from_gz = readTurns(&r2, None, &run_gz).await.unwrap();
        assert_eq!(from_gz.len(), 1);
        assert_eq!(from_gz[0].payload["speed"], 99);

        let _ = std::fs::remove_dir_all(&root);
    }
}
