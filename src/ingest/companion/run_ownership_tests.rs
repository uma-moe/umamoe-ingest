use super::{fetchExistingRunState, ingestRaceReplay, ingestTrainingRun, ingestTrainingRunTurns};
use crate::r2::{R2Client, R2Config};
use crate::types::companion::TrainingRunIngestRequest;
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use uuid::Uuid;

fn request(run_id: Uuid, status: &str, fans: i64) -> TrainingRunIngestRequest {
    serde_json::from_value(json!({
        "run_id": run_id, "scenario_id": 5, "run_mode": "independent",
        "status": status, "summary_metrics": {"fans": fans}
    }))
    .unwrap()
}

async fn openDb() -> anyhow::Result<PgPool> {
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
        "CREATE TEMP TABLE linked_accounts(account_id text, user_id uuid, verification_status text);
         CREATE TEMP TABLE companion_sync_prefs(
             account_id text, sync_training_runs boolean, sync_replays boolean
         );
         CREATE TEMP TABLE training_runs (
             run_id uuid PRIMARY KEY, account_id varchar, trained_chara_id bigint, card_id int,
             scenario_id int, region varchar, run_mode varchar, status varchar,
             has_turn_log boolean, turn_count int, last_turn int, saved_turns smallint[] NOT NULL DEFAULT '{}',
             r2_key text, r2_prefix text, r2_turns_prefix text, r2_size_bytes bigint,
             rank_score bigint, luck_score double precision, final_stats jsonb, deck jsonb,
             deck_card_ids int[], deck_limit_breaks smallint[],
             speed int, stamina int, power int, guts int, wit int, total_stats int,
             blue_stars smallint, pink_stars smallint, talent_level smallint, final_skill_ids int[],
             parents jsonb, sparks jsonb, summary_metrics jsonb, compaction_due timestamptz,
             r2_log_key text,
             visibility varchar, share_scope varchar, redact_trainer boolean,
             rollup_counted boolean, started_at timestamptz, completed_at timestamptz,
             updated_at timestamptz, signed boolean NOT NULL DEFAULT FALSE
         );
         CREATE TEMP TABLE race_replays (
             replay_id uuid PRIMARY KEY, account_id varchar, race_kind varchar, race_id bigint,
             cm_id int, round_no smallint, race_num smallint, room_id bigint, course_id int,
             random_seed int, setup_json jsonb, sim_status varchar, r2_key text,
             r2_size_bytes bigint, summary jsonb, visibility varchar, redact_trainer boolean,
             recorded_at timestamptz, signed boolean NOT NULL DEFAULT FALSE
         );",
    )
    .execute(&db)
    .await?;
    Ok(db)
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn aProfileUploadCannotChangeTheFans() -> anyhow::Result<()> {
    let db = openDb().await?;
    sqlx::raw_sql(
        "ALTER TABLE companion_sync_prefs ADD COLUMN sync_profile_live boolean;
         CREATE TEMP TABLE trainer (
             account_id varchar PRIMARY KEY, name varchar, comment text, follower_num int,
             own_follow_num int, fans bigint, rank_score bigint, team_class int,
             best_team_class int, team_evaluation_point bigint, leader_chara_dress_id int,
             enable_circle_scout int, last_updated timestamp
         );
         INSERT INTO trainer (account_id, name, fans, last_updated)
         VALUES ('known', 'Old', 1000, '2026-12-01');",
    )
    .execute(&db)
    .await?;
    let owner = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO linked_accounts VALUES ('known', $1, 'verified'), ('new', $1, 'verified')",
    )
    .bind(owner)
    .execute(&db)
    .await?;

    for account_id in ["known", "new"] {
        let upload = json!({
            "name": "Lars", "fans": 9000, "follower_num": 1, "own_follow_num": 2, "rank_score": 3,
            "team_class": 4, "best_team_class": 5, "team_evaluation_point": 6,
            "leader_chara_dress_id": 7, "enable_circle_scout": 8
        });
        super::ingestProfile(
            &db,
            owner,
            Some(account_id),
            serde_json::from_value(upload)?,
        )
        .await?;
    }
    let stored: Value = sqlx::query_scalar(
        "SELECT jsonb_agg(jsonb_build_array(
             account_id, name, fans, follower_num, own_follow_num, rank_score, team_class,
             best_team_class, team_evaluation_point, leader_chara_dress_id, enable_circle_scout,
             last_updated = '2026-12-01'
         ) ORDER BY account_id) FROM trainer",
    )
    .fetch_one(&db)
    .await?;
    assert_eq!(
        stored,
        json!([
            ["known", "Lars", 1000, 1, 2, 3, 4, 5, 6, 7, 8, true],
            ["new", "Lars", null, 1, 2, 3, 4, 5, 6, 7, 8, false]
        ])
    );
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn anotherAccountCannotOverwriteARun() -> anyhow::Result<()> {
    let db = openDb().await?;
    let owner = Uuid::new_v4();
    let stranger = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO linked_accounts VALUES ('owner', $1, 'verified'), ('stranger', $2, 'verified')",
    )
    .bind(owner)
    .bind(stranger)
    .execute(&db)
    .await?;

    let run_id = Uuid::new_v4();
    let state = || {
        sqlx::query_scalar::<_, Value>(
            "SELECT jsonb_agg(jsonb_build_array(account_id, status, summary_metrics)) FROM training_runs",
        )
        .fetch_one(&db)
    };

    ingestTrainingRun(&db, None, owner, None, request(run_id, "in_progress", 1000)).await?;
    let rejected =
        ingestTrainingRun(&db, None, stranger, None, request(run_id, "abandoned", 666)).await;

    assert!(rejected
        .unwrap_err()
        .to_string()
        .contains("run_id already exists for another account"));
    assert_eq!(
        state().await?,
        json!([["owner", "in_progress", {"fans": 1000}]])
    );
    assert!(fetchExistingRunState(&db, "stranger", run_id)
        .await
        .is_err());
    assert!(fetchExistingRunState(&db, "stranger", Uuid::new_v4())
        .await?
        .is_none());

    ingestTrainingRun(&db, None, owner, None, request(run_id, "abandoned", 2000)).await?;
    assert_eq!(
        state().await?,
        json!([["owner", "abandoned", {"fans": 2000}]])
    );

    sqlx::query("UPDATE training_runs SET status = 'completed'")
        .execute(&db)
        .await?;
    ingestTrainingRun(&db, None, owner, None, request(run_id, "abandoned", 3000)).await?;
    assert_eq!(
        state().await?,
        json!([["owner", "completed", {"fans": 2000}]])
    );

    Ok(())
}

/// Storage that takes everything.
async fn openStorage() -> anyhow::Result<R2Client> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = listener.local_addr()?.to_string();
    tokio::spawn(
        async move { axum::serve(listener, axum::Router::new().fallback(|| async {})).await },
    );
    Ok(R2Client::forTests(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "key".into(),
        secret_access_key: "secret".into(),
        runs_bucket: "runs".into(),
        replays_bucket: "replays".into(),
        crashes_bucket: "crashes".into(),
    }))
}

/// The backend removes unsigned runs after a while, so the mark has to be stored with the record.
#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn onlyRecordsWithoutAnyUnsignedUploadAreSigned() -> anyhow::Result<()> {
    let (db, storage) = (openDb().await?, openStorage().await?);
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('owner', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;
    let isSigned = |table: &'static str, key: &'static str, id: Uuid| {
        let query = format!("SELECT signed FROM {table} WHERE {key} = $1");
        let db = &db;
        async move {
            sqlx::query_scalar::<_, bool>(&query)
                .bind(id)
                .fetch_one(db)
                .await
        }
    };

    for (uploads, expected) in [
        (vec![true], true),
        (vec![false], false),
        (vec![true, true], true),
        (vec![false, true], false),
        (vec![true, false, true], false),
    ] {
        let (run_id, turns_id) = (Uuid::new_v4(), Uuid::new_v4());
        for (turn, &is_signed) in uploads.iter().enumerate() {
            let mut run = request(run_id, "in_progress", 1000);
            run.is_signed = is_signed;
            ingestTrainingRun(&db, None, user, None, run).await?;

            let mut turns: crate::types::companion::TrainingRunTurnsIngestRequest =
                serde_json::from_value(json!({
                    "run_id": turns_id, "scenario_id": 5, "turn": turn + 1, "payload": {"events": []}
                }))?;
            turns.is_signed = is_signed;
            ingestTrainingRunTurns(&db, Some(&storage), user, None, turns).await?;
        }
        for id in [run_id, turns_id] {
            let signed = isSigned("training_runs", "run_id", id).await?;
            assert_eq!(signed, expected, "{uploads:?}");
        }
    }

    // A stored race never changes, so its first upload decides.
    for first in [true, false] {
        let replay_id = Uuid::new_v4();
        for is_signed in [first, !first] {
            let mut replay: crate::types::companion::RaceReplayIngestRequest =
                serde_json::from_value(json!({"replay_id": replay_id, "replay_payload": {}}))?;
            replay.is_signed = is_signed;
            ingestRaceReplay(&db, None, None, user, None, replay).await?;
        }
        assert_eq!(
            isSigned("race_replays", "replay_id", replay_id).await?,
            first
        );
    }
    Ok(())
}

#[test]
fn nobodyCanClaimASignature() {
    let run: TrainingRunIngestRequest = serde_json::from_value(json!({
        "run_id": Uuid::new_v4(), "scenario_id": 5, "run_mode": "manual",
        "is_signed": true, "signed": true
    }))
    .unwrap();
    assert!(!run.is_signed);
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn completedRunWritesOnlyRegionRollup() -> anyhow::Result<()> {
    let db = openDb().await?;
    sqlx::raw_sql(
        "CREATE TEMP TABLE trainer_run_region_rollup (
             account_id varchar, region varchar, scenario_id int, run_mode varchar,
             run_count bigint, best_rank_score bigint, rank_score_sum bigint,
             total_sparks_3star bigint, luck_score_sum double precision, luck_score_count bigint,
             blue_3star_count bigint, blue_recorded_count bigint,
             pink_3star_count bigint, pink_recorded_count bigint,
             last_run_at timestamptz, updated_at timestamptz,
             PRIMARY KEY (account_id, region, scenario_id, run_mode)
         );",
    )
    .execute(&db)
    .await?;

    let owner = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('owner', $1, 'verified')")
        .bind(owner)
        .execute(&db)
        .await?;

    let run_id = Uuid::new_v4();
    let mut run = request(run_id, "completed", 1500);
    run.rank_score = Some(21000);
    ingestTrainingRun(&db, None, owner, None, run).await?;

    let rollup: Value = sqlx::query_scalar(
        "SELECT jsonb_build_array(account_id, region, scenario_id, run_mode, run_count, best_rank_score)
         FROM trainer_run_region_rollup",
    )
    .fetch_one(&db)
    .await?;
    assert_eq!(
        rollup,
        json!(["owner", "global", 5, "independent", 1, 21000])
    );
    Ok(())
}

/// Storage that keeps what it is given.
async fn openRealStorage() -> anyhow::Result<(std::sync::Arc<R2Client>, std::sync::Arc<Files>)> {
    use axum::{body::Bytes, extract::State, http::StatusCode, response::IntoResponse};

    let files = std::sync::Arc::new(Files::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = listener.local_addr()?.to_string();
    let app = axum::Router::new()
        .fallback(
            |State(files): State<std::sync::Arc<Files>>,
             method: axum::http::Method,
             uri: axum::http::Uri,
             body: Bytes| async move {
                let (mut files, key) = (files.lock().unwrap(), uri.path().to_string());
                match method.as_str() {
                    "PUT" => files
                        .insert(key, body.to_vec())
                        .map_or(StatusCode::OK, |_| StatusCode::OK)
                        .into_response(),
                    "DELETE" => files
                        .remove(&key)
                        .map_or(StatusCode::NO_CONTENT, |_| StatusCode::NO_CONTENT)
                        .into_response(),
                    _ => files.get(&key).cloned().map_or(
                        StatusCode::NOT_FOUND.into_response(),
                        IntoResponse::into_response,
                    ),
                }
            },
        )
        .with_state(files.clone());
    tokio::spawn(async move { axum::serve(listener, app).await });
    let client = R2Client::forTests(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "key".into(),
        secret_access_key: "secret".into(),
        runs_bucket: "runs".into(),
        replays_bucket: "replays".into(),
        crashes_bucket: "crashes".into(),
    });
    Ok((std::sync::Arc::new(client), files))
}

type Files = std::sync::Mutex<std::collections::BTreeMap<String, Vec<u8>>>;

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn aFinishedCareerBecomesOneFile() -> anyhow::Result<()> {
    use crate::ingest::run_log::mergeRound;
    use std::io::Read;

    let (db, (storage, files)) = (openDb().await?, openRealStorage().await?);
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('owner', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let run_id = Uuid::new_v4();
    let upload = |turn: i32| {
        let (db, storage) = (db.clone(), storage.clone());
        async move {
            let turns = serde_json::from_value(json!({
                "run_id": run_id, "scenario_id": 5, "turn": turn, "payload": {"events": [turn]}
            }))?;
            ingestTrainingRunTurns(&db, Some(&storage), user, None, turns).await?;
            anyhow::Ok(())
        }
    };
    let merged = || {
        let files = files.lock().unwrap();
        let (_, packed) = files
            .iter()
            .find(|(key, _)| key.ends_with("/log.json.gz"))?;
        let mut text = String::new();
        flate2::read::GzDecoder::new(packed.as_slice())
            .read_to_string(&mut text)
            .ok()?;
        let log: Value = serde_json::from_str(&text).ok()?;
        let turns = log["turns"].as_array()?;
        let turns: Vec<i64> = turns
            .iter()
            .filter_map(|turn| turn["turn"].as_i64())
            .collect();
        assert_eq!(log["turn_count"], turns.len());
        Some(turns)
    };
    let due = || {
        sqlx::query_as::<_, (bool, bool)>(
            "SELECT compaction_due IS NOT NULL, r2_log_key IS NOT NULL FROM training_runs",
        )
        .fetch_one(&db)
    };

    for turn in [2, 1, 10] {
        upload(turn).await?;
    }
    assert_eq!(
        mergeRound(&db, &storage).await?,
        0,
        "it is still being played"
    );

    sqlx::query("UPDATE training_runs SET rollup_counted = TRUE")
        .execute(&db)
        .await?;
    let mut run = request(run_id, "completed", 1000);
    run.run_mode = serde_json::from_value(json!("manual"))?;
    ingestTrainingRun(&db, Some(&storage), user, None, run).await?;
    assert_eq!(due().await?, (true, false));
    assert_eq!(mergeRound(&db, &storage).await?, 1);
    assert_eq!(merged(), Some(vec![1, 2, 10]));
    assert_eq!(due().await?, (false, true));
    assert_eq!(mergeRound(&db, &storage).await?, 0);

    upload(5).await?;
    assert_eq!(
        due().await?,
        (true, true),
        "the old file serves until the new one is there"
    );
    mergeRound(&db, &storage).await?;
    assert_eq!(merged(), Some(vec![1, 2, 5, 10]));
    assert_eq!(due().await?, (false, true));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn localArchiveUpgradesInProgressAndAbandonedRuns() -> anyhow::Result<()> {
    let (db, storage) = (openDb().await?, openStorage().await?);
    sqlx::raw_sql(
        "ALTER TABLE training_runs
             ADD COLUMN created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
             ADD COLUMN log_check jsonb,
             ADD COLUMN log_verdict text,
             ADD COLUMN log_findings text[],
             ADD COLUMN log_prints int[];
         CREATE TEMP TABLE trainer_run_region_rollup (
             account_id varchar, region varchar, scenario_id int, run_mode varchar,
             run_count bigint, best_rank_score bigint, rank_score_sum bigint,
             total_sparks_3star bigint, luck_score_sum double precision, luck_score_count bigint,
             blue_3star_count bigint, blue_recorded_count bigint,
             pink_3star_count bigint, pink_recorded_count bigint,
             last_run_at timestamptz, updated_at timestamptz,
             PRIMARY KEY (account_id, region, scenario_id, run_mode)
         );",
    )
    .execute(&db)
    .await?;

    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('owner', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let turn_payload = |turn: i32, speed: i32, with_event: bool| {
        let chara = json!({
            "speed": speed, "stamina": 120, "power": 120, "guts": 120, "wiz": 120,
            "max_speed": 1400, "max_stamina": 1400, "max_power": 1400, "max_guts": 1400,
            "max_wiz": 1400, "fans": 1, "skill_point": 100,
            "skill_array": [{"skill_id": 100061, "level": 2}]
        });
        let events = if with_event {
            json!([{"data": {"chara_info": chara}}])
        } else {
            json!([])
        };
        json!({
            "turn": turn,
            "payload": {
                "schema": "cygames.single_mode.turn.v1",
                "home": {
                    "single_mode_load_common": {
                        "chara_info": chara,
                        "home_info": {
                            "command_info_array": [{
                                "command_id": 101,
                                "params_inc_dec_info_array": [{"target_type": 1, "value": 20}],
                                "training_partner_array": [1, 2]
                            }]
                        }
                    }
                },
                "events": events
            }
        })
    };

    for initial_status in ["in_progress", "abandoned"] {
        let run_id = Uuid::new_v4();
        let mut initial: crate::types::companion::TrainingRunTurnsIngestRequest =
            serde_json::from_value(json!({
                "run_id": run_id,
                "scenario_id": 5,
                "card_id": 100601,
                "deck": [30025, 30028],
                "turn": 1,
                "payload": turn_payload(1, 150, false)["payload"]
            }))?;
        initial.is_signed = true;
        ingestTrainingRunTurns(&db, Some(&storage), user, None, initial).await?;
        if initial_status == "abandoned" {
            sqlx::query("UPDATE training_runs SET status = 'abandoned' WHERE run_id = $1")
                .bind(run_id)
                .execute(&db)
                .await?;
        }

        let mut archive: TrainingRunIngestRequest = serde_json::from_value(json!({
            "run_id": run_id,
            "scenario_id": 5,
            "card_id": 100601,
            "run_mode": "manual",
            "status": "completed",
            "rank_score": 1000,
            "final_stats": {"speed": 170, "stamina": 120, "power": 120, "guts": 120, "wit": 120},
            "deck": [30025, 30028],
            "summary_metrics": {"fans": 500},
            "source": "local_archive",
            "turn_log": {
                "turns": [
                    turn_payload(1, 150, false),
                    turn_payload(2, 170, true)
                ]
            }
        }))?;
        archive.is_signed = true;
        ingestTrainingRun(&db, Some(&storage), user, None, archive).await?;

        let row: Value = sqlx::query_scalar(
            "SELECT jsonb_build_object(
                 'status', status,
                 'signed', signed,
                 'turn_count', turn_count,
                 'rank_score', rank_score,
                 'import_source', summary_metrics->>'import_source',
                 'fans', summary_metrics->'fans',
                 'has_compaction', compaction_due IS NOT NULL,
                 'log_verdict', log_verdict,
                 'log_findings', log_findings
             ) FROM training_runs WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_one(&db)
        .await?;
        assert_eq!(row["status"], "completed", "{initial_status}");
        assert_eq!(row["signed"], true, "{initial_status}");
        assert_eq!(row["turn_count"], 2, "{initial_status}");
        assert_eq!(row["rank_score"], 1000, "{initial_status}");
        assert_eq!(row["import_source"], "local_archive", "{initial_status}");
        assert_eq!(row["fans"], 500, "{initial_status}");
        assert_eq!(row["has_compaction"], true, "{initial_status}");
        assert_eq!(row["log_verdict"], "passed", "{initial_status}");
        assert_eq!(row["log_findings"], json!([]), "{initial_status}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn replayIngestUsesWorkDirAndRaceSetupsWithR2Fallback() -> anyhow::Result<()> {
    use crate::ingest::replay_setup::unpackSetup;
    use crate::types::workdir::WORK_DIR_SENTINEL;
    use crate::workdir::WorkDir;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    let db = openDb().await?;
    sqlx::raw_sql(
        "CREATE TEMP TABLE race_dictionaries (
             dictionary_id smallint PRIMARY KEY,
             data bytea NOT NULL,
             created_at timestamptz NOT NULL DEFAULT NOW()
         );
         CREATE TEMP TABLE race_setups (
             replay_id uuid PRIMARY KEY,
             format smallint NOT NULL,
             dictionary_id smallint REFERENCES race_dictionaries (dictionary_id),
             setup bytea NOT NULL
         );",
    )
    .execute(&db)
    .await?;

    type CapturedPut = (String, Option<String>, Option<String>);
    let captured_puts: Arc<Mutex<Vec<CapturedPut>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured_puts);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = listener.local_addr()?.to_string();
    tokio::spawn(async move {
        let app = axum::Router::new().fallback(
            move |method: axum::http::Method,
                  uri: axum::http::Uri,
                  headers: axum::http::HeaderMap| {
                let captured = Arc::clone(&captured_clone);
                async move {
                    if method == axum::http::Method::PUT {
                        let ct = headers
                            .get(axum::http::header::CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let ce = headers
                            .get(axum::http::header::CONTENT_ENCODING)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        captured
                            .lock()
                            .unwrap()
                            .push((uri.path().to_string(), ct, ce));
                    }
                    axum::http::StatusCode::OK
                }
            },
        );
        axum::serve(listener, app).await
    });
    let r2 = R2Client::forTests(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "key".into(),
        secret_access_key: "secret".into(),
        runs_bucket: "runs".into(),
        replays_bucket: "replays".into(),
        crashes_bucket: "crashes".into(),
    });

    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('123456789', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let root = std::env::temp_dir().join(format!("umamoe-ingest-replay-test-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&root)?;
    std::fs::File::create(root.join(WORK_DIR_SENTINEL))?;
    let work_dir = WorkDir::new(
        Some(root.clone()),
        Duration::from_secs(2),
        Duration::from_secs(30),
    );

    let replay_id = Uuid::new_v4();
    let req: crate::types::companion::RaceReplayIngestRequest = serde_json::from_value(json!({
        "replay_id": replay_id,
        "race_kind": "cm",
        "cm_id": 24,
        "replay_payload": {
            "room_info": { "room_id": 1001, "random_seed": 42, "race_scenario": "fake_scenario" },
            "race_horse_data_array": [{ "frame_order": 1, "card_id": 100101, "unknown_runner_tag": "x" }]
        }
    }))?;
    let resp = ingestRaceReplay(
        &db,
        Some(&r2),
        Some(&work_dir),
        user,
        Some("123456789"),
        req,
    )
    .await?;
    let key = resp.r2_key.as_deref().unwrap();
    assert!(key.ends_with(".json.zst"));
    assert!(captured_puts.lock().unwrap().is_empty());
    assert!(work_dir.readBytes("replays", key).await?.is_some());

    let (format, dict_id, packed): (i16, Option<i16>, Vec<u8>) =
        sqlx::query_as("SELECT format, dictionary_id, setup FROM race_setups WHERE replay_id = $1")
            .bind(replay_id)
            .fetch_one(&db)
            .await?;
    let setup_json: Value =
        sqlx::query_scalar("SELECT setup_json FROM race_replays WHERE replay_id = $1")
            .bind(replay_id)
            .fetch_one(&db)
            .await?;
    assert_eq!(dict_id, None);
    assert_eq!(unpackSetup(format, &packed, None)?, setup_json);

    let disabled_resp = ingestRaceReplay(
        &db,
        Some(&r2),
        None,
        user,
        Some("123456789"),
        serde_json::from_value(json!({
            "replay_id": Uuid::new_v4(),
            "race_kind": "cm",
            "replay_payload": {
                "room_info": { "room_id": 1002, "random_seed": 43, "race_scenario": "fake" },
                "race_horse_data_array": []
            }
        }))?,
    )
    .await?;
    assert!(disabled_resp
        .r2_key
        .as_deref()
        .unwrap()
        .ends_with(".json.gz"));
    {
        let puts = captured_puts.lock().unwrap();
        assert_eq!(puts.len(), 1);
        assert_eq!(puts[0].1.as_deref(), Some("application/json"));
        assert_eq!(puts[0].2.as_deref(), Some("gzip"));
    }

    std::fs::remove_file(root.join(WORK_DIR_SENTINEL))?;
    let fallback_resp = ingestRaceReplay(
        &db,
        Some(&r2),
        Some(&work_dir),
        user,
        Some("123456789"),
        serde_json::from_value(json!({
            "replay_id": Uuid::new_v4(),
            "race_kind": "cm",
            "replay_payload": {
                "room_info": { "room_id": 1003, "random_seed": 44, "race_scenario": "fake" },
                "race_horse_data_array": []
            }
        }))?,
    )
    .await?;
    assert!(fallback_resp
        .r2_key
        .as_deref()
        .unwrap()
        .ends_with(".json.zst"));
    {
        let puts = captured_puts.lock().unwrap();
        assert_eq!(puts.len(), 2);
        assert_eq!(puts[1].1.as_deref(), Some("application/zstd"));
        assert_eq!(puts[1].2.as_deref(), None);
    }

    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}
