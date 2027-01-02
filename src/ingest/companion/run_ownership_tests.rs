use super::{
    fetchExistingRunState, ingestCmResult, ingestRaceReplay, ingestTrainingRun,
    ingestTrainingRunTurns, syncTrainingRunsFromVeterans,
};
use crate::r2::{decompressBytes, R2Client, R2Config};
use crate::types::companion::{CmResultIngestRequest, TrainingRunIngestRequest};
use chrono::NaiveDate;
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
             account_id text, sync_training_runs boolean, sync_replays boolean,
             sync_cm_results boolean
         );
         CREATE TEMP TABLE careers (
             run_id uuid PRIMARY KEY,
             account_id varchar(255) NOT NULL,
             region varchar(16) NOT NULL CHECK (region IN ('global', 'jp')),
             run_mode varchar(16) NOT NULL CHECK (run_mode IN ('manual', 'independent')),
             status varchar(16) NOT NULL CHECK (status IN ('in_progress', 'completed', 'abandoned')),
             scenario_id integer NOT NULL,
             card_id integer,
             trained_chara_id bigint,
             started_at timestamptz(0),
             completed_at timestamptz(0),
             created_at timestamptz(0) NOT NULL,
             updated_at timestamptz(0) NOT NULL,
             has_turn_log boolean NOT NULL,
             turn_count smallint NOT NULL,
             last_turn smallint,
             rank_score integer,
             luck_score double precision,
             speed smallint,
             stamina smallint,
             power smallint,
             guts smallint,
             wit smallint,
             deck_card_ids integer[] NOT NULL,
             deck_limit_breaks smallint[],
             talent_level smallint,
             final_skill_ids integer[],
             fans bigint,
             races_run smallint,
             unspent_sp integer,
             blue_type varchar(16),
             blue_stars smallint,
             pink_type varchar(16),
             pink_stars smallint,
             green_stars smallint,
             white_count smallint,
             sparks_3star smallint,
             factor_ids integer[],
             factor_levels smallint[],
             extra jsonb,
             historical_log_score smallint,
             historical_log_score_runs integer,
             current_log_score smallint,
             log_score_locked_at timestamptz(0),
             signed boolean NOT NULL,
             received_at timestamptz(0),
             log_verdict varchar(16) CHECK (log_verdict IN ('passed', 'incomplete', 'failed')),
             log_findings text[],
             bot_verification varchar(16) NOT NULL CHECK (bot_verification IN ('verified', 'mismatch', 'unseen')),
             bot_checked_at timestamptz(0),
             file_format smallint NOT NULL DEFAULT 0,
             file_month date,
             file_bytes integer,
             share_id varchar(32),
             visibility varchar(16) NOT NULL CHECK (visibility IN ('private', 'unlisted', 'public')),
             share_scope varchar(16) NOT NULL CHECK (share_scope IN ('summary_only', 'full_replay')),
             redact_trainer boolean NOT NULL,
             auto_shared boolean NOT NULL,
             sharing_decided boolean NOT NULL
         );
         CREATE TEMP TABLE career_checks (
             run_id uuid PRIMARY KEY,
             saved_turns smallint[] NOT NULL DEFAULT '{}',
             pack_due timestamptz(0),
             packing_until timestamptz(0),
             rollup_counted boolean NOT NULL,
             log_check jsonb,
             log_prints integer[]
         );
         CREATE TEMP TABLE races (
             replay_id uuid PRIMARY KEY,
             account_id varchar(255) NOT NULL,
             race_kind varchar(32) NOT NULL,
             race_id bigint,
             cm_id integer,
             round_no smallint,
             race_num smallint,
             room_id bigint,
             course_id integer,
             random_seed integer,
             recorded_at timestamptz(0) NOT NULL,
             created_at timestamptz(0) NOT NULL,
             updated_at timestamptz(0) NOT NULL,
             has_overview boolean NOT NULL DEFAULT FALSE,
             overview_due timestamptz(0) NOT NULL,
             race_instance_id integer,
             distance smallint,
             runner_count smallint,
             won boolean,
             best_rank smallint,
             best_card_id integer,
             winner_card_id integer,
             margin_ms integer,
             average_finish_ms integer,
             lineup_card_ids integer[],
             lineup_ranks smallint[],
             rounds smallint,
             total_score bigint,
             own_gates smallint[],
             extra jsonb,
             sim_status varchar(16) NOT NULL,
             sim_engine_build varchar(64),
             sim_verified_at timestamptz(0),
             sim_validation jsonb,
             signed boolean NOT NULL,
             race_room bytea,
             race_print bytea,
             race_findings text[],
             race_confirmed boolean NOT NULL,
             recording_key text,
             recording_bytes bigint,
             share_id varchar(32),
             visibility varchar(16) NOT NULL CHECK (visibility IN ('private', 'unlisted', 'public')),
             redact_trainer boolean NOT NULL,
             auto_shared boolean NOT NULL,
             sharing_decided boolean NOT NULL
         );
         CREATE TEMP TABLE race_dictionaries (
             dictionary_id smallint PRIMARY KEY,
             data bytea NOT NULL,
             created_at timestamptz(0) NOT NULL DEFAULT NOW()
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
            "SELECT jsonb_agg(jsonb_build_array(account_id, status, fans)) FROM careers",
        )
        .fetch_one(&db)
    };

    ingestTrainingRun(
        &db,
        None,
        None,
        owner,
        None,
        request(run_id, "in_progress", 1000),
    )
    .await?;
    let rejected = ingestTrainingRun(
        &db,
        None,
        None,
        stranger,
        None,
        request(run_id, "abandoned", 666),
    )
    .await;

    assert!(rejected
        .unwrap_err()
        .to_string()
        .contains("run_id already exists for another account"));
    assert_eq!(state().await?, json!([["owner", "in_progress", 1000]]));
    assert!(fetchExistingRunState(&db, "stranger", run_id)
        .await
        .is_err());
    assert!(fetchExistingRunState(&db, "stranger", Uuid::new_v4())
        .await?
        .is_none());

    ingestTrainingRun(
        &db,
        None,
        None,
        owner,
        None,
        request(run_id, "abandoned", 2000),
    )
    .await?;
    assert_eq!(state().await?, json!([["owner", "abandoned", 2000]]));

    sqlx::query("UPDATE careers SET status = 'completed'")
        .execute(&db)
        .await?;
    ingestTrainingRun(
        &db,
        None,
        None,
        owner,
        None,
        request(run_id, "abandoned", 3000),
    )
    .await?;
    assert_eq!(state().await?, json!([["owner", "completed", 2000]]));

    Ok(())
}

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
        shares_bucket: "shares".into(),
        crashes_bucket: "crashes".into(),
    }))
}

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
            ingestTrainingRun(&db, None, None, user, None, run).await?;

            let mut turns: crate::types::companion::TrainingRunTurnsIngestRequest =
                serde_json::from_value(json!({
                    "run_id": turns_id, "scenario_id": 5, "turn": turn + 1, "payload": {"events": []}
                }))?;
            turns.is_signed = is_signed;
            ingestTrainingRunTurns(&db, Some(&storage), None, user, None, turns).await?;
        }
        for id in [run_id, turns_id] {
            let signed = isSigned("careers", "run_id", id).await?;
            assert_eq!(signed, expected, "{uploads:?}");
        }
    }

    for first in [true, false] {
        let replay_id = Uuid::new_v4();
        for is_signed in [first, !first] {
            let mut replay: crate::types::companion::RaceReplayIngestRequest =
                serde_json::from_value(json!({"replay_id": replay_id, "replay_payload": {}}))?;
            replay.is_signed = is_signed;
            ingestRaceReplay(&db, None, None, true, user, None, replay).await?;
        }
        assert_eq!(isSigned("races", "replay_id", replay_id).await?, first);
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
    ingestTrainingRun(&db, None, None, owner, None, run).await?;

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
        shares_bucket: "shares".into(),
        crashes_bucket: "crashes".into(),
    });
    Ok((std::sync::Arc::new(client), files))
}

type Files = std::sync::Mutex<std::collections::BTreeMap<String, Vec<u8>>>;

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn aFinishedCareerBecomesOneFile() -> anyhow::Result<()> {
    use crate::ingest::run_log::{claimDueBatch, packOne};
    use crate::workdir::WorkDir;
    use std::time::Duration;

    let (db, (storage, files)) = (openDb().await?, openRealStorage().await?);
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('owner', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let work_dir = WorkDir::new(None, Duration::from_secs(2), Duration::from_secs(30));
    let run_id = Uuid::new_v4();
    let upload = |turn: i32| {
        let (db, storage) = (db.clone(), storage.clone());
        async move {
            let turns = serde_json::from_value(json!({
                "run_id": run_id, "scenario_id": 5, "turn": turn, "payload": {"events": [turn]}
            }))?;
            ingestTrainingRunTurns(&db, Some(&storage), None, user, None, turns).await?;
            anyhow::Ok(())
        }
    };
    let makeDueNow = || {
        let db = db.clone();
        async move {
            sqlx::query(
                "UPDATE career_checks SET pack_due = date_trunc('second', NOW()) \
                 WHERE run_id = $1 AND pack_due IS NOT NULL",
            )
            .bind(run_id)
            .execute(&db)
            .await?;
            anyhow::Ok(())
        }
    };
    let runPack = || {
        let (db, storage, work_dir) = (db.clone(), storage.clone(), work_dir.clone());
        async move {
            let claimed = claimDueBatch(&db, 10).await?;
            let count = claimed.len();
            for log in claimed {
                packOne(&db, &storage, &work_dir, &log, Duration::ZERO).await?;
            }
            anyhow::Ok(count)
        }
    };
    let merged = || {
        let files = files.lock().unwrap();
        let (_, packed) = files
            .iter()
            .find(|(key, _)| key.ends_with("/log.json.zst"))?;
        let raw = decompressBytes(packed).ok()?;
        let log: Value = serde_json::from_slice(&raw).ok()?;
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
            "SELECT cc.pack_due IS NOT NULL, c.file_format = 1 \
             FROM careers c JOIN career_checks cc ON cc.run_id = c.run_id",
        )
        .fetch_one(&db)
    };

    for turn in [2, 1, 10] {
        upload(turn).await?;
    }
    makeDueNow().await?;
    assert_eq!(runPack().await?, 0);

    sqlx::query("UPDATE career_checks SET rollup_counted = TRUE")
        .execute(&db)
        .await?;
    let mut run = request(run_id, "completed", 1000);
    run.run_mode = serde_json::from_value(json!("manual"))?;
    ingestTrainingRun(&db, Some(&storage), None, user, None, run).await?;
    makeDueNow().await?;
    assert_eq!(due().await?, (true, false));
    assert_eq!(runPack().await?, 1);
    assert_eq!(merged(), Some(vec![1, 2, 10]));
    assert_eq!(due().await?, (false, true));
    assert_eq!(runPack().await?, 0);

    upload(5).await?;
    makeDueNow().await?;
    assert_eq!(due().await?, (true, true));
    assert_eq!(runPack().await?, 1);
    assert_eq!(merged(), Some(vec![1, 2, 5, 10]));
    assert_eq!(due().await?, (false, true));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn localArchiveUpgradesInProgressAndAbandonedRuns() -> anyhow::Result<()> {
    let (db, (storage, files)) = (openDb().await?, openRealStorage().await?);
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
        ingestTrainingRunTurns(&db, Some(&storage), None, user, None, initial).await?;
        if initial_status == "abandoned" {
            sqlx::query("UPDATE careers SET status = 'abandoned' WHERE run_id = $1")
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
        let resp = ingestTrainingRun(&db, Some(&storage), None, user, None, archive).await?;

        let row: Value = sqlx::query_scalar(
            "SELECT jsonb_build_object(
                 'status', c.status,
                 'signed', c.signed,
                 'turn_count', c.turn_count,
                 'rank_score', c.rank_score,
                 'fans', c.fans,
                 'has_pack_due', cc.pack_due IS NOT NULL,
                 'log_verdict', c.log_verdict,
                 'log_findings', c.log_findings
             ) FROM careers c JOIN career_checks cc ON cc.run_id = c.run_id WHERE c.run_id = $1",
        )
        .bind(run_id)
        .fetch_one(&db)
        .await?;
        assert_eq!(row["status"], "completed", "{initial_status}");
        assert_eq!(row["signed"], true, "{initial_status}");
        assert_eq!(row["turn_count"], 2, "{initial_status}");
        assert_eq!(row["rank_score"], 1000, "{initial_status}");
        assert_eq!(row["fans"], 500, "{initial_status}");
        assert_eq!(row["has_pack_due"], true, "{initial_status}");
        assert_eq!(row["log_verdict"], "passed", "{initial_status}");
        assert_eq!(row["log_findings"], json!([]), "{initial_status}");

        let meta_key = format!("/runs/{}", resp.r2_key.as_deref().unwrap());
        let packed = files.lock().unwrap().get(&meta_key).unwrap().clone();
        let meta_doc: Value = serde_json::from_slice(&decompressBytes(&packed)?)?;
        assert_eq!(
            meta_doc["summary_metrics"]["import_source"], "local_archive",
            "{initial_status}"
        );
        assert_eq!(meta_doc["summary_metrics"]["fans"], 500, "{initial_status}");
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
        shares_bucket: "shares".into(),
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
        "summary": {
            "own_gates": [1, 4, 7],
            "race_instance_id": 600027
        },
        "replay_payload": {
            "room_info": { "room_id": 1001, "random_seed": 42, "race_scenario": "fake_scenario" },
            "race_horse_data_array": [{ "frame_order": 1, "card_id": 100101, "unknown_runner_tag": "x" }]
        }
    }))?;
    let resp = ingestRaceReplay(
        &db,
        Some(&r2),
        Some(&work_dir),
        true,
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
    assert_eq!(dict_id, None);
    assert_eq!(
        unpackSetup(format, &packed, None)?,
        json!({
            "room_info": { "room_id": 1001, "random_seed": 42 },
            "race_horse_data_array": [{ "frame_order": 1, "card_id": 100101, "unknown_runner_tag": "x" }]
        })
    );

    type RaceMetaRow = (Option<Vec<i16>>, Option<Value>, Option<String>, bool, bool);
    let (own_gates, extra, recording_key, has_overview, is_neg_inf): RaceMetaRow = sqlx::query_as(
        "SELECT own_gates, extra, recording_key, has_overview, overview_due = '-infinity'::timestamptz \
         FROM races WHERE replay_id = $1",
    )
    .bind(replay_id)
    .fetch_one(&db)
    .await?;
    assert_eq!(own_gates, Some(vec![1, 4, 7]));
    assert_eq!(
        extra,
        Some(json!({
            "summary": { "race_instance_id": 600027 },
            "summary_omit": ["cm_id", "room_id", "random_seed"]
        }))
    );
    assert_eq!(recording_key.as_deref(), Some(key));
    assert!(!has_overview);
    assert!(is_neg_inf);

    let disabled_resp = ingestRaceReplay(
        &db,
        Some(&r2),
        None,
        true,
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
        true,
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

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn careerWorkDirPackingAndIndependentLogZst() -> anyhow::Result<()> {
    use crate::ingest::run_log::{claimDueBatch, packOne};
    use crate::types::workdir::WORK_DIR_SENTINEL;
    use crate::workdir::WorkDir;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{Method, StatusCode, Uri};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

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

    type Store = Arc<Mutex<HashMap<String, (Option<String>, Option<String>, Vec<u8>)>>>;
    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    let store_clone = Arc::clone(&store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = listener.local_addr()?.to_string();
    let app = axum::Router::new()
        .fallback(
            move |State(store): State<Store>,
                  method: Method,
                  uri: Uri,
                  headers: axum::http::HeaderMap,
                  body: Bytes| async move {
                let path = uri.path().trim_start_matches('/').to_string();
                match method {
                    Method::PUT => {
                        let ct = headers
                            .get(axum::http::header::CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let ce = headers
                            .get(axum::http::header::CONTENT_ENCODING)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        store.lock().unwrap().insert(path, (ct, ce, body.to_vec()));
                        (StatusCode::OK, Vec::new())
                    }
                    Method::GET => match store.lock().unwrap().get(&path).cloned() {
                        Some((_, _, bytes)) => (StatusCode::OK, bytes),
                        None => (StatusCode::NOT_FOUND, Vec::new()),
                    },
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
    let r2 = Arc::new(R2Client::forTests(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "key".into(),
        secret_access_key: "secret".into(),
        runs_bucket: "runs".into(),
        replays_bucket: "replays".into(),
        shares_bucket: "shares".into(),
        crashes_bucket: "crashes".into(),
    }));

    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('123456789', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let root = std::env::temp_dir().join(format!("umamoe-career-pack-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&root)?;
    std::fs::File::create(root.join(WORK_DIR_SENTINEL))?;
    let work_dir = WorkDir::new(
        Some(root.clone()),
        Duration::from_secs(2),
        Duration::from_secs(30),
    );

    let ind_id = Uuid::new_v4();
    let ind_resp = ingestTrainingRun(
        &db,
        Some(&r2),
        Some(&work_dir),
        user,
        Some("123456789"),
        request(ind_id, "completed", 5000),
    )
    .await?;
    let ind_key = ind_resp.r2_key.as_deref().unwrap();
    assert!(ind_key.ends_with("/log.json.zst"));
    let ind_format: i16 = sqlx::query_scalar("SELECT file_format FROM careers WHERE run_id = $1")
        .bind(ind_id)
        .fetch_one(&db)
        .await?;
    assert_eq!(ind_format, 1);
    {
        let map = store.lock().unwrap();
        let (ct, ce, bytes) = map.get(&format!("runs/{ind_key}")).unwrap();
        assert_eq!(ct.as_deref(), Some("application/zstd"));
        assert_eq!(ce.as_deref(), None);
        let parsed: Value = serde_json::from_slice(&decompressBytes(bytes)?)?;
        assert_eq!(parsed["v"], 3);
        assert_eq!(parsed["run_mode"], "independent");
        assert_eq!(parsed["turns"], json!([]));
        assert_eq!(parsed["run"]["summary_metrics"]["fans"], 5000);
    }

    let manual_id = Uuid::new_v4();
    let t1: crate::types::companion::TrainingRunTurnsIngestRequest =
        serde_json::from_value(json!({
            "run_id": manual_id,
            "scenario_id": 5,
            "turn": 1,
            "payload": { "events": [] },
            "summary_metrics": { "career_static": { "ok": true } }
        }))?;
    let t1_resp =
        ingestTrainingRunTurns(&db, Some(&r2), Some(&work_dir), user, Some("123456789"), t1)
            .await?;
    let prefix = t1_resp.r2_prefix.as_deref().unwrap();
    assert!(work_dir
        .readBytes("runs", &format!("{prefix}.jsonl"))
        .await?
        .is_some());

    let manual_finish: TrainingRunIngestRequest = serde_json::from_value(json!({
        "run_id": manual_id,
        "scenario_id": 5,
        "run_mode": "manual",
        "status": "completed",
        "summary_metrics": { "fans": 7000 }
    }))?;
    ingestTrainingRun(
        &db,
        Some(&r2),
        Some(&work_dir),
        user,
        Some("123456789"),
        manual_finish,
    )
    .await?;

    sqlx::query(
        "UPDATE career_checks SET pack_due = date_trunc('second', NOW()) WHERE run_id = $1",
    )
    .bind(manual_id)
    .execute(&db)
    .await?;
    let claimed = claimDueBatch(&db, 10).await?;
    assert_eq!(claimed.len(), 1);
    packOne(&db, &r2, &work_dir, &claimed[0], Duration::ZERO).await?;

    let (file_format, file_bytes): (i16, Option<i32>) =
        sqlx::query_as("SELECT file_format, file_bytes FROM careers WHERE run_id = $1")
            .bind(manual_id)
            .fetch_one(&db)
            .await?;
    assert_eq!(file_format, 1);
    assert!(file_bytes.unwrap_or(0) > 0);
    assert!(work_dir
        .readBytes("runs", &format!("{prefix}.packing.jsonl"))
        .await?
        .is_none());

    let packed_bytes = store
        .lock()
        .unwrap()
        .get(&format!("runs/{prefix}/log.json.zst"))
        .unwrap()
        .2
        .clone();
    let parsed_manual: Value = serde_json::from_slice(&decompressBytes(&packed_bytes)?)?;
    assert_eq!(parsed_manual["run"]["summary_metrics"]["fans"], 7000);
    assert_eq!(
        parsed_manual["run"]["summary_metrics"]["career_static"]["ok"],
        true
    );

    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn packOneClearsMicrosecondCompactionDueAndMarkPackRetryAdvances() -> anyhow::Result<()> {
    use crate::ingest::run_log::{claimDueBatch, markPackRetry, packOne};
    use crate::types::workdir::WORK_DIR_SENTINEL;
    use crate::workdir::WorkDir;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{Method, StatusCode, Uri};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    let db = openDb().await?;

    type Store = Arc<Mutex<HashMap<String, Vec<u8>>>>;
    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    let store_clone = Arc::clone(&store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = listener.local_addr()?.to_string();
    let app = axum::Router::new()
        .fallback(
            move |State(store): State<Store>, method: Method, uri: Uri, body: Bytes| async move {
                let path = uri.path().trim_start_matches('/').to_string();
                match method {
                    Method::PUT => {
                        store.lock().unwrap().insert(path, body.to_vec());
                        (StatusCode::OK, Vec::new())
                    }
                    Method::GET => match store.lock().unwrap().get(&path).cloned() {
                        Some(bytes) => (StatusCode::OK, bytes),
                        None => (StatusCode::NOT_FOUND, Vec::new()),
                    },
                    _ => (StatusCode::METHOD_NOT_ALLOWED, Vec::new()),
                }
            },
        )
        .with_state(store_clone);
    tokio::spawn(async move { axum::serve(listener, app).await });
    let r2 = Arc::new(R2Client::forTests(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "key".into(),
        secret_access_key: "secret".into(),
        runs_bucket: "runs".into(),
        replays_bucket: "replays".into(),
        shares_bucket: "shares".into(),
        crashes_bucket: "crashes".into(),
    }));

    let root = std::env::temp_dir().join(format!("umamoe-micro-due-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&root)?;
    std::fs::File::create(root.join(WORK_DIR_SENTINEL))?;
    let work_dir = WorkDir::new(
        Some(root.clone()),
        Duration::from_secs(2),
        Duration::from_secs(30),
    );

    let run_pack = Uuid::new_v4();
    let run_retry = Uuid::new_v4();
    let micro_due = chrono::DateTime::parse_from_rfc3339("2026-12-30T10:00:00.750000Z")?
        .with_timezone(&chrono::Utc);
    let prefix_pack = format!("u/123456789/runs/manual/2026-12/{run_pack}");

    let turn_line = serde_json::to_vec(&json!({
        "turn_doc": { "v": 2, "turn": 1, "captured_at": "2026-12-30T09:59:00Z", "payload": { "speed": 100 } }
    }))?;
    assert!(
        work_dir
            .appendJsonlLines("123456789", &format!("{prefix_pack}.jsonl"), &[turn_line])
            .await
    );

    for id in [run_pack, run_retry] {
        sqlx::query(
            "INSERT INTO careers (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 created_at, updated_at, has_turn_log, turn_count, last_turn,
                 deck_card_ids, signed, bot_verification, file_format, file_month,
                 visibility, share_scope, redact_trainer, auto_shared, sharing_decided
             ) VALUES (
                 $1, '123456789', 'global', 'manual', 'completed', 5,
                 NOW(), NOW(), TRUE, 1, 1,
                 '{}', FALSE, 'unseen', 0, DATE '2026-12-01',
                 'private', 'summary_only', FALSE, FALSE, FALSE
             )",
        )
        .bind(id)
        .execute(&db)
        .await?;
        sqlx::query(
            "INSERT INTO career_checks (run_id, saved_turns, pack_due, rollup_counted) \
             VALUES ($1, '{1}', $2, FALSE)",
        )
        .bind(id)
        .bind(micro_due)
        .execute(&db)
        .await?;
    }

    let claimed = claimDueBatch(&db, 10).await?;
    assert_eq!(claimed.len(), 2);

    let retry_log = claimed.iter().find(|c| c.run_id == run_retry).unwrap();
    markPackRetry(&db, run_retry, retry_log.pack_due).await?;
    type RetryDueRow = (
        Option<chrono::DateTime<chrono::Utc>>,
        Option<chrono::DateTime<chrono::Utc>>,
    );
    let (retry_pack_due, retry_packing_until): RetryDueRow =
        sqlx::query_as("SELECT pack_due, packing_until FROM career_checks WHERE run_id = $1")
            .bind(run_retry)
            .fetch_one(&db)
            .await?;
    assert!(retry_pack_due.unwrap() > micro_due);
    assert!(retry_packing_until.is_none());

    let pack_log = claimed.iter().find(|c| c.run_id == run_pack).unwrap();
    packOne(&db, &r2, &work_dir, pack_log, Duration::ZERO).await?;
    let (cleared_pack_due, packed_format): (Option<chrono::DateTime<chrono::Utc>>, i16) =
        sqlx::query_as(
            "SELECT cc.pack_due, c.file_format \
             FROM careers c JOIN career_checks cc ON cc.run_id = c.run_id \
             WHERE c.run_id = $1",
        )
        .bind(run_pack)
        .fetch_one(&db)
        .await?;
    assert!(cleared_pack_due.is_none());
    assert_eq!(packed_format, 1);

    sqlx::query("UPDATE career_checks SET log_prints = '{1, 2}' WHERE run_id = $1")
        .bind(run_pack)
        .execute(&db)
        .await?;
    let after_prints_due: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT pack_due FROM career_checks WHERE run_id = $1")
            .bind(run_pack)
            .fetch_one(&db)
            .await?;
    assert!(after_prints_due.is_none());

    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn careerRacesIngestPackMoveAndDirtyRewrite() -> anyhow::Result<()> {
    use crate::ingest::career_races::{
        decodeMultiFrameJsonlLines, packCareerRacesRound, rewriteDirtyCareerRaceFiles,
    };
    use crate::r2::zstdBytes;
    use crate::types::career_races::CareerRacePackThresholds;
    use crate::types::workdir::WORK_DIR_SENTINEL;
    use crate::workdir::WorkDir;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{HeaderMap, Method, StatusCode, Uri};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    let db = openDb().await?;
    sqlx::raw_sql(
        "CREATE TEMP TABLE career_races_waiting (
             replay_id uuid PRIMARY KEY,
             account_id varchar NOT NULL,
             run_id uuid,
             region varchar NOT NULL,
             turn smallint,
             race_id integer,
             recorded_at timestamptz NOT NULL,
             signed boolean NOT NULL,
             sim_status varchar NOT NULL DEFAULT 'pending',
             sim_engine_build varchar,
             sim_validation jsonb,
             check_due timestamptz NOT NULL DEFAULT NOW(),
             recording_key text,
             setup bytea
         );
         CREATE TEMP TABLE career_race_files (
             file_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
             file_key text NOT NULL UNIQUE,
             file_bytes bigint NOT NULL,
             race_count integer NOT NULL,
             dirty_since timestamptz,
             created_at timestamptz NOT NULL DEFAULT NOW()
         );
         CREATE TEMP TABLE career_race_sets (
             set_id uuid PRIMARY KEY,
             account_id varchar NOT NULL,
             is_career_known boolean NOT NULL,
             region varchar NOT NULL,
             recorded_at timestamptz NOT NULL,
             signed boolean NOT NULL,
             replay_ids uuid[] NOT NULL,
             turns smallint[] NOT NULL,
             race_ids integer[] NOT NULL,
             ranks smallint[] NOT NULL,
             file_id integer NOT NULL REFERENCES career_race_files (file_id),
             block_offset bigint NOT NULL,
             block_bytes integer NOT NULL,
             visibility varchar NOT NULL DEFAULT 'private',
             redact_trainer boolean NOT NULL DEFAULT FALSE,
             deleted_at timestamptz
         );",
    )
    .execute(&db)
    .await?;

    type Store = Arc<Mutex<HashMap<String, Vec<u8>>>>;
    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    let store_clone = Arc::clone(&store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = listener.local_addr()?.to_string();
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
                                if let Some((s, e)) = spec.split_once('-') {
                                    let start: usize = s.parse().unwrap_or(0);
                                    let end: usize = e.parse().unwrap_or(bytes.len());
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
    let r2 = R2Client::forTests(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "key".into(),
        secret_access_key: "secret".into(),
        runs_bucket: "runs".into(),
        replays_bucket: "replays".into(),
        shares_bucket: "shares".into(),
        crashes_bucket: "crashes".into(),
    });

    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('123456789', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let root = std::env::temp_dir().join(format!("umamoe-career-races-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&root)?;
    std::fs::File::create(root.join(WORK_DIR_SENTINEL))?;
    let work_dir = WorkDir::new(
        Some(root.clone()),
        Duration::from_secs(2),
        Duration::from_secs(30),
    );

    let run_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO careers (
             run_id, account_id, region, run_mode, status, scenario_id,
             created_at, updated_at, has_turn_log, turn_count, deck_card_ids,
             signed, bot_verification, file_format,
             visibility, share_scope, redact_trainer, auto_shared, sharing_decided
         ) VALUES (
             $1, '123456789', 'global', 'manual', 'completed', 5,
             NOW(), NOW(), FALSE, 0, '{}',
             FALSE, 'unseen', 0,
             'private', 'summary_only', FALSE, FALSE, FALSE
         )",
    )
    .bind(run_id)
    .execute(&db)
    .await?;

    let replay_1 = Uuid::new_v4();
    let req1: crate::types::companion::RaceReplayIngestRequest = serde_json::from_value(json!({
        "replay_id": replay_1,
        "race_kind": "career",
        "race_id": 910024,
        "run_id": run_id,
        "region": "global",
        "turn": 12,
        "replay_payload": {
            "race_type": 6,
            "own_gates": [3],
            "race_horse_data_array": [{ "frame_order": 3, "finish_order": 1 }],
            "race_scenario": "fake_scenario"
        }
    }))?;
    let res1 = ingestRaceReplay(
        &db,
        Some(&r2),
        Some(&work_dir),
        true,
        user,
        Some("123456789"),
        req1,
    )
    .await?;
    assert_eq!(res1.inserted, 1);
    assert!(res1.r2_key.as_deref().unwrap().contains("/career/"));

    let normal_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM races")
        .fetch_one(&db)
        .await?;
    assert_eq!(normal_count, 0);

    let setup_bytes = zstdBytes(
        &serde_json::to_vec(&json!({
            "race_type": 6,
            "own_gates": [3],
            "race_horse_data_array": [{ "frame_order": 3, "finish_order": 1 }]
        }))?,
        3,
    )?;
    sqlx::query(
        "UPDATE career_races_waiting SET sim_status = 'verified', recording_key = NULL, setup = $2 \
         WHERE replay_id = $1",
    )
    .bind(replay_1)
    .bind(&setup_bytes)
    .execute(&db)
    .await?;

    let thresholds = CareerRacePackThresholds {
        ready_batch_count: 1,
        ready_max_wait_hours: 0,
        idle_days: 7,
        frame_target_races: 400,
    };
    assert_eq!(packCareerRacesRound(&db, &r2, thresholds).await?, 1);

    let (old_file_id, old_file_key): (i32, String) =
        sqlx::query_as("SELECT file_id, file_key FROM career_race_files")
            .fetch_one(&db)
            .await?;

    let replay_2 = Uuid::new_v4();
    let req2: crate::types::companion::RaceReplayIngestRequest = serde_json::from_value(json!({
        "replay_id": replay_2,
        "race_kind": "career",
        "race_id": 910030,
        "run_id": run_id,
        "region": "global",
        "turn": 24,
        "replay_payload": {
            "race_type": 6,
            "own_gates": [3],
            "race_horse_data_array": [{ "frame_order": 3, "finish_order": 2 }],
            "race_scenario": "fake_scenario_2"
        }
    }))?;
    ingestRaceReplay(
        &db,
        Some(&r2),
        Some(&work_dir),
        true,
        user,
        Some("123456789"),
        req2,
    )
    .await?;
    sqlx::query(
        "UPDATE career_races_waiting SET sim_status = 'verified', recording_key = NULL, setup = $2 \
         WHERE replay_id = $1",
    )
    .bind(replay_2)
    .bind(&setup_bytes)
    .execute(&db)
    .await?;

    assert_eq!(packCareerRacesRound(&db, &r2, thresholds).await?, 1);
    let old_dirty: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT dirty_since FROM career_race_files WHERE file_id = $1")
            .bind(old_file_id)
            .fetch_one(&db)
            .await?;
    assert!(old_dirty.is_some());

    assert_eq!(rewriteDirtyCareerRaceFiles(&db, &r2, thresholds).await?, 1);
    assert!(!store
        .lock()
        .unwrap()
        .contains_key(&format!("replays/{old_file_key}")));

    let new_file_key: String = sqlx::query_scalar(
        "SELECT f.file_key FROM career_race_sets s JOIN career_race_files f ON f.file_id = s.file_id WHERE s.set_id = $1",
    )
    .bind(run_id)
    .fetch_one(&db)
    .await?;
    let new_bytes = store
        .lock()
        .unwrap()
        .get(&format!("replays/{new_file_key}"))
        .unwrap()
        .clone();
    assert_eq!(decodeMultiFrameJsonlLines(&new_bytes)?.len(), 2);

    let preserved_waiting = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO career_races_waiting (
             replay_id, account_id, run_id, region, turn, race_id, recorded_at, signed,
             sim_status, recording_key, setup
         ) VALUES ($1, '123456789', $2, 'global', 1, 910001, NOW(), TRUE, 'unverifiable', 'u/123456789/career/2026-12/kept.json.zst', $3)",
    )
    .bind(preserved_waiting)
    .bind(run_id)
    .bind(&setup_bytes)
    .execute(&db)
    .await?;

    sqlx::query(
        "UPDATE career_race_sets \
         SET deleted_at = NOW(), replay_ids = replay_ids || ARRAY[$2]::uuid[] \
         WHERE set_id = $1",
    )
    .bind(run_id)
    .bind(preserved_waiting)
    .execute(&db)
    .await?;
    assert_eq!(packCareerRacesRound(&db, &r2, thresholds).await?, 0);

    let replay_3 = Uuid::new_v4();
    let req3: crate::types::companion::RaceReplayIngestRequest = serde_json::from_value(json!({
        "replay_id": replay_3,
        "race_kind": "career",
        "race_id": 910040,
        "run_id": run_id,
        "region": "global",
        "turn": 30,
        "replay_payload": {
            "race_type": 6,
            "own_gates": [2],
            "ranks": [4, 1, 3],
            "race_horse_data_array": [{ "frame_order": 2 }],
            "race_scenario": "fake_scenario_3"
        }
    }))?;
    ingestRaceReplay(
        &db,
        Some(&r2),
        Some(&work_dir),
        true,
        user,
        Some("123456789"),
        req3,
    )
    .await?;
    let extracted_setup_bytes = zstdBytes(
        &serde_json::to_vec(&json!({
            "race_type": 6,
            "own_gates": [2],
            "ranks": [4, 1, 3],
            "race_horse_data_array": [{ "frame_order": 2 }]
        }))?,
        3,
    )?;
    sqlx::query(
        "UPDATE career_races_waiting SET sim_status = 'verified', recording_key = NULL, setup = $2 \
         WHERE replay_id = $1",
    )
    .bind(replay_3)
    .bind(&extracted_setup_bytes)
    .execute(&db)
    .await?;

    assert_eq!(packCareerRacesRound(&db, &r2, thresholds).await?, 1);

    type ResurrectedSetRow = (Option<chrono::DateTime<chrono::Utc>>, Vec<Uuid>, Vec<i16>);
    let (resurrected_deleted, resurrected_replays, resurrected_ranks): ResurrectedSetRow =
        sqlx::query_as(
            "SELECT deleted_at, replay_ids, ranks FROM career_race_sets WHERE set_id = $1",
        )
        .bind(run_id)
        .fetch_one(&db)
        .await?;
    assert!(resurrected_deleted.is_none());
    assert_eq!(resurrected_replays, vec![replay_3]);
    assert_eq!(resurrected_ranks, vec![1]);

    let replay_3_waiting: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM career_races_waiting WHERE replay_id = $1")
            .bind(replay_3)
            .fetch_one(&db)
            .await?;
    assert_eq!(replay_3_waiting, 0);

    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn runningCareerWithoutWorkDirWritesRunJsonGzAndPreservesParentsAndSummaryMetrics(
) -> anyhow::Result<()> {
    use crate::ingest::run_log::{claimDueBatch, packOne};
    use crate::workdir::WorkDir;
    use std::time::Duration;

    let (db, (storage, files)) = (openDb().await?, openRealStorage().await?);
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

    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('123456789', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let run_id = Uuid::new_v4();
    let t1: crate::types::companion::TrainingRunTurnsIngestRequest =
        serde_json::from_value(json!({
            "run_id": run_id,
            "scenario_id": 5,
            "card_id": 100101,
            "started_at": "2026-11-30T23:55:00Z",
            "deck": [30028, 30061],
            "summary_metrics": { "career_static": { "origin": "turn1" }, "fans": 1200 },
            "turn": 1,
            "payload": { "events": [] }
        }))?;
    let t1_resp = ingestTrainingRunTurns(&db, Some(&storage), None, user, None, t1).await?;
    let prefix = t1_resp.r2_prefix.as_deref().unwrap().to_string();
    let meta_path = format!("/runs/{prefix}/run.json.gz");

    {
        let raw = decompressBytes(files.lock().unwrap().get(&meta_path).unwrap())?;
        let doc: Value = serde_json::from_slice(&raw)?;
        assert_eq!(doc["summary_metrics"]["career_static"]["origin"], "turn1");
        assert_eq!(doc["summary_metrics"]["fans"], 1200);
        assert_eq!(doc["deck"], json!([30028, 30061]));
    }

    let t2: crate::types::companion::TrainingRunTurnsIngestRequest =
        serde_json::from_value(json!({
            "run_id": run_id,
            "scenario_id": 5,
            "final_stats": { "speed": 420 },
            "turn": 2,
            "payload": { "events": [] }
        }))?;
    ingestTrainingRunTurns(&db, Some(&storage), None, user, None, t2).await?;
    {
        let raw = decompressBytes(files.lock().unwrap().get(&meta_path).unwrap())?;
        let doc: Value = serde_json::from_slice(&raw)?;
        assert_eq!(doc["summary_metrics"]["career_static"]["origin"], "turn1");
        assert_eq!(doc["deck"], json!([30028, 30061]));
        assert_eq!(doc["final_stats"]["speed"], 420);
    }

    let in_progress_run: TrainingRunIngestRequest = serde_json::from_value(json!({
        "run_id": run_id,
        "scenario_id": 5,
        "run_mode": "manual",
        "status": "in_progress",
        "parents": [{ "card_id": 100201, "blue_stars": 3 }],
        "summary_metrics": { "fans": 5500 }
    }))?;
    ingestTrainingRun(&db, Some(&storage), None, user, None, in_progress_run).await?;
    {
        let raw = decompressBytes(files.lock().unwrap().get(&meta_path).unwrap())?;
        let doc: Value = serde_json::from_slice(&raw)?;
        assert_eq!(
            doc["parents"],
            json!([{ "card_id": 100201, "blue_stars": 3 }])
        );
        assert_eq!(doc["summary_metrics"]["career_static"]["origin"], "turn1");
        assert_eq!(doc["summary_metrics"]["fans"], 5500);
    }

    let finish: TrainingRunIngestRequest = serde_json::from_value(json!({
        "run_id": run_id,
        "scenario_id": 5,
        "run_mode": "manual",
        "status": "completed",
        "completed_at": "2026-12-01T00:10:00Z",
        "final_stats": { "speed": 1400, "stamina": 900, "power": 1100, "guts": 600, "wit": 1000 },
        "summary_metrics": { "fans": 120000, "races_run": 12, "unspent_sp": 80 }
    }))?;
    ingestTrainingRun(&db, Some(&storage), None, user, None, finish).await?;

    sqlx::query(
        "UPDATE career_checks SET pack_due = date_trunc('second', NOW()) WHERE run_id = $1",
    )
    .bind(run_id)
    .execute(&db)
    .await?;
    let work_dir = WorkDir::disabled();
    let claimed = claimDueBatch(&db, 10).await?;
    assert_eq!(claimed.len(), 1);
    packOne(&db, &storage, &work_dir, &claimed[0], Duration::ZERO).await?;

    let zst_path = format!("/runs/{prefix}/log.json.zst");
    let packed = files.lock().unwrap().get(&zst_path).unwrap().clone();
    let log_doc: Value = serde_json::from_slice(&decompressBytes(&packed)?)?;
    assert_eq!(log_doc["turn_count"], 2);
    assert_eq!(
        log_doc["run"]["parents"],
        json!([{ "card_id": 100201, "blue_stars": 3 }])
    );
    assert_eq!(
        log_doc["run"]["summary_metrics"]["career_static"]["origin"],
        "turn1"
    );
    assert_eq!(log_doc["run"]["summary_metrics"]["fans"], 120000);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn completedCareerOnConflictPreservesStatsDeckExtraFileMonthAndRollup() -> anyhow::Result<()>
{
    let (db, (storage, _)) = (openDb().await?, openRealStorage().await?);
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

    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('123456789', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let run_id = Uuid::new_v4();
    let mut t1: crate::types::companion::TrainingRunTurnsIngestRequest =
        serde_json::from_value(json!({
            "run_id": run_id,
            "scenario_id": 5,
            "card_id": 100101,
            "started_at": "2026-11-30T23:55:00Z",
            "final_stats": { "speed": 150, "wiz": 120 },
            "deck": [30028, 30061],
            "turn": 1,
            "payload": { "events": [] }
        }))?;
    t1.is_signed = true;
    ingestTrainingRunTurns(&db, Some(&storage), None, user, None, t1).await?;

    let mut finish: TrainingRunIngestRequest = serde_json::from_value(json!({
        "run_id": run_id,
        "scenario_id": 5,
        "card_id": 100101,
        "run_mode": "manual",
        "status": "completed",
        "started_at": "2026-12-01T00:05:00Z",
        "completed_at": "2026-12-01T00:10:00Z",
        "rank_score": 22000,
        "final_stats": { "speed": 1400, "stamina": 900, "power": 1100, "guts": 600, "wit": 1000 },
        "deck": [30028, 30061],
        "sparks": { "blue_stat": "speed", "blue_stars": 3, "white_3star_count": 2 },
        "summary_metrics": { "fans": 150000, "races_run": 14, "unspent_sp": 95 }
    }))?;
    finish.is_signed = true;
    ingestTrainingRun(&db, Some(&storage), None, user, None, finish).await?;

    let mut late_turn: crate::types::companion::TrainingRunTurnsIngestRequest =
        serde_json::from_value(json!({
            "run_id": run_id,
            "scenario_id": 5,
            "final_stats": { "speed": 200, "stamina": 200, "power": 200, "guts": 200, "wit": 200 },
            "deck": [30999],
            "summary_metrics": { "fans": 500, "races_run": 1, "unspent_sp": 10 },
            "turn": 2,
            "payload": { "events": [] }
        }))?;
    late_turn.is_signed = false;
    ingestTrainingRunTurns(&db, Some(&storage), None, user, None, late_turn).await?;

    let late_abandoned: TrainingRunIngestRequest = serde_json::from_value(json!({
        "run_id": run_id,
        "scenario_id": 5,
        "run_mode": "manual",
        "status": "abandoned",
        "final_stats": { "speed": 50 },
        "summary_metrics": { "fans": 1 }
    }))?;
    ingestTrainingRun(&db, Some(&storage), None, user, None, late_abandoned).await?;

    let row: Value = sqlx::query_scalar(
        "SELECT jsonb_build_object(
             'status', c.status,
             'speed', c.speed,
             'wit', c.wit,
             'deck_card_ids', c.deck_card_ids,
             'fans', c.fans,
             'races_run', c.races_run,
             'unspent_sp', c.unspent_sp,
             'extra', c.extra,
             'file_month', to_char(c.file_month, 'YYYY-MM-DD'),
             'started_at', to_char(c.started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
             'signed', c.signed,
             'turn_count', c.turn_count,
             'rollup_counted', cc.rollup_counted,
             'has_pack_due', cc.pack_due IS NOT NULL
         ) FROM careers c JOIN career_checks cc ON cc.run_id = c.run_id WHERE c.run_id = $1",
    )
    .bind(run_id)
    .fetch_one(&db)
    .await?;

    assert_eq!(row["status"], "completed");
    assert_eq!(row["speed"], 1400);
    assert_eq!(row["wit"], 1000);
    assert_eq!(row["deck_card_ids"], json!([30028, 30061]));
    assert_eq!(row["fans"], 150000);
    assert_eq!(row["races_run"], 14);
    assert_eq!(row["unspent_sp"], 95);
    assert_eq!(
        row["extra"],
        json!({
            "sparks": { "blue_stat": "speed", "blue_stars": 3, "white_3star_count": 2 }
        })
    );
    assert_eq!(row["file_month"], "2026-11-01");
    assert_eq!(row["started_at"], "2026-11-30T23:55:00Z");
    assert_eq!(row["signed"], false);
    assert_eq!(row["turn_count"], 2);
    assert_eq!(row["rollup_counted"], true);
    assert_eq!(row["has_pack_due"], true);

    let rollup_count: i64 = sqlx::query_scalar("SELECT run_count FROM trainer_run_region_rollup")
        .fetch_one(&db)
        .await?;
    assert_eq!(rollup_count, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn syncVeteransUpdatesCareersAndCmResultReadsRaces() -> anyhow::Result<()> {
    let db = openDb().await?;
    sqlx::raw_sql(
        "CREATE TEMP TABLE veteran_characters (
             account_id varchar, trained_chara_id bigint, card_id int, scenario_id int,
             rank_score bigint, talent_level int,
             skill_array jsonb NOT NULL DEFAULT '[]'::jsonb,
             support_card_list jsonb NOT NULL DEFAULT '[]'::jsonb
         );
         CREATE TEMP TABLE trainer_cm_results (
             account_id varchar NOT NULL, cm_id int NOT NULL, round_no smallint NOT NULL,
             region varchar, league varchar NOT NULL, group_id varchar,
             wins smallint NOT NULL, losses smallint NOT NULL, final_rank smallint,
             team_json jsonb NOT NULL, recorded_at timestamptz NOT NULL, updated_at timestamptz NOT NULL,
             PRIMARY KEY (account_id, cm_id, round_no)
         );
         CREATE TEMP TABLE trainer_cm_chara_stats (
             account_id varchar, cm_id int, trained_chara_id bigint, card_id int, win_count int
         );
         CREATE TEMP TABLE trainer_cm_event_summary (
             account_id varchar NOT NULL, cm_id int NOT NULL, region varchar, league varchar NOT NULL,
             rounds_count smallint NOT NULL, max_round_no smallint NOT NULL,
             total_wins int NOT NULL, total_losses int NOT NULL, final_rank smallint,
             final_played boolean NOT NULL, full_entry boolean NOT NULL,
             has_non_negative_rounds boolean NOT NULL, top_card_ids int[] NOT NULL,
             updated_at timestamptz NOT NULL,
             PRIMARY KEY (account_id, cm_id)
         );",
    )
    .execute(&db)
    .await?;

    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('123456789', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let run_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO careers (
             run_id, account_id, region, run_mode, status, scenario_id, card_id,
             trained_chara_id, created_at, updated_at, has_turn_log, turn_count,
             rank_score, deck_card_ids, signed, bot_verification, file_format, file_month,
             visibility, share_scope, redact_trainer, auto_shared, sharing_decided
         ) VALUES (
             $1, '123456789', 'global', 'independent', 'completed', 5, 100101,
             777, NOW(), NOW(), FALSE, 0,
             21000, '{30028, 30061}', TRUE, 'unseen', 1, $2,
             'private', 'summary_only', FALSE, FALSE, FALSE
         )",
    )
    .bind(run_id)
    .bind(NaiveDate::from_ymd_opt(2026, 12, 1))
    .execute(&db)
    .await?;

    sqlx::query(
        "INSERT INTO veteran_characters (
             account_id, trained_chara_id, card_id, scenario_id, rank_score,
             talent_level, skill_array, support_card_list
         ) VALUES (
             '123456789', 777, 100101, 5, 21000, 5,
             '[{\"skill_id\": 200101, \"level\": 1}]'::jsonb,
             '[{\"support_card_id\": 30028, \"limit_break_count\": 4}, {\"support_card_id\": 30061, \"limit_break_count\": 2}]'::jsonb
         )",
    )
    .execute(&db)
    .await?;

    let mut tx = db.begin().await?;
    syncTrainingRunsFromVeterans(&mut tx, "123456789", &[777]).await?;
    tx.commit().await?;

    let (talent, skills, lbs): (Option<i16>, Option<Vec<i32>>, Option<Vec<i16>>) = sqlx::query_as(
        "SELECT talent_level, final_skill_ids, deck_limit_breaks FROM careers WHERE run_id = $1",
    )
    .bind(run_id)
    .fetch_one(&db)
    .await?;
    assert_eq!(talent, Some(5));
    assert_eq!(skills, Some(vec![200101]));
    assert_eq!(lbs, Some(vec![4, 2]));

    for won in [true, true, false] {
        sqlx::query(
            "INSERT INTO races (
                 replay_id, account_id, race_kind, cm_id, round_no,
                 recorded_at, created_at, updated_at, has_overview, overview_due, won,
                 sim_status, signed, race_confirmed,
                 visibility, redact_trainer, auto_shared, sharing_decided
             ) VALUES (
                 $1, '123456789', 'cm', 24, 1,
                 NOW(), NOW(), NOW(), TRUE, '-infinity'::timestamptz, $2,
                 'verified', TRUE, FALSE,
                 'private', FALSE, FALSE, FALSE
             )",
        )
        .bind(Uuid::new_v4())
        .bind(won)
        .execute(&db)
        .await?;
    }

    let cm_req: CmResultIngestRequest = serde_json::from_value(json!({
        "cm_id": 24,
        "round_no": 1,
        "league": "graded",
        "wins": 0,
        "losses": 0,
        "is_partial": true
    }))?;
    ingestCmResult(&db, user, Some("123456789"), cm_req).await?;

    let (wins, losses): (i16, i16) = sqlx::query_as(
        "SELECT wins, losses FROM trainer_cm_results \
         WHERE account_id = '123456789' AND cm_id = 24 AND round_no = 1",
    )
    .fetch_one(&db)
    .await?;
    assert_eq!((wins, losses), (2, 1));
    Ok(())
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn transientR2GetErrorAbortsWithoutOverwritingRunJsonGz() -> anyhow::Result<()> {
    use axum::{body::Bytes, extract::State, http::StatusCode, response::IntoResponse};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    let db = openDb().await?;
    let files = Arc::new(Files::default());
    let fail_meta_get = Arc::new(AtomicBool::new(false));
    let state = (Arc::clone(&files), Arc::clone(&fail_meta_get));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = listener.local_addr()?.to_string();
    let app = axum::Router::new()
        .fallback(
            |State((files, fail_meta_get)): State<(Arc<Files>, Arc<AtomicBool>)>,
             method: axum::http::Method,
             uri: axum::http::Uri,
             body: Bytes| async move {
                let key = uri.path().to_string();
                match method.as_str() {
                    "PUT" => {
                        files.lock().unwrap().insert(key, body.to_vec());
                        StatusCode::OK.into_response()
                    }
                    "DELETE" => {
                        files.lock().unwrap().remove(&key);
                        StatusCode::NO_CONTENT.into_response()
                    }
                    _ => {
                        if fail_meta_get.load(Ordering::SeqCst) && key.ends_with("/run.json.gz") {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        files.lock().unwrap().get(&key).cloned().map_or(
                            StatusCode::NOT_FOUND.into_response(),
                            IntoResponse::into_response,
                        )
                    }
                }
            },
        )
        .with_state(state);
    tokio::spawn(async move { axum::serve(listener, app).await });
    let storage = R2Client::forTests(R2Config {
        endpoint: format!("http://{host}"),
        host,
        access_key_id: "key".into(),
        secret_access_key: "secret".into(),
        runs_bucket: "runs".into(),
        replays_bucket: "replays".into(),
        shares_bucket: "shares".into(),
        crashes_bucket: "crashes".into(),
    });

    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('123456789', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let run_id = Uuid::new_v4();
    let t1: crate::types::companion::TrainingRunTurnsIngestRequest =
        serde_json::from_value(json!({
            "run_id": run_id,
            "scenario_id": 5,
            "summary_metrics": { "career_static": { "origin": "turn1" }, "fans": 1200 },
            "turn": 1,
            "payload": { "events": [] }
        }))?;
    let resp1 = ingestTrainingRunTurns(&db, Some(&storage), None, user, None, t1).await?;
    let meta_path = format!("/runs/{}/run.json.gz", resp1.r2_prefix.as_deref().unwrap());

    let in_progress: TrainingRunIngestRequest = serde_json::from_value(json!({
        "run_id": run_id,
        "scenario_id": 5,
        "run_mode": "manual",
        "status": "in_progress",
        "parents": [{ "card_id": 100201 }]
    }))?;
    ingestTrainingRun(&db, Some(&storage), None, user, None, in_progress).await?;
    let original_bytes = files.lock().unwrap().get(&meta_path).unwrap().clone();

    fail_meta_get.store(true, Ordering::SeqCst);

    let t2: crate::types::companion::TrainingRunTurnsIngestRequest =
        serde_json::from_value(json!({
            "run_id": run_id,
            "scenario_id": 5,
            "final_stats": { "speed": 400 },
            "turn": 2,
            "payload": { "events": [] }
        }))?;
    let turn_err = ingestTrainingRunTurns(&db, Some(&storage), None, user, None, t2)
        .await
        .unwrap_err();
    assert!(turn_err.to_string().contains("R2 read failed"));
    assert_eq!(
        files.lock().unwrap().get(&meta_path).unwrap(),
        &original_bytes
    );

    let finish: TrainingRunIngestRequest = serde_json::from_value(json!({
        "run_id": run_id,
        "scenario_id": 5,
        "run_mode": "manual",
        "status": "completed",
        "summary_metrics": { "fans": 9000 }
    }))?;
    let run_err = ingestTrainingRun(&db, Some(&storage), None, user, None, finish)
        .await
        .unwrap_err();
    assert!(run_err.to_string().contains("R2 read failed"));
    assert_eq!(
        files.lock().unwrap().get(&meta_path).unwrap(),
        &original_bytes
    );

    let raw = decompressBytes(&original_bytes)?;
    let doc: Value = serde_json::from_slice(&raw)?;
    assert_eq!(doc["parents"], json!([{ "card_id": 100201 }]));
    assert_eq!(doc["summary_metrics"]["career_static"]["origin"], "turn1");
    Ok(())
}
