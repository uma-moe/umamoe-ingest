use super::{fetchExistingRunState, ingestTrainingRun};
use crate::types::companion::TrainingRunIngestRequest;
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

fn request(run_id: Uuid, status: &str, fans: i64) -> TrainingRunIngestRequest {
    serde_json::from_value(json!({
        "run_id": run_id, "scenario_id": 5, "run_mode": "independent",
        "status": status, "summary_metrics": {"fans": fans}
    }))
    .unwrap()
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn anotherAccountCannotOverwriteARun() -> anyhow::Result<()> {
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
         CREATE TEMP TABLE companion_sync_prefs(account_id text, sync_training_runs boolean);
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
             visibility varchar, share_scope varchar, redact_trainer boolean,
             rollup_counted boolean, started_at timestamptz, completed_at timestamptz,
             updated_at timestamptz,
             bot_verification text NOT NULL DEFAULT 'mismatch'
         );",
    )
    .execute(&db)
    .await?;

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

    let saved =
        ingestTrainingRun(&db, None, owner, None, request(run_id, "in_progress", 1000)).await?;
    assert_eq!(saved.bot_verification.as_deref(), Some("mismatch"));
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
    let ignored =
        ingestTrainingRun(&db, None, owner, None, request(run_id, "abandoned", 3000)).await?;
    assert_eq!(ignored.bot_verification.as_deref(), Some("mismatch"));
    assert_eq!(
        state().await?,
        json!([["owner", "completed", {"fans": 2000}]])
    );

    Ok(())
}
