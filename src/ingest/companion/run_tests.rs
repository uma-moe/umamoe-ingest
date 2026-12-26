use super::ingestTrainingRun;
use serde_json::json;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn uploadsReportTheBotCheckAndCannotOverwriteAnotherTrainer() -> anyhow::Result<()> {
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
             run_id uuid PRIMARY KEY, account_id text, trained_chara_id bigint, card_id int,
             scenario_id int, region text, run_mode text, status text, has_turn_log boolean,
             turn_count int, last_turn int, r2_key text, r2_prefix text, r2_turns_prefix text,
             r2_size_bytes bigint, rank_score bigint, luck_score double precision, final_stats jsonb,
             deck jsonb, deck_card_ids int[], deck_limit_breaks smallint[], speed smallint,
             stamina smallint, power smallint, guts smallint, wit smallint, total_stats int,
             blue_stars smallint, pink_stars smallint, talent_level smallint, final_skill_ids int[],
             parents jsonb, sparks jsonb, summary_metrics jsonb, compaction_due timestamptz,
             visibility text, share_scope text, redact_trainer boolean, rollup_counted boolean,
             started_at timestamptz, completed_at timestamptz, updated_at timestamptz,
             bot_verification text NOT NULL DEFAULT 'mismatch'
         );",
    )
    .execute(&db)
    .await?;
    let [owner, attacker] = [Uuid::new_v4(), Uuid::new_v4()];
    sqlx::query("INSERT INTO linked_accounts VALUES ('1', $1, 'verified'), ('2', $2, 'verified')")
        .bind(owner)
        .bind(attacker)
        .execute(&db)
        .await?;

    let run_id = Uuid::new_v4();
    let upload = |user, rank_score| {
        let request = serde_json::from_value(json!({
            "run_id": run_id, "scenario_id": 4, "run_mode": "independent",
            "status": "abandoned", "rank_score": rank_score
        }));
        ingestTrainingRun(&db, None, user, None, request.unwrap())
    };

    let saved = upload(owner, 15000).await?;
    assert_eq!(saved.bot_verification.as_deref(), Some("mismatch"));

    assert!(upload(attacker, 1).await.is_err());
    let score: i64 = sqlx::query_scalar("SELECT rank_score FROM training_runs")
        .fetch_one(&db)
        .await?;
    assert_eq!(score, 15000);
    Ok(())
}
