use super::{ingestTrainees, validateTraineesRequest};
use crate::types::companion::{TraineesIngestRequest, MAX_TRAINEE_HINTS};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

fn request(trainee: Value) -> TraineesIngestRequest {
    serde_json::from_value(json!({"trainees": [trainee]})).unwrap()
}

#[test]
fn acceptsAllUpgradeBoundaries() {
    for stars in 1..=5 {
        let req = request(json!({
            "card_id":100101, "talent_level":3, "rarity":stars,
            "hint_levels":[{"skill_id":123,"level":0}, {"skill_id":234,"level":5}]
        }));

        assert!(validateTraineesRequest(&req).is_ok());
    }
}

#[test]
fn rejectsInvalidRarity() {
    for stars in [-1, 0, 6] {
        let req = request(json!({"card_id":100101,"talent_level":3,"rarity":stars}));
        assert!(validateTraineesRequest(&req).is_err());
    }
}

#[test]
fn rejectsInvalidDuplicateAndOversizedHintLists() {
    let oversized: Vec<_> = (1..=MAX_TRAINEE_HINTS + 1)
        .map(|id| json!({"skill_id":id,"level":1}))
        .collect();

    for hints in [
        json!([{"skill_id":0,"level":1}]),
        json!([{"skill_id":123,"level":-1}]),
        json!([{"skill_id":123,"level":6}]),
        json!([{"skill_id":123,"level":1},{"skill_id":123,"level":2}]),
        Value::Array(oversized),
    ] {
        let req = request(json!({"card_id":100101,"talent_level":3,"hint_levels":hints}));
        assert!(validateTraineesRequest(&req).is_err());
    }
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn traineeUpgradesSurviveLegacyAndPartialUploads() -> anyhow::Result<()> {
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
         CREATE TEMP TABLE companion_sync_prefs(account_id text, sync_trainees boolean);
         CREATE TEMP TABLE trainer_trainees (
             account_id text, region varchar, card_id int, talent_level smallint, rarity smallint,
             hint_levels jsonb, updated_at timestamptz, PRIMARY KEY (account_id, region, card_id)
         );"
    )
    .execute(&db)
    .await?;
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO linked_accounts VALUES ('trainer', $1, 'verified')")
        .bind(user)
        .execute(&db)
        .await?;

    let upload = |row| ingestTrainees(&db, user, None, request(row));
    let state = || {
        sqlx::query_scalar::<_, Value>(
            "SELECT jsonb_build_array(talent_level, rarity, hint_levels) FROM trainer_trainees",
        )
        .fetch_one(&db)
    };

    upload(json!({"card_id":100101,"talent_level":1})).await?;
    assert_eq!(state().await?, json!([1, null, null]));

    let hints = json!([{"skill_id":123, "level":3}]);
    upload(json!({"card_id":100101,"talent_level":1,"rarity":4,"hint_levels":hints})).await?;
    assert_eq!(state().await?, json!([1, 4, hints]));

    let same = upload(json!({"card_id":100101,"talent_level":1})).await?;
    assert_eq!(same.inserted, 0);
    upload(json!({"card_id":100101,"talent_level":3,"rarity":null,"hint_levels":null})).await?;
    assert_eq!(state().await?, json!([3, 4, hints]));

    upload(json!({"card_id":100101,"talent_level":3,"rarity":5})).await?;
    assert_eq!(state().await?, json!([3, 5, hints]));

    upload(json!({"card_id":100101,"talent_level":3,"hint_levels":[]})).await?;
    assert_eq!(state().await?, json!([3, 5, []]));

    Ok(())
}
