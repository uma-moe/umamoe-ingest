//! Which stored records came only from uploads that a companion installation signed.

use sqlx::PgPool;
use uuid::Uuid;

use crate::types::companion::{CompanionIngestResponse, SignedRecord};

/// One unsigned upload is enough to lose the mark, and nothing brings it back. Without it a record
/// is only less trusted, so a failure here must not fail the upload.
pub async fn noteSignature(
    db: &PgPool,
    record: SignedRecord,
    response: &CompanionIngestResponse,
    is_signed: bool,
) {
    let is_new = response.inserted > 0 && response.updated == 0;
    let is_changed = response.updated > 0;
    let is_noted = (is_new && is_signed) || (is_changed && !is_signed);
    let Some(id) = response.id.filter(|_| is_noted) else {
        return;
    };

    if let Err(error) = store(db, record, id, is_signed).await {
        tracing::warn!(%error, %id, "could not note whether a record was signed");
    }
}

async fn store(
    db: &PgPool,
    record: SignedRecord,
    id: Uuid,
    is_signed: bool,
) -> Result<(), sqlx::Error> {
    let statement = match record {
        SignedRecord::Run => {
            "UPDATE training_runs SET signed = $2 WHERE run_id = $1 AND signed <> $2"
        }
        SignedRecord::Replay => {
            "UPDATE race_replays SET signed = $2 WHERE replay_id = $1 AND signed <> $2"
        }
    };
    sqlx::query(statement)
        .bind(id)
        .bind(is_signed)
        .execute(db)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

    use super::*;

    fn response(id: Uuid, inserted: i64, updated: i64) -> CompanionIngestResponse {
        CompanionIngestResponse {
            status: "ok",
            skipped: false,
            reason: None,
            inserted,
            updated,
            deleted: 0,
            total: 1,
            id: Some(id),
            r2_key: None,
            r2_prefix: None,
            r2_turns_prefix: None,
        }
    }

    #[tokio::test]
    #[ignore = "uses temporary tables in a local PostgreSQL database"]
    async fn onlyRecordsWithoutAnyUnsignedUploadAreSigned() -> anyhow::Result<()> {
        let connection: PgConnectOptions = std::env::var("ACCOUNT_TEST_DATABASE_URL")?.parse()?;
        let db = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(connection)
            .await?;
        sqlx::raw_sql(
            "CREATE TEMP TABLE training_runs(run_id uuid PRIMARY KEY, signed boolean NOT NULL DEFAULT FALSE);
             CREATE TEMP TABLE race_replays(replay_id uuid PRIMARY KEY, signed boolean NOT NULL DEFAULT FALSE);",
        )
        .execute(&db)
        .await?;

        let (new, changed, repeated) = ((1, 0), (0, 1), (0, 0));
        for (uploads, expected) in [
            (vec![(new, true)], true),
            (vec![(new, false)], false),
            (vec![(new, true), (changed, true)], true),
            (vec![(new, false), (changed, true)], false),
            (vec![(new, true), (changed, false), (changed, true)], false),
            (vec![(new, true), (repeated, false)], true),
            (vec![(new, false), (repeated, true)], false),
        ] {
            for (record, table, key) in [
                (SignedRecord::Run, "training_runs", "run_id"),
                (SignedRecord::Replay, "race_replays", "replay_id"),
            ] {
                let id = Uuid::new_v4();
                sqlx::query(&format!("INSERT INTO {table} ({key}) VALUES ($1)"))
                    .bind(id)
                    .execute(&db)
                    .await?;
                for ((inserted, updated), is_signed) in &uploads {
                    let response = response(id, *inserted, *updated);
                    noteSignature(&db, record, &response, *is_signed).await;
                }
                let signed: bool =
                    sqlx::query_scalar(&format!("SELECT signed FROM {table} WHERE {key} = $1"))
                        .bind(id)
                        .fetch_one(&db)
                        .await?;
                assert_eq!(signed, expected, "{table} {uploads:?}");
            }
        }
        Ok(())
    }
}
