//! What the signatures of Umapyon cover, and which stored records came only from signed uploads.

use chrono::{DateTime, TimeDelta, Utc};
use ed25519_dalek::{Signature, VerifyingKey};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use super::{AppError, Result};
use crate::types::companion::{CompanionIngestResponse, SignedRecord, SignedUpload};

const UPLOAD_VERSION: &str = "umamoe-upload-v1";
/// Umapyon keeps an upload for 30 days while it cannot be sent.
const MOST_DAYS: i64 = 31;

/// Umapyon signs an upload when it saves it, so nobody can change it in the queue on the player's
/// PC. Returns when it was saved.
pub fn verifyUpload(
    key: &[u8; 32],
    upload: &SignedUpload<'_>,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>> {
    // Without a trainer we would have to guess whose upload it is.
    let (Some(id), Some(account_id), Some(signed_at), Some(signature)) = (
        upload.id,
        upload.account_id.as_deref(),
        upload.signed_at,
        upload.signature.as_deref(),
    ) else {
        return Err(changed());
    };
    let mut bytes = [0; 64];
    hex::decode_to_slice(signature, &mut bytes).map_err(|_| changed())?;
    let message = format!(
        "{UPLOAD_VERSION}\n{id}\n{}\n{account_id}\n{signed_at}\n{}",
        upload.kind,
        hex::encode(Sha256::digest(upload.payload.get()))
    );
    VerifyingKey::from_bytes(key)
        .map_err(|_| changed())?
        .verify_strict(message.as_bytes(), &Signature::from_bytes(&bytes))
        .map_err(|_| changed())?;

    let signed_at = DateTime::from_timestamp(signed_at, 0).ok_or_else(changed)?;
    if now - signed_at > TimeDelta::days(MOST_DAYS) {
        return Err(AppError::UploadRefused {
            code: "companion_upload_expired",
            message: "This upload waited for too long".into(),
        });
    }
    Ok(signed_at.min(now))
}

fn changed() -> AppError {
    AppError::UploadRefused {
        code: "companion_upload_changed",
        message: "This upload is not the one that Umapyon saved".into(),
    }
}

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
) -> std::result::Result<(), sqlx::Error> {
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
    use ed25519_dalek::{Signer as _, SigningKey};
    use serde_json::json;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

    use super::*;
    use crate::types::companion::SignedBatch;

    const ID: &str = "0193a5c0-0000-7000-8000-000000000001";
    const SAVED_AT: i64 = 1_798_329_600;
    const PAYLOAD: &str = r#"{"b": 1,  "a":"ü"}"#;

    fn signed(payload: &str) -> String {
        let key = SigningKey::from_bytes(&[7; 32]);
        let hash = hex::encode(Sha256::digest(payload));
        let message = format!("{UPLOAD_VERSION}\n{ID}\neconomy\n123\n{SAVED_AT}\n{hash}");
        hex::encode(key.sign(message.as_bytes()).to_bytes())
    }

    fn check(batch: &str, seconds: i64) -> Result<DateTime<Utc>> {
        let key = *SigningKey::from_bytes(&[7; 32]).verifying_key().as_bytes();
        let batch: SignedBatch<'_> = serde_json::from_str(batch).unwrap();
        let now = DateTime::from_timestamp(SAVED_AT + seconds, 0).unwrap();
        verifyUpload(&key, &batch.items[0], now)
    }

    fn batch(change: impl Fn(&mut serde_json::Value), payload: &str) -> String {
        let mut item = json!({
            "id": ID, "type": "economy", "account_id": "123", "signed_at": SAVED_AT,
            "signature": signed(PAYLOAD), "payload": 0,
        });
        change(&mut item);
        let item = item.to_string();
        let item = item.replace("\"payload\":0", &format!("\"payload\":{payload}"));
        format!("{{\"items\":[{item}]}}")
    }

    fn code(result: Result<DateTime<Utc>>) -> &'static str {
        match result {
            Err(AppError::UploadRefused { code, .. }) => code,
            other => panic!("not refused: {other:?}"),
        }
    }

    #[test]
    fn anUploadCountsAsItWasSaved() {
        let saved_at = DateTime::from_timestamp(SAVED_AT, 0).unwrap();
        for seconds in [0, 60, 30 * 86_400] {
            assert_eq!(
                check(&batch(|_| {}, PAYLOAD), seconds).unwrap(),
                saved_at,
                "{seconds}"
            );
        }
        // The clock of the PC is ahead. Nothing was saved in the future.
        let now = DateTime::from_timestamp(SAVED_AT - 90, 0).unwrap();
        assert_eq!(check(&batch(|_| {}, PAYLOAD), -90).unwrap(), now);
        assert_eq!(
            code(check(&batch(|_| {}, PAYLOAD), 32 * 86_400)),
            "companion_upload_expired"
        );
    }

    #[test]
    fn theSignatureIsTheOneUmapyonMakes() {
        // Umapyon's own test expects the same text.
        assert_eq!(
            signed(PAYLOAD),
            "707c97f47d35b5149ec2fc97bfef266872657c3d9b4e4b35fb0a3368fb9e676d\
             1a2093da0e52871bf6cffd65f3ad992051194e5fdb13eb977d7b12c72fe90404"
        );
    }

    #[test]
    fn nothingInTheQueueCanBeChanged() {
        for (field, value) in [
            ("id", json!("0193a5c0-0000-7000-8000-000000000002")),
            ("type", json!("gacha_pulls")),
            ("account_id", json!("124")),
            ("account_id", json!(null)),
            ("signed_at", json!(SAVED_AT + 1)),
            ("signature", json!("00")),
            ("signature", json!(null)),
            ("id", json!(null)),
        ] {
            let changed = batch(|item| item[field] = value.clone(), PAYLOAD);
            assert_eq!(code(check(&changed, 0)), "companion_upload_changed");
        }
        for payload in [r#"{"b": 2,  "a":"ü"}"#, r#"{"b":1,"a":"ü"}"#, "null"] {
            let changed = batch(|_| {}, payload);
            assert_eq!(code(check(&changed, 0)), "companion_upload_changed");
        }
    }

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
