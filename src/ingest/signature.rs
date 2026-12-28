//! What the signatures of Umapyon cover.

use chrono::{DateTime, TimeDelta, Utc};
use ed25519_dalek::{Signature, VerifyingKey};
use sha2::{Digest, Sha256};

use super::{AppError, Result};
use crate::types::companion::SignedUpload;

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

#[cfg(test)]
mod tests {
    use ed25519_dalek::{Signer as _, SigningKey};
    use serde_json::json;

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
}
