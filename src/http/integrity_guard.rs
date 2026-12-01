//! The integrity guard: payloads must be signed by a key the site trusts.
//!
//! `/ingest/*` bodies stay unobfuscated plaintext JSON (inspectable in the
//! companion's payload inspector), which makes them trivially forgeable from a
//! browser console or a curl loop. This guard is the cheap answer: a detached
//! HMAC-SHA256 over the raw body, verified in RAM before any SQL, R2 call, or
//! even the auth-backend round-trip. A missing, invalid, or stale signature is
//! `403` immediately — no server CPU is spent parsing an attacker's body.
//!
//! The signing key is hex-encoded, 32 bytes, and arrives via
//! `UMAMOE_INGEST_HMAC_KEY`. It is the CI-built companion key (the companion
//! signs payloads; the browser POSTs what it produced). Leaving the variable
//! unset disables the guard and logs one warning — the rollout position until
//! a signed companion release exists. Rotating the key here is the revocation:
//! every payload signed with the old key stops verifying.
//!
//! Signature format: the header `X-Umamoe-Integrity: v1=<hex hmac-sha256(body)>`,
//! computed over the exact body bytes.

use axum::{
    body::Body,
    extract::State,
    http::{header::HeaderName, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// The signature header. Static so it can be used in header! positions.
pub const INTEGRITY_HEADER: &str = "x-umamoe-integrity";

/// The shared key, absent when the guard is off (dev, or no signed release yet).
#[derive(Debug, Clone, Default)]
pub struct IntegrityKey(pub(crate) Option<Vec<u8>>);

impl IntegrityKey {
    /// Read `UMAMOE_INGEST_HMAC_KEY` (hex). `Ok(None)` when it is unset: the
    /// guard stays off rather than refusing every request.
    pub fn from_env() -> Self {
        match std::env::var("UMAMOE_INGEST_HMAC_KEY") {
            Err(_) => {
                tracing::warn!(
                    "UMAMOE_INGEST_HMAC_KEY is not set: the integrity guard is OFF \
                     (every unsigned payload will be accepted)"
                );
                Self(None)
            }
            Ok(raw) => Self(Some(Self::decode(&raw).unwrap_or_else(|message| {
                panic!("UMAMOE_INGEST_HMAC_KEY is set but not usable: {message}")
            }))),
        }
    }

    fn decode(raw: &str) -> Result<Vec<u8>, String> {
        let trimmed = raw.trim();
        if trimmed.len() != 64 {
            return Err(format!("expected 64 hex characters (32 bytes), found {}", trimmed.len()));
        }
        hex::decode(trimmed)
            .map_err(|err| format!("not valid hex: {err}"))
    }

    fn verify(&self, body: &[u8], signature: &str) -> bool {
        let Some(key) = &self.0 else {
            return true;
        };
        let Some(tag) = parse_signature(signature) else {
            return false;
        };
        let mut mac = match HmacSha256::new_from_slice(key) {
            Ok(mac) => mac,
            Err(_) => return false,
        };
        mac.update(body);
        // `verify_slice` is a constant-time comparison.
        mac.verify_slice(&tag).is_ok()
    }
}

/// `v1=<hex>` → the 32 raw tag bytes; anything else is not a signature.
fn parse_signature(header: &str) -> Option<Vec<u8>> {
    let (version, tag) = header.trim().split_once('=')?;
    (version == "v1").then(|| hex::decode(tag.trim()).ok())?
}

/// The middleware. Runs before the auth callout on every `/ingest/*` route.
pub async fn integrity_guard(
    State(key): State<IntegrityKey>,
    request: Request<Body>,
    next: Next,
) -> Response {
    // No key configured: the guard is off (dev, or no signed release yet —
    // `IntegrityKey::from_env` said so once at startup). Every request passes.
    if key.0.is_none() {
        return next.run(request).await;
    }

    let signature = request
        .headers()
        .get(HeaderName::from_static(INTEGRITY_HEADER))
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);

    let Some(signature) = signature else {
        return rejection(StatusCode::FORBIDDEN, "Missing integrity signature");
    };

    let (mut parts, body) = request.into_parts();
    let bytes = match axum::body::to_bytes(body, BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(_) => return rejection(StatusCode::FORBIDDEN, "Request body could not be read"),
    };

    if !key.verify(&bytes, &signature) {
        return rejection(StatusCode::FORBIDDEN, "Invalid or revoked integrity signature");
    }

    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    let request = Request::from_parts(parts, Body::from(bytes));
    next.run(request).await
}

const BODY_LIMIT: usize = 128 * 1024 * 1024;

fn rejection(status: StatusCode, message: &str) -> Response {
    (status, Json(serde_json::json!({ "error": message, "status": status.as_u16() }))).into_response()
}

#[cfg(test)]
mod tests {
    use hmac::Mac;

    use super::*;

    fn sign(key: &[u8], body: &[u8]) -> String {
        let mut mac = HmacSha256::new_from_slice(key).expect("test key is 32 bytes");
        mac.update(body);
        format!("v1={}", hex::encode(mac.finalize().into_bytes()))
    }

    const KEY: &[u8] = &[7u8; 32];

    #[test]
    fn a_valid_signature_verifies_over_the_exact_bytes() {
        let key = IntegrityKey(Some(KEY.to_vec()));
        let body = br#"{"trained_chara_id":1001}"#;
        assert!(key.verify(body, &sign(KEY, body)));
        // A different body does not verify with the same signature.
        assert!(!key.verify(br#"{"trained_chara_id":1002}"#, &sign(KEY, body)));
        // A different key does not verify.
        assert!(!key.verify(body, &sign(&[9u8; 32], body)));
    }

    #[test]
    fn malformed_signatures_are_rejected_not_panicked() {
        let key = IntegrityKey(Some(KEY.to_vec()));
        for signature in [
            "",
            "v1",
            "v1=zzzz",
            "v0=abcd",
            "sha256=abcd",
            " v1=  ",
            "v1=",
        ] {
            assert!(!key.verify(b"{}", signature), "{signature:?} must not verify");
        }
    }

    #[test]
    fn an_unset_key_means_the_guard_passes_everything() {
        let key = IntegrityKey(None);
        assert!(key.verify(b"anything", ""));
        assert!(key.verify(b"anything", "v1=deadbeef"));
    }
}
