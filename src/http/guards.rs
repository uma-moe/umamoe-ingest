use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Read;

use axum::http::{header::CONTENT_ENCODING, HeaderMap};
use chrono::Utc;
use flate2::read::GzDecoder;
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::ingest::{AppError, Result};
use crate::types::companion::{DEFAULT_SIGNING_MAX_SKEW_SECS, FORBIDDEN_AUTH_KEYS};
pub use crate::types::companion::SigningConfig;

pub const MAX_DECOMPRESSED_BODY_BYTES: usize = 32 * 1024 * 1024;

type HmacSha256 = Hmac<Sha256>;

impl SigningConfig {
    pub fn fromEnv() -> Self {
        let keys = parseSigningKeys(
            std::env::var("INGEST_SIGNING_KEYS")
                .ok()
                .as_deref()
                .unwrap_or(""),
        );
        let revoked_key_ids = std::env::var("INGEST_REVOKED_KEY_IDS")
            .ok()
            .map(|raw| {
                raw.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let max_skew_secs = std::env::var("INGEST_SIGNING_MAX_SKEW_SECS")
            .ok()
            .and_then(|s| s.trim().parse::<i64>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_SIGNING_MAX_SKEW_SECS);
        let required = std::env::var("INGEST_SIGNING_REQUIRED")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(false);

        Self {
            keys,
            revoked_key_ids,
            max_skew_secs,
            required,
        }
    }

    pub fn isEnforced(&self) -> bool {
        self.required
    }
}

fn parseSigningKeys(raw: &str) -> HashMap<String, Vec<u8>> {
    let mut map = HashMap::new();
    for pair in raw.split(',') {
        let trimmed = pair.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((key_id, secret_part)) = trimmed.split_once(':') else {
            continue;
        };
        let key_id = key_id.trim();
        let secret_part = secret_part.trim();
        if key_id.is_empty() || secret_part.is_empty() {
            continue;
        }
        if let Ok(decoded) = hex::decode(secret_part) {
            if !decoded.is_empty() {
                map.insert(key_id.to_string(), decoded);
            }
        }
    }
    map
}

/// Decompresses `Content-Encoding: gzip` / `x-gzip` request bodies with a strict 32 MiB cap
/// to guard against zip bombs.
pub fn decodeRequestBody<'a>(headers: &HeaderMap, raw_body: &'a [u8]) -> Result<Cow<'a, [u8]>> {
    let encoding = headers
        .get(CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .map(str::to_ascii_lowercase);

    match encoding.as_deref() {
        None | Some("") | Some("identity") => Ok(Cow::Borrowed(raw_body)),
        Some("gzip") | Some("x-gzip") => {
            let decoder = GzDecoder::new(raw_body);
            let mut limited = decoder.take((MAX_DECOMPRESSED_BODY_BYTES + 1) as u64);
            let mut out = Vec::new();
            limited
                .read_to_end(&mut out)
                .map_err(|e| AppError::BadRequest(format!("Invalid gzip request body: {e}")))?;

            if out.len() > MAX_DECOMPRESSED_BODY_BYTES {
                return Err(AppError::PayloadTooLarge(
                    "Decompressed request body exceeds 32 MiB limit".into(),
                ));
            }

            Ok(Cow::Owned(out))
        }
        Some(other) => Err(AppError::UnsupportedMediaType(format!(
            "Unsupported Content-Encoding: {other}"
        ))),
    }
}

/// Scans parsed JSON recursively for forbidden credential/session fields without
/// logging any key values or payload contents.
pub fn noAuthLeakGuard(body: &[u8]) -> Result<Value> {
    let parsed: Value = serde_json::from_slice(body)
        .map_err(|e| AppError::BadRequest(format!("Invalid JSON: {e}")))?;
    if scanValueForForbiddenKey(&parsed) {
        return Err(AppError::BadRequest(
            "Payload rejected: forbidden credential field detected".into(),
        ));
    }
    Ok(parsed)
}

fn scanValueForForbiddenKey(val: &Value) -> bool {
    match val {
        Value::Object(map) => {
            for (k, v) in map {
                let lower = k.to_ascii_lowercase();
                if FORBIDDEN_AUTH_KEYS.iter().any(|&bad| bad == lower) {
                    return true;
                }
                if scanValueForForbiddenKey(v) {
                    return true;
                }
            }
            false
        }
        Value::Array(items) => items.iter().any(scanValueForForbiddenKey),
        _ => false,
    }
}

/// Lightweight constant-time detached HMAC-SHA256 verification over:
/// `{key_id}|{producer}|{timestamp}|{sha256_hex(raw_body)}`
pub fn integrityGuard(signing: &SigningConfig, headers: &HeaderMap, raw_body: &[u8]) -> Result<()> {
    integrityGuardAt(signing, headers, raw_body, Utc::now().timestamp())
}

fn integrityGuardAt(
    signing: &SigningConfig,
    headers: &HeaderMap,
    raw_body: &[u8],
    now_unix: i64,
) -> Result<()> {
    if !signing.isEnforced() {
        return Ok(());
    }

    let producer = headerStr(headers, "X-Companion-Producer")
        .ok_or_else(|| AppError::Forbidden("Missing X-Companion-Producer header".into()))?;
    let key_id = headerStr(headers, "X-Companion-Key-Id")
        .ok_or_else(|| AppError::Forbidden("Missing X-Companion-Key-Id header".into()))?;
    let timestamp_str = headerStr(headers, "X-Companion-Timestamp")
        .ok_or_else(|| AppError::Forbidden("Missing X-Companion-Timestamp header".into()))?;
    let signature_hex = headerStr(headers, "X-Companion-Signature")
        .ok_or_else(|| AppError::Forbidden("Missing X-Companion-Signature header".into()))?;

    if signing.revoked_key_ids.contains(key_id) {
        return Err(AppError::Forbidden("Companion signing key is revoked".into()));
    }

    let secret = signing
        .keys
        .get(key_id)
        .ok_or_else(|| AppError::Forbidden("Unknown companion signing key".into()))?;

    let ts = timestamp_str
        .parse::<i64>()
        .map_err(|_| AppError::Forbidden("Invalid X-Companion-Timestamp header".into()))?;
    if (now_unix - ts).abs() > signing.max_skew_secs {
        return Err(AppError::Forbidden(
            "Companion request timestamp outside allowed window".into(),
        ));
    }

    let sig_bytes = hex::decode(signature_hex)
        .map_err(|_| AppError::Forbidden("Invalid X-Companion-Signature hex".into()))?;

    let mut hasher = Sha256::new();
    hasher.update(raw_body);
    let body_hash = hex::encode(hasher.finalize());

    let message = format!("{key_id}|{producer}|{timestamp_str}|{body_hash}");
    let mut mac =
        HmacSha256::new_from_slice(secret).expect("HMAC-SHA256 accepts any key length");
    mac.update(message.as_bytes());
    mac.verify_slice(&sig_bytes)
        .map_err(|_| AppError::Forbidden("Invalid companion HMAC signature".into()))?;

    Ok(())
}

fn headerStr<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use std::collections::HashSet;

    fn signMessage(secret: &[u8], key_id: &str, producer: &str, ts: i64, body: &[u8]) -> String {
        let mut hasher = Sha256::new();
        hasher.update(body);
        let body_hash = hex::encode(hasher.finalize());
        let msg = format!("{key_id}|{producer}|{ts}|{body_hash}");
        let mut mac = HmacSha256::new_from_slice(secret).unwrap();
        mac.update(msg.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    #[test]
    fn noAuthLeakGuardRejectsNestedForbiddenKeysAndAllowsCleanJson() {
        assert!(noAuthLeakGuard(br#"{"name":"Oguri","stats":{"speed":1200}}"#).is_ok());

        for bad in [
            br#"{"auth_key":"secret"}"#.as_slice(),
            br#"{"nested":{"DMM_Token":"x"}}"#.as_slice(),
            br#"{"items":[{"session_token":"abc"}]}"#.as_slice(),
        ] {
            let err = noAuthLeakGuard(bad).unwrap_err();
            assert!(matches!(err, AppError::BadRequest(_)));
        }
    }

    #[test]
    fn integrityGuardVerifiesHmacSkewAndRevocation() {
        let secret = vec![0xAB; 32];
        let mut keys = HashMap::new();
        keys.insert("k1".to_string(), secret.clone());

        let mut cfg = SigningConfig {
            keys,
            revoked_key_ids: HashSet::new(),
            max_skew_secs: 300,
            required: true,
        };

        let body = br#"{"scenario_id":1,"run_mode":"manual"}"#;
        let now = 1_796_150_000_i64;
        let sig = signMessage(&secret, "k1", "umamoe-companion/1.0", now, body);

        let mut headers = HeaderMap::new();
        headers.insert("X-Companion-Producer", HeaderValue::from_static("umamoe-companion/1.0"));
        headers.insert("X-Companion-Key-Id", HeaderValue::from_static("k1"));
        headers.insert("X-Companion-Timestamp", HeaderValue::from_str(&now.to_string()).unwrap());
        headers.insert("X-Companion-Signature", HeaderValue::from_str(&sig).unwrap());

        assert!(integrityGuardAt(&cfg, &headers, body, now).is_ok());

        // Tampered body fails with 403
        assert!(matches!(
            integrityGuardAt(&cfg, &headers, br#"{"scenario_id":2}"#, now).unwrap_err(),
            AppError::Forbidden(_)
        ));

        // Expired timestamp fails with 403
        assert!(matches!(
            integrityGuardAt(&cfg, &headers, body, now + 301).unwrap_err(),
            AppError::Forbidden(_)
        ));

        // Revoked key fails with 403
        cfg.revoked_key_ids.insert("k1".to_string());
        assert!(matches!(
            integrityGuardAt(&cfg, &headers, body, now).unwrap_err(),
            AppError::Forbidden(_)
        ));
    }

    #[test]
    fn integrityGuardAllowsUnsignedWhenUnconfiguredInLocalDev() {
        let cfg = SigningConfig {
            keys: HashMap::new(),
            revoked_key_ids: HashSet::new(),
            max_skew_secs: 300,
            required: false,
        };
        assert!(!cfg.isEnforced());
        assert!(integrityGuardAt(&cfg, &HeaderMap::new(), b"{}", 1_000).is_ok());

        let mut with_keys = HashMap::new();
        with_keys.insert("dev-key".to_string(), vec![0xAA; 16]);
        let dev_cfg = SigningConfig {
            keys: with_keys,
            revoked_key_ids: HashSet::new(),
            max_skew_secs: 300,
            required: false,
        };
        assert!(!dev_cfg.isEnforced());
        assert!(integrityGuardAt(&dev_cfg, &HeaderMap::new(), b"{}", 1_000).is_ok());
    }

    #[test]
    fn decodeRequestBodyHandlesIdentityGzipInvalidZipBombAndUnsupported() {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;

        let plain = br#"{"name":"Gold Ship","speed":1200}"#;
        let cow_plain = decodeRequestBody(&HeaderMap::new(), plain).unwrap();
        assert!(matches!(cow_plain, Cow::Borrowed(_)));
        assert_eq!(cow_plain.as_ref(), plain);

        let mut identity_headers = HeaderMap::new();
        identity_headers.insert(CONTENT_ENCODING, HeaderValue::from_static("identity"));
        let cow_id = decodeRequestBody(&identity_headers, plain).unwrap();
        assert!(matches!(cow_id, Cow::Borrowed(_)));

        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(plain).unwrap();
        let gz_plain = enc.finish().unwrap();
        let mut gz_headers = HeaderMap::new();
        gz_headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        let decoded = decodeRequestBody(&gz_headers, &gz_plain).unwrap();
        assert_eq!(decoded.as_ref(), plain);
        assert!(noAuthLeakGuard(&decoded).is_ok());

        let corrupt = decodeRequestBody(&gz_headers, b"not-valid-gzip").unwrap_err();
        assert!(matches!(corrupt, AppError::BadRequest(_)));

        let mut br_headers = HeaderMap::new();
        br_headers.insert(CONTENT_ENCODING, HeaderValue::from_static("br"));
        let unsupported = decodeRequestBody(&br_headers, plain).unwrap_err();
        assert!(matches!(unsupported, AppError::UnsupportedMediaType(_)));

        // Zip bomb test: > 32 MiB of zeros compresses into ~33 KiB
        let bomb_raw = vec![0u8; MAX_DECOMPRESSED_BODY_BYTES + 1024];
        let mut bomb_enc = GzEncoder::new(Vec::new(), Compression::fast());
        bomb_enc.write_all(&bomb_raw).unwrap();
        let bomb_gz = bomb_enc.finish().unwrap();
        let bomb_err = decodeRequestBody(&gz_headers, &bomb_gz).unwrap_err();
        assert!(matches!(bomb_err, AppError::PayloadTooLarge(_)));
    }
}
