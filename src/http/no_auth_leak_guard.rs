//! The zero-auth leak guard: no request body that names a credential may reach
//! a handler or open a SQL transaction.
//!
//! A producer bug (or a script-kiddie POST) that embeds `auth_key` /
//! `sessionId` / a bearer token inside a JSON payload must fail *here*, with a
//! `400` and without the body ever being logged, so the credential cannot leak
//! into traces, logs, or the database.
//!
//! Keys are matched as whole words (`auth_key` → `auth`, `key`; `sessionId` →
//! `session`, `id`), the same rule the companion's Layer 1 scrubber uses, so a
//! legitimate key like `authority_rank` or `inside_id` does not trip it.

use axum::{
    body::Body,
    http::{Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::Value;

/// Words that mark a JSON key as naming a credential. The compound entries
/// (`transit_key`, `device_id`) are matched as whole keys because their parts
/// (`transit`, `device`) are ordinary words on their own.
const FORBIDDEN_WORDS: &[&str] = &[
    "auth",
    "authorization",
    "token",
    "cookie",
    "session",
    "sid",
    "udid",
    "secret",
    "password",
    "bearer",
    "signature",
    "credential",
];

const FORBIDDEN_KEYS: &[&str] = &["transitkey", "deviceid"];

/// The middleware. Runs on every `/ingest/*` route.
pub async fn no_auth_leak_guard(request: Request<Body>, next: Next) -> Response {
    // A missing Content-Length is not fatal, but the body must be bounded so a
    // hostile stream cannot pin memory here. The router's own limit is larger.
    let (mut parts, body) = request.into_parts();
    let bytes = match axum::body::to_bytes(body, BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(_) => return rejection(StatusCode::BAD_REQUEST, "Request body could not be read"),
    };

    // An empty body can still be valid for some routes; only JSON that parses
    // is inspectable, and anything else is left to the handler to reject.
    if !bytes.is_empty() {
        match serde_json::from_slice::<Value>(&bytes) {
            Ok(value) => {
                if let Some(key) = find_credential_key(&value) {
                    // The key name is safe to report; the value never leaves
                    // this frame.
                    return rejection(
                        StatusCode::BAD_REQUEST,
                        &format!("Payload contains credential-looking key: {key}"),
                    );
                }
            }
            Err(_) => return rejection(StatusCode::BAD_REQUEST, "Request body is not valid JSON"),
        }
    }

    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    let request = Request::from_parts(parts, Body::from(bytes));
    next.run(request).await
}

/// Same order of magnitude as the router's own cap; the guard's job is key
/// names, not buffering hostile uploads.
const BODY_LIMIT: usize = 128 * 1024 * 1024;

/// The first forbidden key name found anywhere in the JSON, depth-first.
fn find_credential_key(value: &Value) -> Option<String> {
    match value {
        Value::Object(map) => map.iter().find_map(|(key, value)| {
            if key_is_forbidden(key) {
                Some(key.clone())
            } else {
                find_credential_key(value)
            }
        }),
        Value::Array(items) => items.iter().find_map(find_credential_key),
        _ => None,
    }
}

/// Whether a key names a credential: whole-word match against the forbidden
/// list, or exact match against the compound keys once separators and case are
/// gone (`transit_key`, `transitKey` and `deviceId` are all the same key).
fn key_is_forbidden(key: &str) -> bool {
    let flattened: String = key
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .flat_map(|ch| ch.to_lowercase())
        .collect();
    if FORBIDDEN_KEYS.contains(&flattened.as_str()) {
        return true;
    }
    key_words(key).any(|word| FORBIDDEN_WORDS.contains(&word.as_str()))
}

/// Split a key into its words: `auth_key` → `auth, key`, `sessionId` →
/// `session, id`, `X-API-Token` → `x, api, token`.
fn key_words(key: &str) -> impl Iterator<Item = String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut prev_lowercase = false;
    for ch in key.chars() {
        if !ch.is_ascii_alphanumeric() {
            if !current.is_empty() {
                words.push(std::mem::take(&mut current));
            }
            prev_lowercase = false;
        } else if ch.is_ascii_uppercase() && prev_lowercase {
            words.push(std::mem::take(&mut current));
            current.push(ch.to_ascii_lowercase());
            prev_lowercase = false;
        } else {
            current.push(ch.to_ascii_lowercase());
            prev_lowercase = ch.is_ascii_lowercase();
        }
    }
    if !current.is_empty() {
        words.push(current);
    }
    words.into_iter()
}

/// The guard's rejection. The body is never included.
fn rejection(status: StatusCode, message: &str) -> Response {
    (status, Json(serde_json::json!({ "error": message, "status": status.as_u16() }))).into_response()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn credential_keys_are_caught_at_any_depth() {
        for key in [
            "auth_key",
            "Authorization",
            "sessionId",
            "session_id",
            "SID",
            "udid",
            "x-auth-token",
            "deviceId",
            "Cookie",
            "transit_key",
            "transitKey",
            "password",
            "bearer_token",
        ] {
            assert!(key_is_forbidden(key), "{key} should be forbidden");
        }
    }

    #[test]
    fn ordinary_keys_that_share_letters_survive() {
        // Whole-word matching: these contain forbidden substrings but no
        // forbidden word.
        for key in [
            "inside",
            "outside",
            "author",
            "considered",
            "residual",
            "authority_rank",
            "sessionless",
        ] {
            assert!(!key_is_forbidden(key), "{key} should survive");
        }
        // Data the companion really sends keeps flowing.
        for key in [
            "viewer_id",
            "owner_viewer_id",
            "trained_chara_id",
            "register_time",
            "support_card_list",
            "factor_info_array",
            "race_cloth_id",
            "device_type",
        ] {
            assert!(!key_is_forbidden(key), "{key} is payload, not a credential");
        }
    }

    #[test]
    fn scan_finds_nested_credentials_not_values() {
        // Object keys are visited in sorted order, so the deepest first key wins.
        let mut body = json!({
            "fan_count": 9,
            "nested": { "items": [ { "id": 1, "auth_key": "would-be-leak" } ], "sid": "x" },
            "plain": "the string 'token' as a value is fine"
        });
        assert_eq!(find_credential_key(&body).as_deref(), Some("auth_key"));
        body["nested"]["items"][0]
            .as_object_mut()
            .unwrap()
            .remove("auth_key");
        assert_eq!(find_credential_key(&body).as_deref(), Some("sid"));
        body["nested"]
            .as_object_mut()
            .unwrap()
            .remove("sid");
        // A forbidden word as a *value* is not a leak of a key.
        assert_eq!(find_credential_key(&body), None);
    }
}
