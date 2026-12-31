//! Requests a companion installation signed with its own key.
//!
//! The backend knows the key and checks the signature over the headers. The body is compared with
//! the signed hash here, for every route at once.

use axum::{
    body::{to_bytes, Body},
    http::{HeaderMap, Request},
};
use sha2::{Digest, Sha256};

use super::{
    AuthBackend, AuthContext, AuthDecision, AuthRejection, AuthRequestContext,
    COMPANION_BODY_HASH_HEADER, COMPANION_CLOCK_OFF, COMPANION_KEY_HEADER,
    COMPANION_SERVER_CHECK_HEADER, OFFICIAL_SERVER, UPLOAD_PATH,
};
use crate::types::http::BODY_LIMIT;

pub(super) fn isSigned(headers: &HeaderMap) -> bool {
    headers.contains_key(COMPANION_KEY_HEADER)
}

pub(super) async fn authorize(
    backend: &AuthBackend,
    context: AuthRequestContext,
    headers: &HeaderMap,
) -> AuthDecision {
    // Only the path is signed, so query parameters are refused as well.
    let key = installationKey(headers);
    if context.path != UPLOAD_PATH || key.is_none() {
        return AuthDecision::Reject(
            AuthRejection::forbidden("Umapyon only uploads batches")
                .withCode("companion_proof_invalid"),
        );
    }

    let response = match backend.verifyInstallation(context, headers).await {
        Ok(response) => response,
        Err(error) => {
            tracing::error!("Backend installation verification failed: {error:?}");
            return AuthDecision::Reject(AuthRejection::badGateway(
                "Authentication backend unavailable",
            ));
        }
    };
    let user_id = response.userId();
    if !response.valid || user_id.is_none() {
        return AuthDecision::Reject(rejection(response.error.as_deref()));
    }

    // New companions wait until they have seen the official server, so this is not a slow start.
    if !isOfficialServer(headers) {
        return AuthDecision::Reject(
            AuthRejection::forbidden("The companion has not confirmed the official game server")
                .withCode("server_unverified"),
        );
    }
    AuthDecision::Allow(AuthContext {
        user_id,
        installation: key,
    })
}

fn installationKey(headers: &HeaderMap) -> Option<[u8; 32]> {
    let mut key = [0; 32];
    hex::decode_to_slice(headers.get(COMPANION_KEY_HEADER)?, &mut key).ok()?;
    Some(key)
}

fn rejection(error: Option<&str>) -> AuthRejection {
    match error {
        Some("invalid_companion_installation") => {
            AuthRejection::unauthorized("Unknown or removed companion installation")
                .withCode("invalid_companion_installation")
        }
        Some("companion_installation_revoked") => {
            AuthRejection::unauthorized("The player removed this Umapyon")
                .withCode("companion_installation_revoked")
        }
        Some("companion_banned") => {
            AuthRejection::forbidden("This account cannot upload").withCode("companion_banned")
        }
        Some(COMPANION_CLOCK_OFF) => {
            AuthRejection::forbidden("The clock of this PC is wrong").withCode(COMPANION_CLOCK_OFF)
        }
        Some("companion_session_lookup_failed") | None => {
            AuthRejection::badGateway("Authentication backend unavailable")
        }
        Some(_) => AuthRejection::forbidden("Invalid companion signature")
            .withCode("companion_proof_invalid"),
    }
}

/// The signature names a hash. Here it becomes the hash of what is stored.
pub(super) async fn bindBody(request: Request<Body>) -> Result<Request<Body>, AuthRejection> {
    if !isSigned(request.headers()) {
        return Ok(request);
    }

    let (parts, body) = request.into_parts();
    let body = to_bytes(body, BODY_LIMIT)
        .await
        .map_err(|_| AuthRejection::forbidden("The body could not be read"))?;
    let signed_hash = parts
        .headers
        .get(COMPANION_BODY_HASH_HEADER)
        .and_then(|value| value.to_str().ok());
    if signed_hash != Some(hex::encode(Sha256::digest(&body)).as_str()) {
        return Err(
            AuthRejection::forbidden("The body is not the one that was signed")
                .withCode("companion_proof_invalid"),
        );
    }
    Ok(Request::from_parts(parts, Body::from(body)))
}

/// Older companions neither sign this nor wait for it, so it cannot decide anything for them yet.
pub(super) fn logServerCheck(headers: &HeaderMap) {
    if headers.contains_key(COMPANION_SERVER_CHECK_HEADER) && !isOfficialServer(headers) {
        tracing::warn!("unsigned upload from a companion that has not confirmed the game server");
    }
}

fn isOfficialServer(headers: &HeaderMap) -> bool {
    headers
        .get(COMPANION_SERVER_CHECK_HEADER)
        .is_some_and(|value| value == OFFICIAL_SERVER)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{
        extract::State, http::StatusCode, middleware, response::IntoResponse, routing::post, Json,
        Router,
    };
    use serde_json::{json, Value};
    use tower::ServiceExt;
    use uuid::Uuid;

    use super::*;
    use crate::{
        http::{auth::requireAuth, AppState},
        types::companion::SigningConfig,
    };

    type Asked = Arc<Mutex<Vec<(HeaderMap, Value)>>>;

    /// Ingest in front of a backend that gives one fixed answer.
    async fn ingest(answer: Value, status: StatusCode) -> (Router, Asked) {
        ingestFrom(answer, status, None).await
    }

    async fn ingestFrom(
        answer: Value,
        status: StatusCode,
        signed_from: Option<chrono::DateTime<chrono::Utc>>,
    ) -> (Router, Asked) {
        let asked = Asked::default();
        let backend = Router::new()
            .route(
                "/api/auth/verify/internal",
                post(
                    move |State(asked): State<Asked>, headers: HeaderMap, Json(context)| async move {
                        asked.lock().unwrap().push((headers, context));
                        (status, Json(answer)).into_response()
                    },
                ),
            )
            .with_state(asked.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, backend).await });

        let state = AppState {
            db: sqlx::postgres::PgPoolOptions::new()
                .connect_lazy("postgres://unused@127.0.0.1:1/unused")
                .unwrap(),
            auth_backend: AuthBackend {
                client: reqwest::Client::new(),
                base_url: format!("http://{address}"),
            },
            r2: None,
            work_dir: crate::workdir::WorkDir::disabled(),
            career_races_enabled: true,
            signing: SigningConfig::default(),
            crash_webhook_url: None,
            signed_from,
        };
        let app = Router::new()
            .route("/ingest/batch", post(|body: String| async move { body }))
            .route("/ingest/veteran", post(|body: String| async move { body }))
            .route_layer(middleware::from_fn_with_state(state, requireAuth));
        (app, asked)
    }

    fn accepted() -> Value {
        json!({ "valid": true, "credential": "companion_session", "user_id": Uuid::new_v4() })
    }

    async fn upload(
        app: &Router,
        uri: &str,
        server_check: &str,
        sent: &str,
    ) -> (StatusCode, Value) {
        let request = Request::post(uri)
            .header("X-Companion-Key", "ab".repeat(32))
            .header("X-Companion-Proof", "cd")
            .header("X-Companion-Timestamp", "5")
            .header(
                "X-Companion-Body-SHA256",
                hex::encode(Sha256::digest("signed")),
            )
            .header("X-Companion-Server-Verified", server_check)
            .body(Body::from(sent.to_owned()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body =
            serde_json::from_slice(&body).unwrap_or_else(|_| json!(String::from_utf8_lossy(&body)));
        (status, body)
    }

    #[tokio::test]
    async fn aSignedUploadReachesTheHandlerUnchanged() {
        let (app, asked) = ingest(accepted(), StatusCode::OK).await;
        let (status, body) = upload(&app, "/ingest/batch", "official", "signed").await;
        assert_eq!((status, body), (StatusCode::OK, json!("signed")));

        let (headers, context) = asked.lock().unwrap().remove(0);
        for (name, value) in [
            ("X-Companion-Key", "ab".repeat(32).as_str()),
            ("X-Companion-Proof", "cd"),
            ("X-Companion-Timestamp", "5"),
            ("X-Companion-Server-Verified", "official"),
        ] {
            assert_eq!(headers[name], value);
        }
        assert_eq!(context["method"], "POST");
        assert_eq!(context["path"], "/ingest/batch");
    }

    #[tokio::test]
    async fn anotherBodyThanTheSignedOneIsRefused() {
        let (app, _) = ingest(accepted(), StatusCode::OK).await;
        for sent in ["", "signed ", "forged"] {
            let (status, body) = upload(&app, "/ingest/batch", "official", sent).await;
            assert_eq!(status, StatusCode::FORBIDDEN);
            assert_eq!(body["code"], "companion_proof_invalid");
        }
    }

    #[tokio::test]
    async fn umapyonOnlyUploadsBatches() {
        let (app, asked) = ingest(accepted(), StatusCode::OK).await;
        for path in ["/ingest/batch?account_id=1", "/ingest/veteran"] {
            let (status, _) = upload(&app, path, "official", "signed").await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
        }
        assert!(asked.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn oldVersionsAreOutOnceTheTimeHasCome() {
        let hour = chrono::TimeDelta::hours(1);
        let now = chrono::Utc::now();
        for (signed_from, path, expected) in [
            (None, "/ingest/batch", None),
            (Some(now + hour), "/ingest/batch", None),
            (Some(now - hour), "/ingest/batch", Some("companion_outdated")),
            (Some(now - hour), "/ingest/veteran", None),
        ] {
            let (app, _) = ingestFrom(accepted(), StatusCode::OK, signed_from).await;
            let token = format!("uma_cmp_{}", "a".repeat(48));
            let request = Request::post(path)
                .header("X-Companion-Token", token)
                .body(Body::from("old"))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            assert_eq!(body["code"].as_str(), expected, "{path}");
        }
        let (app, _) = ingestFrom(accepted(), StatusCode::OK, Some(now - hour)).await;
        let (status, _) = upload(&app, "/ingest/batch", "official", "signed").await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn onlyTheOfficialServerCounts() {
        let (app, _) = ingest(accepted(), StatusCode::OK).await;
        for check in ["unverified", "", "OFFICIAL", "official, unverified"] {
            let (status, body) = upload(&app, "/ingest/batch", check, "signed").await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{check}");
            assert_eq!(body["code"], "server_unverified");
        }
    }

    #[tokio::test]
    async fn theCompanionLearnsWhyItWasRefused() {
        for (error, status, code) in [
            (
                "invalid_companion_installation",
                StatusCode::UNAUTHORIZED,
                Some("invalid_companion_installation"),
            ),
            (
                "companion_installation_revoked",
                StatusCode::UNAUTHORIZED,
                Some("companion_installation_revoked"),
            ),
            (
                "companion_banned",
                StatusCode::FORBIDDEN,
                Some("companion_banned"),
            ),
            (
                COMPANION_CLOCK_OFF,
                StatusCode::FORBIDDEN,
                Some(COMPANION_CLOCK_OFF),
            ),
            (
                "companion_proof_malformed",
                StatusCode::FORBIDDEN,
                Some("companion_proof_invalid"),
            ),
            (
                "companion_session_lookup_failed",
                StatusCode::BAD_GATEWAY,
                None,
            ),
        ] {
            let answer = json!({ "valid": false, "error": error });
            let (app, _) = ingest(answer, StatusCode::FORBIDDEN).await;
            let (got, body) = upload(&app, "/ingest/batch", "official", "signed").await;
            assert_eq!(got, status, "{error}");
            assert_eq!(body["code"].as_str(), code);
            assert_eq!(body["server_time"].is_i64(), error == COMPANION_CLOCK_OFF);
        }
    }
}
