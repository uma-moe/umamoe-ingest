use axum::{
    extract::DefaultBodyLimit,
    middleware,
    routing::{get, post},
    Json, Router,
};
use serde_json::json;
use tower_http::{cors::CorsLayer, trace::TraceLayer};

pub use crate::types::http::AppState;
use crate::types::http::BODY_LIMIT;

pub mod auth;
pub mod companion;
pub mod guards;
pub mod ingest;

pub fn createRouter(state: AppState) -> Router {
    let protected_routes = Router::new()
        .route("/ingest/veteran", post(ingest::veteranList))
        .route("/ingest/veteran/append", post(ingest::veteranAppend))
        .route("/ingest/profile", post(companion::profile))
        .route("/ingest/support-roster", post(companion::supportRoster))
        .route("/ingest/trainees", post(companion::trainees))
        .route("/ingest/cm-result", post(companion::cmResult))
        .route("/ingest/achievements", post(companion::achievements))
        .route("/ingest/gacha-pulls", post(companion::gachaPulls))
        .route("/ingest/training-run", post(companion::trainingRun))
        .route(
            "/ingest/training-run/turn",
            post(companion::trainingRunTurn),
        )
        .route("/ingest/race-replay", post(companion::raceReplay))
        .route("/ingest/companion/heartbeat", post(companion::heartbeat))
        .route("/ingest/loh-result", post(companion::lohResult))
        .route("/ingest/loh-rankings", post(companion::lohRankings))
        .route("/ingest/tt-cutoff", post(companion::ttCutoff))
        .route("/ingest/cm-chara-stats", post(companion::cmCharaStats))
        .route("/ingest/event-record", post(companion::eventRecord))
        .route("/ingest/economy", post(companion::economy))
        .route("/ingest/play-rewards", post(companion::playRewards))
        .route("/ingest/batch", post(companion::batch))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::requireAuth,
        ));

    Router::new()
        .route("/health", get(health))
        .route("/ingest/crash-report", post(companion::crashReport))
        .merge(protected_routes)
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn health() -> Json<serde_json::Value> {
    Json(json!({ "status": "ok" }))
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{to_bytes, Body, Bytes},
        extract::{Query, State},
        http::{HeaderMap, Request, StatusCode},
        response::IntoResponse,
    };
    use tower::ServiceExt;
    use uuid::Uuid;

    use crate::types::companion::SigningConfig;

    use super::*;

    #[tokio::test]
    async fn preservesRoutesAuthenticationAndUploadErrors() {
        let state = AppState {
            db: sqlx::PgPool::connect_lazy("postgres://localhost/unused").unwrap(),
            auth_backend: auth::AuthBackend::fromEnv(),
            r2: None,
            work_dir: crate::workdir::WorkDir::disabled(),
            career_races_enabled: true,
            signing: SigningConfig::default(),
            crash_webhook_url: None,
            signed_from: None,
        };
        let app = createRouter(state.clone());
        let response = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), 1024).await.unwrap(),
            r#"{"status":"ok"}"#
        );

        for path in [
            "/ingest/veteran",
            "/ingest/veteran/append",
            "/ingest/profile",
            "/ingest/support-roster",
            "/ingest/trainees",
            "/ingest/cm-result",
            "/ingest/achievements",
            "/ingest/gacha-pulls",
            "/ingest/training-run",
            "/ingest/training-run/turn",
            "/ingest/race-replay",
            "/ingest/companion/heartbeat",
            "/ingest/loh-result",
            "/ingest/loh-rankings",
            "/ingest/tt-cutoff",
            "/ingest/cm-chara-stats",
            "/ingest/event-record",
            "/ingest/economy",
            "/ingest/play-rewards",
            "/ingest/batch",
        ] {
            let response = app
                .clone()
                .oneshot(Request::post(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }

        // Crash reports do not require user session auth (signed by companion HMAC instead).
        let crash_bad = app
            .clone()
            .oneshot(
                Request::post("/ingest/crash-report")
                    .body(Body::from("not json"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(crash_bad.status(), StatusCode::BAD_REQUEST);

        // Invalid uploads must fail before opening a database transaction.
        for append in [false, true] {
            for (body, message) in [
                ("not json", "Invalid JSON:"),
                ("[{}]", "Invalid JSON: missing field `trained_chara_id`"),
                ("[]", "Veteran list must not be empty"),
                (
                    r#"[{"trained_chara_id":1},{"trained_chara_id":1}]"#,
                    "Duplicate trained_chara_id 1 in upload",
                ),
            ] {
                let params = Query(ingest::VeteranListParams::default());
                let user = auth::AuthenticatedUser {
                    user_id: Uuid::nil(),
                    installation: None,
                };
                let result = if append {
                    ingest::veteranAppend(
                        State(state.clone()),
                        params,
                        HeaderMap::new(),
                        user,
                        Bytes::from(body),
                    )
                    .await
                } else {
                    ingest::veteranList(
                        State(state.clone()),
                        params,
                        HeaderMap::new(),
                        user,
                        Bytes::from(body),
                    )
                    .await
                };
                let response = result.unwrap_err().into_response();
                assert_eq!(response.status(), StatusCode::BAD_REQUEST);
                let body = to_bytes(response.into_body(), 1024).await.unwrap();
                let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(body["status"], 400);
                assert!(body["error"].as_str().unwrap().starts_with(message));
            }
        }

        // Structured AppError serialization for account_not_linked, payload_too_large, and unsupported encoding.
        let unlinked = crate::ingest::AppError::AccountNotLinked {
            message: "No verified linked account.".into(),
            account_id: Some("280420104509".into()),
        }
        .into_response();
        assert_eq!(unlinked.status(), StatusCode::FORBIDDEN);
        let unlinked_body: serde_json::Value =
            serde_json::from_slice(&to_bytes(unlinked.into_body(), 1024).await.unwrap()).unwrap();
        assert_eq!(unlinked_body["code"], "account_not_linked");
        assert_eq!(unlinked_body["account_id"], "280420104509");
        assert_eq!(unlinked_body["status"], 403);

        let too_large = crate::ingest::AppError::PayloadTooLarge("too big".into()).into_response();
        assert_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let too_large_body: serde_json::Value =
            serde_json::from_slice(&to_bytes(too_large.into_body(), 1024).await.unwrap()).unwrap();
        assert_eq!(too_large_body["code"], "payload_too_large");

        let unsupported =
            crate::ingest::AppError::UnsupportedMediaType("bad encoding".into()).into_response();
        assert_eq!(unsupported.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        let unsupported_body: serde_json::Value =
            serde_json::from_slice(&to_bytes(unsupported.into_body(), 1024).await.unwrap())
                .unwrap();
        assert_eq!(unsupported_body["code"], "unsupported_content_encoding");
    }
}
