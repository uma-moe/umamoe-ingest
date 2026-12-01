//! Layer 3 of the zero-auth pipeline: the two in-RAM request guards.
//!
//! - [`no_auth_leak_guard`]: reject any JSON body whose keys name a credential
//!   before a handler (and so any SQL transaction) sees it.
//! - [`integrity_guard`]: reject unsigned payloads when a signing key is
//!   configured, before anything downstream runs.
//!
//! Both run before [`crate::auth::require_auth`]'s backend callout, so a
//! tampered or leaky request never costs a network round-trip.

pub mod integrity_guard;
pub mod no_auth_leak_guard;

#[cfg(test)]
mod route_tests {
    use axum::{body::Body, http::StatusCode, middleware, routing::post, Router};
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    use tower::ServiceExt;

    use super::integrity_guard::{integrity_guard, IntegrityKey, INTEGRITY_HEADER};
    use super::no_auth_leak_guard::no_auth_leak_guard;

    const KEY: &[u8] = &[7u8; 32];
    type HmacSha256 = Hmac<Sha256>;

    /// The guard stack exactly as `main` wires it: integrity, then the leak
    /// guard, then a handler that answers 200.
    fn router(key: Option<Vec<u8>>) -> Router {
        Router::new()
            .route("/ingest/thing", post(|| async { "ok" }))
            .route_layer(middleware::from_fn(no_auth_leak_guard))
            .route_layer(middleware::from_fn_with_state(IntegrityKey(key), integrity_guard))
    }

    fn sign(body: &[u8]) -> String {
        let mut mac = HmacSha256::new_from_slice(KEY).expect("test key is 32 bytes");
        mac.update(body);
        format!("v1={}", hex::encode(mac.finalize().into_bytes()))
    }

    fn post_body(body: &'static str, signature: Option<String>) -> axum::http::Request<Body> {
        let mut builder = axum::http::Request::post("/ingest/thing");
        if let Some(signature) = signature {
            builder = builder.header(INTEGRITY_HEADER, signature);
        }
        builder.body(Body::from(body)).expect("static test request builds")
    }

    #[tokio::test]
    async fn a_signed_clean_body_reaches_the_handler() {
        let body = "{\"fan_count\":9}";
        let response = router(Some(KEY.to_vec()))
            .oneshot(post_body(body, Some(sign(body.as_bytes()))))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn an_unsigned_body_is_403_without_touching_the_handler() {
        let response = router(Some(KEY.to_vec()))
            .oneshot(post_body("{}", None))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn a_tampered_signature_is_403() {
        let body = "{\"fan_count\":9}";
        let forged = sign(b"{\"fan_count\":8}");
        let response = router(Some(KEY.to_vec()))
            .oneshot(post_body(body, Some(forged)))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn a_credential_key_is_400_even_when_signed() {
        let body = "{\"sessionId\":\"abc\"}";
        let response = router(Some(KEY.to_vec()))
            .oneshot(post_body(body, Some(sign(body.as_bytes()))))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn an_unset_key_leaves_only_the_leak_guard() {
        let body = "{\"fan_count\":9}";
        let response = router(None)
            .oneshot(post_body(body, None))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
}
