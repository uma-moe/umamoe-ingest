use async_trait::async_trait;
use axum::{
    body::Body,
    extract::{FromRequestParts, State},
    http::{request::Parts, HeaderMap, Method, Request, Uri},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Utc};
use serde_json::json;

use super::AppState;

mod backend;
mod headers;
mod installation;

// Keep declarations under types/ without exposing private authentication fields.
include!("../../types/http/auth.rs");

use AuthRequestContext as RequestContext;

impl AuthRejection {
    fn unauthorized(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: StatusCode::UNAUTHORIZED,
            code: None,
        }
    }

    fn forbidden(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: StatusCode::FORBIDDEN,
            code: None,
        }
    }

    fn badGateway(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: StatusCode::BAD_GATEWAY,
            code: None,
        }
    }

    fn withCode(mut self, code: &'static str) -> Self {
        self.code = Some(code);
        self
    }
}

impl IntoResponse for AuthRejection {
    fn into_response(self) -> Response {
        let mut body = json!({ "error": self.message, "status": self.status.as_u16() });
        if let Some(code) = self.code {
            body["code"] = json!(code);
        }
        if self.code == Some(COMPANION_CLOCK_OFF) {
            body["server_time"] = json!(Utc::now().timestamp());
        }
        (self.status, Json(body)).into_response()
    }
}

#[async_trait]
impl FromRequestParts<AppState> for AuthenticatedUser {
    type Rejection = AuthRejection;

    async fn from_request_parts(
        parts: &mut Parts,
        _state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let context = parts
            .extensions
            .get::<AuthContext>()
            .ok_or_else(|| AuthRejection::unauthorized("Missing authentication context"))?;

        let user_id = context.user_id.ok_or_else(|| {
            AuthRejection::forbidden("Authenticated credential did not identify a user")
        })?;

        Ok(Self {
            user_id,
            installation: context.installation,
        })
    }
}

pub async fn requireAuth(
    State(state): State<AppState>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    match authorizeRequest(
        &state.auth_backend,
        request.method(),
        request.uri(),
        request.headers(),
    )
    .await
    {
        AuthDecision::Allow(context) => {
            let path = request.uri().path();
            if context.installation.is_none() && isPhasedOut(state.signed_from, path) {
                return AuthRejection::forbidden(
                    "This version of Umapyon is too old. Update it to keep uploading",
                )
                .withCode("companion_outdated")
                .into_response();
            }
            request.extensions_mut().insert(context);
            match installation::bindBody(request).await {
                Ok(request) => next.run(request).await,
                Err(rejection) => rejection.into_response(),
            }
        }
        AuthDecision::Bootstrap(headers) => {
            let mut response = next.run(request).await;
            for (name, value) in headers {
                response.headers_mut().append(name, value);
            }
            response
        }
        AuthDecision::Reject(rejection) => rejection.into_response(),
    }
}

/// Fails on a typo, because old versions could otherwise keep uploading unnoticed.
pub fn signedFrom(text: Option<&str>) -> Result<Option<DateTime<Utc>>, chrono::ParseError> {
    text.map(str::trim)
        .filter(|text| !text.is_empty())
        .map(|text| DateTime::parse_from_rfc3339(text).map(|from| from.to_utc()))
        .transpose()
}

fn isPhasedOut(signed_from: Option<DateTime<Utc>>, path: &str) -> bool {
    signed_from.is_some_and(|from| Utc::now() >= from) && !UNSIGNED_PATHS.contains(&path)
}

async fn authorizeRequest(
    backend: &AuthBackend,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> AuthDecision {
    let context = buildContext(method, uri, headers);
    logAuthRequest(&context, headers);

    if installation::isSigned(headers) {
        return installation::authorize(backend, context, headers).await;
    }

    if let Some(companion_token) = headers::extractCompanionToken(headers) {
        installation::logServerCheck(headers);
        tracing::info!(
            method = %context.method,
            path = %context.path,
            host = context.host.as_deref().unwrap_or("<none>"),
            token_len = companion_token.len(),
            "Verifying ingest request with companion session token"
        );
        return match backend.verifyCompanionToken(context, companion_token).await {
            Ok(response)
                if response.valid
                    && response.credential.as_deref() == Some("companion_session") =>
            {
                let user_id = response.userId();
                if user_id.is_none() {
                    tracing::warn!(
                        credential = response.credential.as_deref().unwrap_or("<none>"),
                        message = response.message.as_deref().unwrap_or("<none>"),
                        error = response.error.as_deref().unwrap_or("<none>"),
                        "Backend accepted companion session without user_id"
                    );
                }
                AuthDecision::Allow(AuthContext {
                    user_id,
                    installation: None,
                })
            }
            Ok(response) => {
                tracing::warn!(
                    valid = response.valid,
                    credential = response.credential.as_deref().unwrap_or("<none>"),
                    message = response.message.as_deref().unwrap_or("<none>"),
                    error = response.error.as_deref().unwrap_or("<none>"),
                    has_user_id = response.userId().is_some(),
                    "Backend rejected companion session token for ingest request"
                );
                if response.error.as_deref() == Some("companion_session_scope_denied") {
                    AuthDecision::Reject(AuthRejection::forbidden("Companion session scope denied"))
                } else {
                    AuthDecision::Reject(AuthRejection::unauthorized(
                        "Invalid companion session token",
                    ))
                }
            }
            Err(err) => {
                tracing::error!("Backend companion session verification failed: {err:?}");
                AuthDecision::Reject(AuthRejection::badGateway(
                    "Authentication backend unavailable",
                ))
            }
        };
    }

    if let Some(bearer_token) = headers::extractBearerToken(headers) {
        tracing::info!(
            method = %context.method,
            path = %context.path,
            host = context.host.as_deref().unwrap_or("<none>"),
            token_len = bearer_token.len(),
            "Verifying ingest request with bearer token"
        );
        return match backend.verifyBearerToken(context, bearer_token).await {
            Ok(response)
                if response.valid
                    && matches!(
                        response.credential.as_deref(),
                        Some("bearer" | "companion_session")
                    ) =>
            {
                let user_id = response.userId();
                if user_id.is_none() {
                    tracing::warn!(
                        credential = response.credential.as_deref().unwrap_or("<none>"),
                        message = response.message.as_deref().unwrap_or("<none>"),
                        error = response.error.as_deref().unwrap_or("<none>"),
                        "Backend accepted bearer token without user_id"
                    );
                }
                AuthDecision::Allow(AuthContext {
                    user_id,
                    installation: None,
                })
            }
            Ok(response) => {
                tracing::warn!(
                    valid = response.valid,
                    credential = response.credential.as_deref().unwrap_or("<none>"),
                    message = response.message.as_deref().unwrap_or("<none>"),
                    error = response.error.as_deref().unwrap_or("<none>"),
                    has_user_id = response.userId().is_some(),
                    "Backend rejected bearer token for ingest request"
                );
                if response.error.as_deref() == Some("companion_session_scope_denied") {
                    AuthDecision::Reject(AuthRejection::forbidden("Companion session scope denied"))
                } else {
                    AuthDecision::Reject(AuthRejection::unauthorized("Invalid bearer token"))
                }
            }
            Err(err) => {
                tracing::error!("Backend bearer token verification failed: {err:?}");
                AuthDecision::Reject(AuthRejection::badGateway(
                    "Authentication backend unavailable",
                ))
            }
        };
    }

    if let Some(api_credential) = headers::extractApiCredential(headers) {
        let (header_name, value) = match api_credential {
            Credential::ApiCredential { header_name, value } => (header_name, value.to_owned()),
            Credential::BrowserProof(_) => unreachable!("API extractor cannot return proof"),
        };
        tracing::info!(
            method = %context.method,
            path = %context.path,
            host = context.host.as_deref().unwrap_or("<none>"),
            header_name,
            token_len = value.len(),
            "Verifying ingest request with API credential"
        );
        return match backend
            .verifyApiCredential(context, header_name, value)
            .await
        {
            Ok(response) if response.valid => AuthDecision::Allow(AuthContext {
                user_id: response.userId(),
                installation: None,
            }),
            Ok(response) => {
                tracing::warn!(
                    valid = response.valid,
                    credential = response.credential.as_deref().unwrap_or("<none>"),
                    message = response.message.as_deref().unwrap_or("<none>"),
                    error = response.error.as_deref().unwrap_or("<none>"),
                    has_user_id = response.userId().is_some(),
                    "Backend rejected API credential for ingest request"
                );
                AuthDecision::Reject(AuthRejection::unauthorized("Invalid API credential"))
            }
            Err(err) => {
                tracing::error!("Backend API credential verification failed: {err:?}");
                AuthDecision::Reject(AuthRejection::badGateway(
                    "Authentication backend unavailable",
                ))
            }
        };
    }

    if let Some(browser_proof) = headers::extractBrowserProof(headers) {
        tracing::info!(
            method = %context.method,
            path = %context.path,
            host = context.host.as_deref().unwrap_or("<none>"),
            proof_len = browser_proof.len(),
            "Verifying ingest request with browser proof"
        );
        return match backend.verifyBrowserProof(context, browser_proof).await {
            Ok(response)
                if response.valid && response.credential.as_deref() == Some("browser_proof") =>
            {
                AuthDecision::Allow(AuthContext {
                    user_id: response.userId(),
                    installation: None,
                })
            }
            Ok(response) => {
                tracing::warn!(
                    valid = response.valid,
                    credential = response.credential.as_deref().unwrap_or("<none>"),
                    message = response.message.as_deref().unwrap_or("<none>"),
                    error = response.error.as_deref().unwrap_or("<none>"),
                    has_user_id = response.userId().is_some(),
                    "Backend rejected browser proof for ingest request"
                );
                AuthDecision::Reject(AuthRejection::forbidden("Invalid browser proof"))
            }
            Err(err) => {
                tracing::error!("Backend browser proof verification failed: {err:?}");
                AuthDecision::Reject(AuthRejection::badGateway(
                    "Authentication backend unavailable",
                ))
            }
        };
    }

    if method == Method::GET || method == Method::HEAD {
        tracing::info!(
            method = %context.method,
            path = %context.path,
            host = context.host.as_deref().unwrap_or("<none>"),
            "Requesting browser proof bootstrap for safe ingest request"
        );
        return match backend.requestBrowserProof(context).await {
            Ok(headers) => AuthDecision::Bootstrap(headers),
            Err(err) => {
                tracing::error!("Backend browser proof bootstrap failed: {err:?}");
                AuthDecision::Reject(AuthRejection::forbidden("Browser proof required"))
            }
        };
    }

    AuthDecision::Reject(AuthRejection::forbidden(
        "API credential or browser proof required",
    ))
}

fn buildContext(method: &Method, uri: &Uri, headers: &HeaderMap) -> RequestContext {
    let path = uri
        .path_and_query()
        .map(|path| path.as_str())
        .unwrap_or_else(|| uri.path());

    headers::requestContext(headers, method, path)
}

fn logAuthRequest(context: &RequestContext, headers: &HeaderMap) {
    tracing::info!(
        method = %context.method,
        path = %context.path,
        origin = context.origin.as_deref().unwrap_or("<none>"),
        referer = context.referer.as_deref().unwrap_or("<none>"),
        host = context.host.as_deref().unwrap_or("<none>"),
        has_authorization = headers.contains_key(AUTHORIZATION_HEADER),
        has_companion_token = headers::extractCompanionToken(headers).is_some(),
        has_bearer = headers::extractBearerToken(headers).is_some(),
        has_api_credential = headers::extractApiCredential(headers).is_some(),
        has_browser_proof = headers::extractBrowserProof(headers).is_some(),
        "Ingest auth request"
    );
}

#[cfg(test)]
mod tests {
    use super::{buildContext, headers, signedFrom, CompanionSessionVerify, VerifyInternalResponse};
    use axum::http::{HeaderMap, HeaderValue, Method, Uri};
    use uuid::Uuid;

    #[test]
    fn extractsBearerToken() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "Authorization",
            HeaderValue::from_static("Bearer user-session-token"),
        );

        assert_eq!(
            headers::extractBearerToken(&headers),
            Some("user-session-token")
        );
    }

    #[test]
    fn buildContextUsesPublicForwardedHostAndTracksApiUsage() {
        let mut headers = HeaderMap::new();
        headers.insert("X-API-Token", HeaderValue::from_static("uma_t_test"));
        headers.insert("X-Forwarded-Host", HeaderValue::from_static("uma.moe"));
        headers.insert("Host", HeaderValue::from_static("umamoe-ingest"));

        let context = buildContext(
            &Method::POST,
            &Uri::from_static("/ingest/veteran?source=frontend"),
            &headers,
        );

        assert_eq!(context.method, "POST");
        assert_eq!(context.path, "/ingest/veteran?source=frontend");
        assert_eq!(context.host.as_deref(), Some("uma.moe"));
        assert_eq!(context.record_usage, Some(true));
    }

    #[test]
    fn buildContextOmitsInternalHostWithoutBrowserContext() {
        let mut headers = HeaderMap::new();
        headers.insert("Host", HeaderValue::from_static("umamoe-ingest"));

        let context = buildContext(
            &Method::POST,
            &Uri::from_static("/ingest/veteran"),
            &headers,
        );

        assert_eq!(context.origin, None);
        assert_eq!(context.referer, None);
        assert_eq!(context.host, None);
        assert_eq!(context.record_usage, None);
    }

    #[test]
    fn extractsCompanionTokenAndResolvesUserId() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "X-Companion-Token",
            HeaderValue::from_static("  uma_cmp_testtoken1234567890  "),
        );
        assert_eq!(
            headers::extractCompanionToken(&headers),
            Some("uma_cmp_testtoken1234567890")
        );

        let uid = Uuid::new_v4();
        let resp = VerifyInternalResponse {
            valid: true,
            credential: Some("companion_session".to_string()),
            message: None,
            error: None,
            user_id: None,
            sub: None,
            api_key: None,
            browser_proof: None,
            companion_session: Some(CompanionSessionVerify {
                session_id: Uuid::new_v4(),
                user_id: uid,
            }),
        };
        assert_eq!(resp.userId(), Some(uid));
    }

    #[test]
    fn aBrokenStartTimeIsNoticed() {
        for empty in [None, Some(""), Some("  ")] {
            assert_eq!(signedFrom(empty), Ok(None));
        }
        assert!(signedFrom(Some(" 2027-01-10T00:00:00Z "))
            .unwrap()
            .is_some());
        for broken in ["2027-01-10", "soon", "10.01.2027"] {
            assert!(signedFrom(Some(broken)).is_err());
        }
    }
}
