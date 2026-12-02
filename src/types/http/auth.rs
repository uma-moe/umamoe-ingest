use axum::http::{HeaderName, HeaderValue, StatusCode};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const DEFAULT_BACKEND_INTERNAL_BASE: &str = "http://umamoe-backend:3201";

#[derive(Debug, Clone)]
pub struct AuthBackend {
    client: reqwest::Client,
    base_url: String,
}

#[derive(Debug, Clone)]
pub struct AuthContext {
    pub user_id: Option<Uuid>,
}

/// Extractor for handlers that need an authenticated backend user.
#[derive(Debug, Clone)]
pub struct AuthenticatedUser {
    pub user_id: Uuid,
}

#[derive(Debug)]
pub struct AuthRejection {
    message: String,
    status: StatusCode,
}

#[derive(Debug, Deserialize)]
struct VerifyInternalResponse {
    valid: bool,
    credential: Option<String>,
    message: Option<String>,
    error: Option<String>,
    user_id: Option<Uuid>,
    sub: Option<Uuid>,
    api_key: Option<ApiKeyVerify>,
    browser_proof: Option<BrowserProofVerify>,
    companion_session: Option<CompanionSessionVerify>,
}

#[derive(Debug, Deserialize)]
struct ApiKeyVerify {
    user_id: Uuid,
}

#[derive(Debug, Deserialize)]
struct BrowserProofVerify {
    user_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
struct CompanionSessionVerify {
    #[allow(dead_code)]
    session_id: Uuid,
    user_id: Uuid,
}

#[derive(Debug)]
enum AuthDecision {
    Allow(AuthContext),
    Bootstrap(Vec<(HeaderName, HeaderValue)>),
    Reject(AuthRejection),
}

const MAX_BODY_PREVIEW_CHARS: usize = 256;

pub const BROWSER_PROOF_COOKIE: &str = "uma_browser_proof";
pub const BROWSER_WARMUP_COOKIE: &str = "uma_browser_warmup";
pub const BROWSER_PROOF_HEADER: &str = "X-Browser-Proof";
pub const BROWSER_PROOF_TTL_HEADER: &str = "X-Browser-Proof-TTL";
pub const BROWSER_PROOF_SOURCE_HEADER: &str = "X-Browser-Proof-Source";
pub const COMPANION_TOKEN_HEADER: &str = "X-Companion-Token";
pub const API_KEY_HEADER: &str = "X-API-Key";
pub const API_TOKEN_HEADER: &str = "X-API-Token";
pub const AUTHORIZATION_HEADER: &str = "Authorization";

#[derive(Debug, Clone, Serialize)]
pub struct AuthRequestContext {
    pub method: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub referer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_ip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warmup_marker: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub record_usage: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct BrowserProofRequest<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub referer: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_ip: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warmup_marker: Option<&'a str>,
}

#[derive(Debug)]
pub enum Credential<'a> {
    ApiCredential {
        header_name: &'static str,
        value: &'a str,
    },
    BrowserProof(&'a str),
}
