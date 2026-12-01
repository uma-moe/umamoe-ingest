use serde::Deserialize;

use crate::http::auth::AuthBackend;

// 128 MB cap leaves headroom for large veteran lists.
pub(crate) const BODY_LIMIT: usize = 128 * 1024 * 1024;

#[derive(Clone)]
pub struct AppState {
    pub db: sqlx::PgPool,
    pub auth_backend: AuthBackend,
}

/// Optional query parameters for the ingest endpoint.
#[derive(Debug, Deserialize, Default)]
pub struct VeteranListParams {
    /// Required when the authenticated user has more than one verified linked account.
    pub account_id: Option<String>,
}
