use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::Deserialize;

use crate::{
    http::auth::AuthBackend, r2::R2Client, types::companion::SigningConfig, workdir::WorkDir,
};

// 128 MB cap leaves headroom for large veteran lists.
pub(crate) const BODY_LIMIT: usize = 128 * 1024 * 1024;

#[derive(Clone)]
pub struct AppState {
    pub db: sqlx::PgPool,
    pub auth_backend: AuthBackend,
    pub r2: Option<Arc<R2Client>>,
    pub work_dir: WorkDir,
    pub career_races_enabled: bool,
    pub signing: SigningConfig,
    pub crash_webhook_url: Option<String>,
    /// From this time on, only uploads signed by Umapyon are taken.
    pub signed_from: Option<DateTime<Utc>>,
}

/// Optional query parameters for the ingest endpoint.
#[derive(Debug, Deserialize, Default)]
pub struct VeteranListParams {
    /// Required when the authenticated user has more than one verified linked account.
    pub account_id: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct CompanionQueryParams {
    /// Required when the authenticated user has more than one verified linked account.
    pub account_id: Option<String>,
}
