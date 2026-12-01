use axum::{
    body::Bytes,
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use crate::ingest::{self, AppError, IngestResponse, Result, VeteranCharacter};

use super::{auth::AuthenticatedUser, guards::noAuthLeakGuard, AppState};
pub use crate::types::http::VeteranListParams;

pub async fn veteranList(
    State(state): State<AppState>,
    Query(params): Query<VeteranListParams>,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<IngestResponse>> {
    let characters = parseVeterans(&body)?;

    ingest::ingestVeterans(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        &characters,
        false,
    )
    .await
    .map(Json)
}

pub async fn veteranAppend(
    State(state): State<AppState>,
    Query(params): Query<VeteranListParams>,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<IngestResponse>> {
    let characters = parseVeterans(&body)?;

    ingest::ingestVeterans(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        &characters,
        true,
    )
    .await
    .map(Json)
}

fn parseVeterans(body: &[u8]) -> Result<Vec<VeteranCharacter>> {
    let value = noAuthLeakGuard(body)?;
    serde_json::from_value(value).map_err(|e| AppError::BadRequest(format!("Invalid JSON: {}", e)))
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, message) = match &self {
            AppError::Database(err) => {
                tracing::error!("Database error: {:?}", err);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Database error occurred".to_string(),
                )
            }
            AppError::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg.clone()),
            AppError::NotFound(msg) => (StatusCode::NOT_FOUND, msg.clone()),
            AppError::Unauthorized(msg) => (StatusCode::UNAUTHORIZED, msg.clone()),
            AppError::Forbidden(msg) => (StatusCode::FORBIDDEN, msg.clone()),
            AppError::ServiceUnavailable(msg) => (StatusCode::SERVICE_UNAVAILABLE, msg.clone()),
            AppError::Internal(msg) => {
                tracing::error!("Internal error: {}", msg);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal error occurred".to_string(),
                )
            }
        };

        let body = Json(json!({ "error": message, "status": status.as_u16() }));
        (status, body).into_response()
    }
}
