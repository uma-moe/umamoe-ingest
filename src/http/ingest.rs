use axum::{
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use crate::ingest::{self, AppError, IngestResponse, Result, VeteranCharacter};

use super::{
    auth::AuthenticatedUser,
    guards::{decodeRequestBody, noAuthLeakGuard},
    AppState,
};
pub use crate::types::http::VeteranListParams;

pub async fn veteranList(
    State(state): State<AppState>,
    Query(params): Query<VeteranListParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<IngestResponse>> {
    let characters = parseVeterans(&headers, &body)?;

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
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<IngestResponse>> {
    let characters = parseVeterans(&headers, &body)?;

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

fn parseVeterans(headers: &HeaderMap, body: &[u8]) -> Result<Vec<VeteranCharacter>> {
    let decoded = decodeRequestBody(headers, body)?;
    let value = noAuthLeakGuard(&decoded)?;
    serde_json::from_value(value).map_err(|e| AppError::BadRequest(format!("Invalid JSON: {}", e)))
}

pub(crate) fn errorResponseParts(
    err: &AppError,
) -> (StatusCode, Option<&'static str>, String, Option<String>) {
    match err {
        AppError::Database(db_err) => {
            tracing::error!("Database error: {:?}", db_err);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
                "Database error occurred".to_string(),
                None,
            )
        }
        AppError::BadRequest(msg) => (StatusCode::BAD_REQUEST, None, msg.clone(), None),
        AppError::NotFound(msg) => (StatusCode::NOT_FOUND, None, msg.clone(), None),
        AppError::Unauthorized(msg) => (StatusCode::UNAUTHORIZED, None, msg.clone(), None),
        AppError::Forbidden(msg) => (StatusCode::FORBIDDEN, None, msg.clone(), None),
        AppError::UploadRefused { code, message } => {
            (StatusCode::FORBIDDEN, Some(code), message.clone(), None)
        }
        AppError::AccountNotLinked {
            message,
            account_id,
        } => (
            StatusCode::FORBIDDEN,
            Some("account_not_linked"),
            message.clone(),
            account_id.clone(),
        ),
        AppError::PayloadTooLarge(msg) => (
            StatusCode::PAYLOAD_TOO_LARGE,
            Some("payload_too_large"),
            msg.clone(),
            None,
        ),
        AppError::UnsupportedMediaType(msg) => (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Some("unsupported_content_encoding"),
            msg.clone(),
            None,
        ),
        AppError::ServiceUnavailable(msg) => {
            (StatusCode::SERVICE_UNAVAILABLE, None, msg.clone(), None)
        }
        AppError::Internal(msg) => {
            tracing::error!("Internal error: {}", msg);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
                "Internal error occurred".to_string(),
                None,
            )
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code, message, account_id) = errorResponseParts(&self);
        let mut payload = json!({ "error": message, "status": status.as_u16() });
        if let Some(map) = payload.as_object_mut() {
            if let Some(code) = code {
                map.insert("code".to_string(), json!(code));
            }
            if let Some(account_id) = account_id {
                map.insert("account_id".to_string(), json!(account_id));
            }
        }
        (status, Json(payload)).into_response()
    }
}
