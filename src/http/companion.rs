use axum::{
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::ingest::{self, companion, AppError, Result, VeteranCharacter};
use crate::types::companion::{
    AchievementsIngestRequest, BatchIngestItem, BatchIngestItemResult, BatchIngestRequest,
    BatchIngestResponse, CmCharaStatsIngestRequest, CmResultIngestRequest, CompanionIngestResponse,
    EventRecordIngestRequest, GachaPullsIngestRequest, HeartbeatResponse, LohRankingsIngestRequest,
    LohResultIngestRequest, ProfileIngestRequest, RaceReplayIngestRequest,
    SupportRosterIngestRequest, TraineesIngestRequest, TrainingRunIngestRequest,
    TrainingRunTurnsIngestRequest, TtCutoffIngestRequest, MAX_BATCH_ITEMS,
};

use super::{
    auth::AuthenticatedUser,
    guards::{decodeRequestBody, integrityGuard, noAuthLeakGuard},
    ingest::errorResponseParts,
    AppState,
};
pub use crate::types::http::CompanionQueryParams;

pub async fn profile(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: ProfileIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestProfile(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn supportRoster(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: SupportRosterIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestSupportRoster(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn trainees(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: TraineesIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestTrainees(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn cmResult(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: CmResultIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestCmResult(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn achievements(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: AchievementsIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestAchievements(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn gachaPulls(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: GachaPullsIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestGachaPulls(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn trainingRun(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: TrainingRunIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestTrainingRun(
        &state.db,
        state.r2.as_deref(),
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn trainingRunTurn(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: TrainingRunTurnsIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestTrainingRunTurns(
        &state.db,
        state.r2.as_deref(),
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn raceReplay(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: RaceReplayIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestRaceReplay(
        &state.db,
        state.r2.as_deref(),
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn heartbeat(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<HeartbeatResponse>> {
    integrityGuard(&state.signing, &headers, &body)?;
    let decoded = decodeRequestBody(&headers, &body)?;
    if !decoded.is_empty() {
        let _ = noAuthLeakGuard(&decoded)?;
    }

    companion::getHeartbeat(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
    )
    .await
    .map(Json)
}

pub async fn lohResult(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: LohResultIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestLohResult(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn lohRankings(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: LohRankingsIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestLohRankings(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn ttCutoff(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: TtCutoffIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestTtCutoff(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn cmCharaStats(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: CmCharaStatsIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestCmCharaStats(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn eventRecord(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: EventRecordIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    companion::ingestEventRecord(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn batch(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<BatchIngestResponse>> {
    let req: BatchIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    if req.items.is_empty() {
        return Err(AppError::BadRequest(
            "Batch items list must not be empty".into(),
        ));
    }
    if req.items.len() > MAX_BATCH_ITEMS {
        return Err(AppError::BadRequest(format!(
            "Batch exceeds maximum of {MAX_BATCH_ITEMS} items"
        )));
    }

    let total = req.items.len();
    let mut results = Vec::with_capacity(total);
    let mut succeeded = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;

    for (index, item) in req.items.into_iter().enumerate() {
        let item_id = item.id.clone();
        let kind = item.kind.clone();
        let item_account_id = item.account_id.clone();
        let account_override = item_account_id.as_deref().or(params.account_id.as_deref());

        match executeBatchItem(&state, authenticated.user_id, account_override, item).await {
            Ok((is_skipped, response)) => {
                if is_skipped {
                    skipped += 1;
                } else {
                    succeeded += 1;
                }
                results.push(BatchIngestItemResult {
                    index,
                    id: item_id,
                    kind,
                    ok: true,
                    status: StatusCode::OK.as_u16(),
                    code: None,
                    error: None,
                    account_id: None,
                    response: Some(response),
                });
            }
            Err(err) => {
                failed += 1;
                let (status, code, message, err_account_id) = errorResponseParts(&err);
                results.push(BatchIngestItemResult {
                    index,
                    id: item_id,
                    kind,
                    ok: false,
                    status: status.as_u16(),
                    code,
                    error: Some(message),
                    account_id: err_account_id,
                    response: None,
                });
            }
        }
    }

    let status = if failed == 0 {
        "ok"
    } else if succeeded == 0 && skipped == 0 {
        "error"
    } else {
        "partial"
    };

    Ok(Json(BatchIngestResponse {
        status,
        total,
        succeeded,
        skipped,
        failed,
        results,
    }))
}

fn serializeBatchOk<T: Serialize>(resp: &T) -> Result<serde_json::Value> {
    serde_json::to_value(resp)
        .map_err(|e| AppError::Internal(format!("Failed to serialize batch item response: {e}")))
}

fn parseBatchPayload<T: DeserializeOwned>(payload: serde_json::Value) -> Result<T> {
    serde_json::from_value(payload).map_err(|e| AppError::BadRequest(format!("Invalid JSON: {e}")))
}

async fn executeBatchItem(
    state: &AppState,
    user_id: uuid::Uuid,
    account_id: Option<&str>,
    item: BatchIngestItem,
) -> Result<(bool, serde_json::Value)> {
    match item.kind.as_str() {
        "profile" => {
            let req: ProfileIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestProfile(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "support_roster" => {
            let req: SupportRosterIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestSupportRoster(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "trainees" => {
            let req: TraineesIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestTrainees(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "cm_result" => {
            let req: CmResultIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestCmResult(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "achievements" => {
            let req: AchievementsIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestAchievements(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "gacha_pulls" => {
            let req: GachaPullsIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestGachaPulls(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "training_run" => {
            let req: TrainingRunIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestTrainingRun(
                &state.db,
                state.r2.as_deref(),
                user_id,
                account_id,
                req,
            )
            .await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "training_run_turn" => {
            let req: TrainingRunTurnsIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestTrainingRunTurns(
                &state.db,
                state.r2.as_deref(),
                user_id,
                account_id,
                req,
            )
            .await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "race_replay" => {
            let req: RaceReplayIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestRaceReplay(
                &state.db,
                state.r2.as_deref(),
                user_id,
                account_id,
                req,
            )
            .await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "loh_result" => {
            let req: LohResultIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestLohResult(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "loh_rankings" => {
            let req: LohRankingsIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestLohRankings(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "tt_cutoff" => {
            let req: TtCutoffIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestTtCutoff(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "cm_chara_stats" => {
            let req: CmCharaStatsIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestCmCharaStats(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "event_record" => {
            let req: EventRecordIngestRequest = parseBatchPayload(item.payload)?;
            let resp = companion::ingestEventRecord(&state.db, user_id, account_id, req).await?;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "veterans" => {
            let chars: Vec<VeteranCharacter> = parseBatchPayload(item.payload)?;
            let resp =
                ingest::ingestVeterans(&state.db, user_id, account_id, &chars, false).await?;
            Ok((false, serializeBatchOk(&resp)?))
        }
        "veterans_append" => {
            let chars: Vec<VeteranCharacter> = parseBatchPayload(item.payload)?;
            let resp = ingest::ingestVeterans(&state.db, user_id, account_id, &chars, true).await?;
            Ok((false, serializeBatchOk(&resp)?))
        }
        unknown => Err(AppError::BadRequest(format!(
            "Unknown batch item type: {unknown}"
        ))),
    }
}

fn guardAndDeserialize<T: DeserializeOwned>(
    state: &AppState,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<T> {
    integrityGuard(&state.signing, headers, body)?;
    let decoded = decodeRequestBody(headers, body)?;
    let value = noAuthLeakGuard(&decoded)?;
    serde_json::from_value(value).map_err(|e| AppError::BadRequest(format!("Invalid JSON: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::auth::AuthBackend;
    use crate::types::companion::SigningConfig;
    use flate2::{write::GzEncoder, Compression};
    use std::io::Write;
    use uuid::Uuid;

    fn testState() -> AppState {
        AppState {
            db: sqlx::PgPool::connect_lazy("postgres://localhost/unused").unwrap(),
            auth_backend: AuthBackend::fromEnv(),
            r2: None,
            signing: SigningConfig::default(),
        }
    }

    #[tokio::test]
    async fn guardAndDeserializeSupportsGzipBodiesAndRejectsAuthLeaksInsideGzip() {
        let state = testState();
        let json_bytes = br#"{"term_id":1,"team_class":6,"border_line":{"keep_rank":4000}}"#;
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(json_bytes).unwrap();
        let gz = enc.finish().unwrap();

        let mut headers = HeaderMap::new();
        headers.insert("Content-Encoding", "gzip".parse().unwrap());

        let parsed: TtCutoffIngestRequest = guardAndDeserialize(&state, &headers, &gz).unwrap();
        assert_eq!(parsed.term_id, 1);
        assert_eq!(parsed.team_class, 6);

        let leak = br#"{"items":[{"type":"profile","payload":{"auth_key":"secret"}}]}"#;
        let mut leak_enc = GzEncoder::new(Vec::new(), Compression::default());
        leak_enc.write_all(leak).unwrap();
        let leak_gz = leak_enc.finish().unwrap();
        let err =
            guardAndDeserialize::<BatchIngestRequest>(&state, &headers, &leak_gz).unwrap_err();
        assert!(matches!(err, AppError::BadRequest(_)));
    }

    #[tokio::test]
    async fn batchValidatesCountAndReportsUnknownItemTypesPerItem() {
        let state = testState();
        let user = AuthenticatedUser {
            user_id: Uuid::nil(),
        };

        let empty_err = batch(
            State(state.clone()),
            Query(CompanionQueryParams::default()),
            HeaderMap::new(),
            user.clone(),
            Bytes::from_static(br#"{"items":[]}"#),
        )
        .await
        .unwrap_err();
        assert!(matches!(empty_err, AppError::BadRequest(_)));

        let too_many: Vec<serde_json::Value> = (0..=MAX_BATCH_ITEMS)
            .map(|i| serde_json::json!({"id": format!("{i}"), "type": "unknown", "payload": {}}))
            .collect();
        let over_err = batch(
            State(state.clone()),
            Query(CompanionQueryParams::default()),
            HeaderMap::new(),
            user.clone(),
            Bytes::from(serde_json::json!({ "items": too_many }).to_string()),
        )
        .await
        .unwrap_err();
        assert!(matches!(over_err, AppError::BadRequest(_)));

        let Json(resp) = batch(
            State(state),
            Query(CompanionQueryParams::default()),
            HeaderMap::new(),
            user,
            Bytes::from_static(
                br#"{"items":[{"id":"evt-1","type":"not_a_real_type","payload":{}}]}"#,
            ),
        )
        .await
        .unwrap();
        assert_eq!(resp.status, "error");
        assert_eq!(resp.total, 1);
        assert_eq!(resp.failed, 1);
        assert_eq!(resp.succeeded, 0);
        assert_eq!(resp.results[0].id.as_deref(), Some("evt-1"));
        assert!(!resp.results[0].ok);
        assert_eq!(resp.results[0].status, 400);
        assert!(resp.results[0]
            .error
            .as_deref()
            .unwrap()
            .contains("Unknown batch item type"));
    }
}
