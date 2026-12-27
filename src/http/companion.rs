use std::time::Duration;

use axum::{
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::ingest::{
    self, companion, signature::{noteSignature, verifyUpload}, AppError, Result, VeteranCharacter,
};
use crate::r2::gzipBytes;
use crate::types::companion::{
    AchievementsIngestRequest, BatchIngestItem, BatchIngestItemResult, BatchIngestRequest,
    BatchIngestResponse, CmCharaStatsIngestRequest, CmResultIngestRequest, CompanionIngestResponse,
    CrashReportIngestRequest, CrashReportIngestResponse, EconomyIngestRequest,
    EventRecordIngestRequest, GachaPullsIngestRequest, HeartbeatResponse, LohRankingsIngestRequest,
    LohResultIngestRequest, ProfileIngestRequest, RaceReplayIngestRequest, SignedBatch, SignedRecord,
    SupportRosterIngestRequest, TraineesIngestRequest, TrainingRunIngestRequest,
    TrainingRunTurnsIngestRequest, TtCutoffIngestRequest, MAX_BATCH_ITEMS,
    MAX_CRASH_LOG_TAIL_BYTES, MAX_CRASH_REPORT_BYTES, MAX_CRASH_SUMMARY_BYTES,
    MAX_CRASH_TEXT_BYTES,
};

use super::{
    auth::AuthenticatedUser,
    guards::{decodeRequestBody, decodeRequestBodyWithLimit, integrityGuard, noAuthLeakGuard},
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
    let response = companion::ingestTrainingRun(
        &state.db,
        state.r2.as_deref(),
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await?;
    noteSignature(
        &state.db,
        SignedRecord::Run,
        &response,
        authenticated.installation.is_some(),
    )
    .await;
    Ok(Json(response))
}

pub async fn trainingRunTurn(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: TrainingRunTurnsIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    let response = companion::ingestTrainingRunTurns(
        &state.db,
        state.r2.as_deref(),
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await?;
    noteSignature(
        &state.db,
        SignedRecord::Run,
        &response,
        authenticated.installation.is_some(),
    )
    .await;
    Ok(Json(response))
}

pub async fn raceReplay(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: RaceReplayIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    let response = companion::ingestRaceReplay(
        &state.db,
        state.r2.as_deref(),
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await?;
    noteSignature(
        &state.db,
        SignedRecord::Replay,
        &response,
        authenticated.installation.is_some(),
    )
    .await;
    Ok(Json(response))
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

pub async fn economy(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: EconomyIngestRequest = guardAndDeserialize(&state, &headers, &body)?;
    ingest::economy::ingestEconomy(
        &state.db,
        authenticated.user_id,
        params.account_id.as_deref(),
        req,
    )
    .await
    .map(Json)
}

pub async fn playRewards(
    State(state): State<AppState>,
    Query(params): Query<CompanionQueryParams>,
    headers: HeaderMap,
    authenticated: AuthenticatedUser,
    body: Bytes,
) -> Result<Json<CompanionIngestResponse>> {
    let req: ingest::rewards::RewardRequest = guardAndDeserialize(&state, &headers, &body)?;
    ingest::rewards::ingestRewards(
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
    integrityGuard(&state.signing, &headers, &body)?;
    let decoded = decodeRequestBody(&headers, &body)?;
    let req: BatchIngestRequest = deserialize(noAuthLeakGuard(&decoded)?)?;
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

    let saved_at = match authenticated.installation {
        Some(key) => verifyUploads(&key, &decoded)?,
        None => req.items.iter().map(|_| Ok(None)).collect(),
    };

    let total = req.items.len();
    let mut results = Vec::with_capacity(total);
    let mut succeeded = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;

    for (index, (item, saved_at)) in req.items.into_iter().zip(saved_at).enumerate() {
        let item_id = item.id.clone();
        let kind = item.kind.clone();
        let item_account_id = item.account_id.clone();
        let account_override = item_account_id.as_deref().or(params.account_id.as_deref());

        let outcome = match saved_at {
            Ok(saved_at) => {
                executeBatchItem(&state, &authenticated, account_override, item, saved_at).await
            }
            Err(refusal) => Err(refusal),
        };
        match outcome {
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

/// One answer for every upload, so a changed one does not hold back the others.
fn verifyUploads(key: &[u8; 32], batch: &[u8]) -> Result<Vec<Result<Option<DateTime<Utc>>>>> {
    let batch: SignedBatch<'_> = serde_json::from_slice(batch)
        .map_err(|e| AppError::BadRequest(format!("Invalid JSON: {e}")))?;
    let now = Utc::now();
    Ok(batch
        .items
        .iter()
        .map(|upload| verifyUpload(key, upload, now).map(Some))
        .collect())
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
    authenticated: &AuthenticatedUser,
    account_id: Option<&str>,
    item: BatchIngestItem,
    saved_at: Option<DateTime<Utc>>,
) -> Result<(bool, serde_json::Value)> {
    let user_id = authenticated.user_id;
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
        "play_rewards" => {
            let req = parseBatchPayload(item.payload)?;
            let resp = ingest::rewards::ingestRewards(&state.db, user_id, account_id, req).await?;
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
            noteSignature(&state.db, SignedRecord::Run, &resp, authenticated.installation.is_some()).await;
            Ok((resp.skipped, serializeBatchOk(&resp)?))
        }
        "training_run_turn" => {
            let mut req: TrainingRunTurnsIngestRequest = parseBatchPayload(item.payload)?;
            req.seen_at = saved_at;
            let resp = companion::ingestTrainingRunTurns(
                &state.db,
                state.r2.as_deref(),
                user_id,
                account_id,
                req,
            )
            .await?;
            noteSignature(&state.db, SignedRecord::Run, &resp, authenticated.installation.is_some()).await;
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
            noteSignature(&state.db, SignedRecord::Replay, &resp, authenticated.installation.is_some()).await;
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
        "economy" => {
            let req: EconomyIngestRequest = parseBatchPayload(item.payload)?;
            let resp =
                ingest::economy::ingestEconomy(&state.db, user_id, account_id, req).await?;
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
    deserialize(noAuthLeakGuard(&decoded)?)
}

fn deserialize<T: DeserializeOwned>(value: serde_json::Value) -> Result<T> {
    serde_json::from_value(value).map_err(|e| AppError::BadRequest(format!("Invalid JSON: {e}")))
}

/// Receives signed crash reports (daemon panics and in-game core faults) without requiring
/// a user session token, stores gzipped JSON in R2 when configured, and optionally posts a
/// concise Discord webhook alert.
pub async fn crashReport(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<CrashReportIngestResponse>> {
    integrityGuard(&state.signing, &headers, &body)?;
    if body.len() > MAX_CRASH_REPORT_BYTES {
        return Err(AppError::PayloadTooLarge(format!(
            "Crash report exceeds {MAX_CRASH_REPORT_BYTES} byte limit"
        )));
    }
    let decoded = decodeRequestBodyWithLimit(&headers, &body, MAX_CRASH_REPORT_BYTES)?;
    let value = noAuthLeakGuard(&decoded)?;
    let req: CrashReportIngestRequest = serde_json::from_value(value)
        .map_err(|e| AppError::BadRequest(format!("Invalid JSON: {e}")))?;

    validateCrashReport(&req)?;

    let received_at = Utc::now();
    tracing::warn!(
        kind = %req.kind,
        report_id = %req.report_id,
        app_version = %req.app_version,
        branch = %req.branch,
        edition = ?req.edition,
        summary = %req.summary,
        "Received companion crash report"
    );

    let (stored, r2_key) = if let Some(r2) = state.r2.as_ref() {
        let key = buildCrashReportR2Key(received_at, &req.kind, &req.report_id);
        let stored_payload = serde_json::json!({
            "received_at": received_at,
            "report": &req,
        });
        let raw_json = serde_json::to_vec(&stored_payload)
            .map_err(|e| AppError::Internal(format!("Failed to serialize crash report: {e}")))?;
        let gz = gzipBytes(&raw_json)
            .map_err(|e| AppError::Internal(format!("Failed to compress crash report: {e}")))?;

        r2.putObject(
            r2.crashesBucket(),
            &key,
            gz,
            "application/json",
            Some("gzip"),
        )
        .await
        .map_err(|e| {
            tracing::error!(error = %e, key = %key, "Failed to upload crash report to R2");
            AppError::ServiceUnavailable("Failed to store crash report".into())
        })?;

        (true, Some(key))
    } else {
        (false, None)
    };

    let webhook_notified = match state.crash_webhook_url.as_deref() {
        Some(url) => sendCrashWebhook(url, &req, r2_key.as_deref()).await,
        None => false,
    };

    Ok(Json(CrashReportIngestResponse {
        status: "ok",
        report_id: req.report_id,
        stored,
        r2_key,
        webhook_notified,
    }))
}

fn validateCrashReport(req: &CrashReportIngestRequest) -> Result<()> {
    if !matches!(req.kind.as_str(), "daemon_panic" | "game_fault") {
        return Err(AppError::BadRequest(
            "kind must be `daemon_panic` or `game_fault`".into(),
        ));
    }
    if req.report_id.is_empty()
        || req.report_id.len() > 64
        || !req
            .report_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(AppError::BadRequest(
            "report_id must be 1..=64 ASCII alphanumeric, `-`, or `_` characters".into(),
        ));
    }
    if req.app_version.trim().is_empty() || req.app_version.len() > 64 {
        return Err(AppError::BadRequest(
            "app_version must be 1..=64 bytes".into(),
        ));
    }
    if req.branch.trim().is_empty() || req.branch.len() > 32 {
        return Err(AppError::BadRequest("branch must be 1..=32 bytes".into()));
    }
    if let Some(edition) = &req.edition {
        if edition.len() > 32 {
            return Err(AppError::BadRequest("edition must be <= 32 bytes".into()));
        }
    }
    if let Some(os_version) = &req.os_version {
        if os_version.len() > 128 {
            return Err(AppError::BadRequest(
                "os_version must be <= 128 bytes".into(),
            ));
        }
    }
    if req.summary.trim().is_empty() || req.summary.len() > MAX_CRASH_SUMMARY_BYTES {
        return Err(AppError::BadRequest(format!(
            "summary must be 1..={MAX_CRASH_SUMMARY_BYTES} bytes"
        )));
    }
    if req.crash_text.trim().is_empty() || req.crash_text.len() > MAX_CRASH_TEXT_BYTES {
        return Err(AppError::BadRequest(format!(
            "crash_text must be 1..={MAX_CRASH_TEXT_BYTES} bytes"
        )));
    }
    if let Some(log_tail) = &req.log_tail {
        if log_tail.len() > MAX_CRASH_LOG_TAIL_BYTES {
            return Err(AppError::BadRequest(format!(
                "log_tail must be <= {MAX_CRASH_LOG_TAIL_BYTES} bytes"
            )));
        }
    }
    Ok(())
}

fn buildCrashReportR2Key(now: DateTime<Utc>, kind: &str, report_id: &str) -> String {
    format!(
        "crashes/{}/{}_{}_{}.json.gz",
        now.format("%Y-%m"),
        now.format("%Y%m%d_%H%M%S"),
        kind,
        report_id
    )
}

async fn sendCrashWebhook(
    webhook_url: &str,
    req: &CrashReportIngestRequest,
    r2_key: Option<&str>,
) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
    else {
        return false;
    };

    let color: u32 = if req.kind == "daemon_panic" {
        0xE11D48
    } else {
        0xF59E0B
    };
    let title = format!(
        "[{}] Umapyon {} ({})",
        req.kind, req.app_version, req.branch
    );
    let excerpt = sanitizeCodeBlock(&truncateChars(&req.crash_text, 1200));
    let description = format!(
        "**{}**\n```text\n{}\n```",
        truncateChars(&req.summary, 300),
        excerpt
    );

    let mut fields = vec![serde_json::json!({
        "name": "Report ID",
        "value": format!("`{}`", req.report_id),
        "inline": true
    })];
    if let Some(edition) = req.edition.as_deref().filter(|s| !s.is_empty()) {
        fields.push(serde_json::json!({
            "name": "Edition",
            "value": edition,
            "inline": true
        }));
    }
    if let Some(os_version) = req.os_version.as_deref().filter(|s| !s.is_empty()) {
        fields.push(serde_json::json!({
            "name": "OS",
            "value": os_version,
            "inline": true
        }));
    }
    if let Some(key) = r2_key {
        fields.push(serde_json::json!({
            "name": "R2 Object",
            "value": format!("`{key}`"),
            "inline": false
        }));
    }

    let payload = serde_json::json!({
        "embeds": [{
            "title": truncateChars(&title, 250),
            "description": truncateChars(&description, 3900),
            "color": color,
            "fields": fields,
            "timestamp": req.occurred_at.to_rfc3339(),
        }]
    });

    match client.post(webhook_url).json(&payload).send().await {
        Ok(resp) if resp.status().is_success() => true,
        Ok(resp) => {
            tracing::warn!(
                status = %resp.status(),
                report_id = %req.report_id,
                "Crash report Discord webhook returned non-success status"
            );
            false
        }
        Err(err) => {
            tracing::warn!(
                error = %err,
                report_id = %req.report_id,
                "Failed to deliver crash report Discord webhook"
            );
            false
        }
    }
}

fn truncateChars(input: &str, max_chars: usize) -> String {
    let mut out: String = input.chars().take(max_chars).collect();
    if input.chars().count() > max_chars {
        out.push_str("...");
    }
    out
}

fn sanitizeCodeBlock(input: &str) -> String {
    input.replace("```", "'''")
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
            crash_webhook_url: None,
            signed_from: None,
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
            installation: None,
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

    #[tokio::test]
    async fn aChangedUploadDoesNotHoldBackTheOthers() {
        let key = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
        let upload = |sent: &str| {
            let (id, signed_at) = (Uuid::new_v4(), Utc::now().timestamp());
            let hash = hex::encode(<sha2::Sha256 as sha2::Digest>::digest("{}"));
            let message = format!("umamoe-upload-v1\n{id}\nnew_type\n123\n{signed_at}\n{hash}");
            let signature = ed25519_dalek::Signer::sign(&key, message.as_bytes()).to_bytes();
            format!(
                r#"{{"id":"{id}","type":"new_type","account_id":"123","signed_at":{signed_at},"signature":"{}","payload":{sent}}}"#,
                hex::encode(signature)
            )
        };
        let body = format!(
            r#"{{"items":[{},{},{{"type":"new_type","payload":{{}}}}]}}"#,
            upload(r#"{"fans":1}"#),
            upload("{}")
        );
        let user = AuthenticatedUser {
            user_id: Uuid::nil(),
            installation: Some(*key.verifying_key().as_bytes()),
        };
        let Json(response) = batch(
            State(testState()),
            Query(CompanionQueryParams::default()),
            HeaderMap::new(),
            user,
            Bytes::from(body),
        )
        .await
        .unwrap();
        let results: Vec<_> = response
            .results
            .iter()
            .map(|result| (result.status, result.code))
            .collect();
        let changed = (403, Some("companion_upload_changed"));
        assert_eq!(results, [changed, (400, None), changed]);
    }

    #[tokio::test]
    async fn crashReportAcceptsValidGzippedReportAndEnforcesValidationAndSigning() {
        let state = testState();
        let payload = serde_json::json!({
            "report_id": "abc123def456_01",
            "kind": "daemon_panic",
            "occurred_at": "2026-12-14T01:00:00Z",
            "app_version": "0.1.0",
            "branch": "beta",
            "edition": "global",
            "os_version": "Windows 10.0.22631",
            "summary": "panic at src/main.rs:42: index out of bounds",
            "crash_text": "thread 'main' panicked at src/main.rs:42",
            "log_tail": "line 1\nline 2"
        });
        let raw = serde_json::to_vec(&payload).unwrap();
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(&raw).unwrap();
        let gz = enc.finish().unwrap();

        let mut headers = HeaderMap::new();
        headers.insert("Content-Encoding", "gzip".parse().unwrap());

        let Json(resp) = crashReport(State(state.clone()), headers, Bytes::from(gz))
            .await
            .unwrap();
        assert_eq!(resp.status, "ok");
        assert_eq!(resp.report_id, "abc123def456_01");
        assert!(!resp.stored);
        assert!(resp.r2_key.is_none());
        assert!(!resp.webhook_notified);

        let bad_kind = serde_json::json!({
            "report_id": "abc123",
            "kind": "unknown_kind",
            "occurred_at": "2026-12-14T01:00:00Z",
            "app_version": "0.1.0",
            "branch": "beta",
            "summary": "oops",
            "crash_text": "trace"
        });
        let err = crashReport(
            State(state.clone()),
            HeaderMap::new(),
            Bytes::from(serde_json::to_vec(&bad_kind).unwrap()),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, AppError::BadRequest(_)));

        let bad_id = serde_json::json!({
            "report_id": "../escape",
            "kind": "game_fault",
            "occurred_at": "2026-12-14T01:00:00Z",
            "app_version": "0.1.0",
            "branch": "beta",
            "summary": "fault",
            "crash_text": "=== fault #1"
        });
        let err = crashReport(
            State(state.clone()),
            HeaderMap::new(),
            Bytes::from(serde_json::to_vec(&bad_id).unwrap()),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, AppError::BadRequest(_)));

        let oversized = vec![b'a'; MAX_CRASH_REPORT_BYTES + 1];
        let err = crashReport(State(state), HeaderMap::new(), Bytes::from(oversized))
            .await
            .unwrap_err();
        assert!(matches!(err, AppError::PayloadTooLarge(_)));

        let mut enforced = testState();
        enforced.signing.required = true;
        let err = crashReport(State(enforced), HeaderMap::new(), Bytes::from(raw))
            .await
            .unwrap_err();
        assert!(matches!(err, AppError::Forbidden(_)));
    }
}
