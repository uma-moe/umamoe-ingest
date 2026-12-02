use axum::{
    body::Bytes,
    extract::{Query, State},
    http::HeaderMap,
    Json,
};
use serde::de::DeserializeOwned;

use crate::ingest::{companion, AppError, Result};
use crate::types::companion::{
    AchievementsIngestRequest, CmCharaStatsIngestRequest, CmResultIngestRequest,
    CompanionIngestResponse, EventRecordIngestRequest, GachaPullsIngestRequest, HeartbeatResponse,
    LohRankingsIngestRequest, LohResultIngestRequest, ProfileIngestRequest,
    RaceReplayIngestRequest, SupportRosterIngestRequest, TrainingRunIngestRequest,
    TrainingRunTurnsIngestRequest, TtCutoffIngestRequest,
};

use super::{
    auth::AuthenticatedUser,
    guards::{integrityGuard, noAuthLeakGuard},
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
    if !body.is_empty() {
        let _ = noAuthLeakGuard(&body)?;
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

fn guardAndDeserialize<T: DeserializeOwned>(
    state: &AppState,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<T> {
    integrityGuard(&state.signing, headers, body)?;
    let value = noAuthLeakGuard(body)?;
    serde_json::from_value(value).map_err(|e| AppError::BadRequest(format!("Invalid JSON: {e}")))
}
