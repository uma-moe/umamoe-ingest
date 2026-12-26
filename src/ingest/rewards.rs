use super::companion::{normalizeRegion, skippedResponse};
use super::{isSyncEnabled, lockAccountIngest, resolveAccountId, AppError, Result};
use crate::types::companion::{CompanionIngestResponse, SyncCategory};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use sqlx::{types::Json, PgPool};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    CareerFinish,
    TeamTrials,
    DailyRace,
    Jobs,
}

impl Source {
    fn key(&self) -> &'static str {
        match self {
            Self::CareerFinish => "career_finish",
            Self::TeamTrials => "team_trials",
            Self::DailyRace => "daily_race",
            Self::Jobs => "jobs",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RewardRequest {
    region: String,
    source: Source,
    capture_id: String,
    observed_at: DateTime<Utc>,
    trained_chara_id: Option<i64>,
    results: Vec<BTreeMap<i32, i32>>,
}

impl RewardRequest {
    fn validate(&self) -> Result<()> {
        if self.capture_id.trim().is_empty()
            || self.capture_id.len() > 128
            || self.capture_id.chars().any(char::is_control)
        {
            return Err(AppError::BadRequest("Invalid reward capture ID".into()));
        }
        if self
            .trained_chara_id
            .is_some_and(|id| id <= 0 || !matches!(self.source, Source::CareerFinish))
        {
            return Err(AppError::BadRequest("Invalid reward veteran".into()));
        }

        let single = matches!(self.source, Source::CareerFinish | Source::TeamTrials);
        if self.results.is_empty()
            || self.results.len() > 100
            || (single && self.results.len() != 1)
        {
            return Err(AppError::BadRequest("Invalid reward result count".into()));
        }
        for items in &self.results {
            if items.len() > 64 || items.iter().any(|(id, qty)| *id <= 0 || *qty <= 0) {
                return Err(AppError::BadRequest("Invalid reward items".into()));
            }
        }
        Ok(())
    }
}

pub async fn ingestRewards(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: RewardRequest,
) -> Result<CompanionIngestResponse> {
    req.validate()?;
    let region = normalizeRegion(&req.region)?;
    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    let (category, key) = match req.source {
        Source::CareerFinish => (SyncCategory::TrainingRuns, "training_runs"),
        _ => (SyncCategory::Events, "events"),
    };
    if !isSyncEnabled(db, &account_id, category).await? {
        return Ok(skippedResponse(key));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;
    let result=sqlx::query(
        "INSERT INTO trainer_play_rewards (account_id,region,capture_id,source,observed_at,trained_chara_id,results)
         VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING"
    ).bind(&account_id).bind(region).bind(req.capture_id).bind(req.source.key())
      .bind(req.observed_at).bind(req.trained_chara_id).bind(Json(req.results))
      .execute(&mut *tx).await?;
    tx.commit().await?;

    let inserted = i64::from(result.rows_affected() > 0);
    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted,
        updated: 0,
        deleted: 0,
        total: inserted,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
        bot_verification: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keepsEmptyResultsAndRejectsSpending() -> std::result::Result<(), serde_json::Error> {
        let mut upload: RewardRequest = serde_json::from_value(json!({
            "region":"global","source":"daily_race","capture_id":"daily1",
            "observed_at":"2026-12-01T14:00:00Z","results":[{"59":900},{}]
        }))?;
        assert!(upload.validate().is_ok());
        upload.results[0].insert(59, -1);
        assert!(upload.validate().is_err());
        Ok(())
    }

    #[test]
    fn onlyCareerRewardsLinkToVeterans() -> std::result::Result<(), serde_json::Error> {
        let mut upload: RewardRequest = serde_json::from_value(json!({
            "region":"jp","source":"team_trials","capture_id":"match",
            "trained_chara_id":72,"observed_at":"2026-12-01T14:00:00Z","results":[{}]
        }))?;
        assert!(upload.validate().is_err());
        upload.source = Source::CareerFinish;
        assert!(upload.validate().is_ok());
        Ok(())
    }
}
