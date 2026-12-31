use chrono::{NaiveDate, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use crate::ingest::{
    companion::{normalizeRegion, skippedResponse, validateJsonbSize},
    isSyncEnabled, lockAccountIngest, resolveAccountId, AppError, Result,
};
use crate::types::companion::{
    CaratDeltaInput, CompanionIngestResponse, EconomyBalancesInput, EconomyDailyTotalsInput,
    EconomyIngestRequest, SyncCategory, MAX_ECONOMY_CARAT_DELTAS,
    MAX_ECONOMY_CARAT_DELTAS_BYTES, MAX_ECONOMY_ITEMS_BYTES,
};

pub(crate) fn validateEconomyRequest(req: &EconomyIngestRequest) -> Result<NaiveDate> {
    let capture_id = req.capture_id.trim();
    if capture_id.is_empty() || capture_id.len() > 128 {
        return Err(AppError::BadRequest("Invalid capture_id".into()));
    }
    let day = NaiveDate::parse_from_str(req.day.trim(), "%Y-%m-%d")
        .map_err(|_| AppError::BadRequest("day must be formatted as YYYY-MM-DD".into()))?;
    if !matches!(req.kind.as_str(), "snapshot" | "daily_delta") {
        return Err(AppError::BadRequest(
            "economy kind must be 'snapshot' or 'daily_delta'".into(),
        ));
    }
    if req.carat_deltas.len() > MAX_ECONOMY_CARAT_DELTAS {
        return Err(AppError::BadRequest(format!(
            "carat_deltas exceeds maximum of {MAX_ECONOMY_CARAT_DELTAS} entries"
        )));
    }
    if let Some(totals) = &req.totals {
        validateDailyTotals(totals)?;
    }
    if let Some(balances) = &req.balances {
        let items_json = serde_json::to_value(&balances.items)
            .map_err(|e| AppError::BadRequest(format!("Invalid balance items: {e}")))?;
        validateJsonbSize("balances.items", &items_json, MAX_ECONOMY_ITEMS_BYTES)?;
    }
    let deltas_json = serde_json::to_value(&req.carat_deltas)
        .map_err(|e| AppError::BadRequest(format!("Invalid carat_deltas: {e}")))?;
    validateJsonbSize("carat_deltas", &deltas_json, MAX_ECONOMY_CARAT_DELTAS_BYTES)?;
    Ok(day)
}

fn validateDailyTotals(totals: &EconomyDailyTotalsInput) -> Result<()> {
    let counters = [
        totals.carats_free_in,
        totals.carats_free_out,
        totals.carats_paid_in,
        totals.carats_paid_out,
        totals.monies_in,
        totals.monies_out,
        totals.support_points_in,
        totals.support_points_out,
        totals.friend_points_in,
        totals.friend_points_out,
        totals.club_points_in,
        totals.club_points_out,
        totals.tp_used,
        totals.tp_recovered,
        totals.rp_used,
        totals.rp_recovered,
        totals.fans_gained,
    ];
    if counters.iter().any(|&v| v < 0) {
        return Err(AppError::BadRequest(
            "economy daily totals must be non-negative".into(),
        ));
    }
    for (&item_id, &amount) in &totals.items_in {
        if item_id <= 0 || amount < 0 {
            return Err(AppError::BadRequest("Invalid items_in entry".into()));
        }
    }
    for (&item_id, &amount) in &totals.items_out {
        if item_id <= 0 || amount < 0 {
            return Err(AppError::BadRequest("Invalid items_out entry".into()));
        }
    }
    let in_json = serde_json::to_value(&totals.items_in)
        .map_err(|e| AppError::BadRequest(format!("Invalid items_in: {e}")))?;
    let out_json = serde_json::to_value(&totals.items_out)
        .map_err(|e| AppError::BadRequest(format!("Invalid items_out: {e}")))?;
    validateJsonbSize("totals.items_in", &in_json, MAX_ECONOMY_ITEMS_BYTES)?;
    validateJsonbSize("totals.items_out", &out_json, MAX_ECONOMY_ITEMS_BYTES)?;
    Ok(())
}

pub(crate) fn mergeItemCounts(
    existing: &serde_json::Value,
    incoming: &std::collections::BTreeMap<i32, i64>,
) -> serde_json::Value {
    let mut merged: std::collections::BTreeMap<String, i64> = existing
        .as_object()
        .map(|map| {
            map.iter()
                .filter_map(|(k, v)| v.as_i64().map(|n| (k.clone(), n)))
                .collect()
        })
        .unwrap_or_default();
    for (&item_id, &delta) in incoming {
        if delta <= 0 {
            continue;
        }
        let key = item_id.to_string();
        let entry = merged.entry(key).or_default();
        *entry = entry.saturating_add(delta);
    }
    serde_json::to_value(merged).unwrap_or_else(|_| serde_json::json!({}))
}

pub(crate) fn appendCappedCaratDeltas(
    existing: &serde_json::Value,
    incoming: &[CaratDeltaInput],
) -> serde_json::Value {
    let mut items: Vec<serde_json::Value> = existing
        .as_array()
        .cloned()
        .unwrap_or_default();
    for entry in incoming {
        if let Ok(val) = serde_json::to_value(entry) {
            items.push(val);
        }
    }
    if items.len() > MAX_ECONOMY_CARAT_DELTAS {
        let drop_count = items.len() - MAX_ECONOMY_CARAT_DELTAS;
        items.drain(0..drop_count);
    }
    while serde_json::to_vec(&items).map(|b| b.len()).unwrap_or(0) > MAX_ECONOMY_CARAT_DELTAS_BYTES
        && !items.is_empty()
    {
        items.remove(0);
    }
    serde_json::Value::Array(items)
}

fn balanceItemsJson(balances: &EconomyBalancesInput) -> serde_json::Value {
    let map: serde_json::Map<String, serde_json::Value> = balances
        .items
        .iter()
        .filter(|(&id, &val)| id > 0 && val >= 0)
        .map(|(&id, &val)| (id.to_string(), serde_json::json!(val)))
        .collect();
    serde_json::Value::Object(map)
}

pub async fn ingestEconomy(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    req: EconomyIngestRequest,
) -> Result<CompanionIngestResponse> {
    let day = validateEconomyRequest(&req)?;
    let region = normalizeRegion(&req.region)?;
    let observed_at = req.observed_at.unwrap_or_else(Utc::now);

    let account_id = resolveAccountId(db, user_id, requested_account).await?;
    if !isSyncEnabled(db, &account_id, SyncCategory::Economy).await? {
        return Ok(skippedResponse("economy"));
    }

    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let dedup = sqlx::query(
        r#"
        INSERT INTO trainer_economy_captures (account_id, region, capture_id, observed_at)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (account_id, region, capture_id) DO NOTHING
        "#,
    )
    .bind(&account_id)
    .bind(&region)
    .bind(req.capture_id.trim())
    .bind(observed_at)
    .execute(&mut *tx)
    .await?;

    if dedup.rows_affected() == 0 {
        tx.commit().await?;
        return Ok(CompanionIngestResponse {
            status: "ok",
            skipped: false,
            reason: None,
            inserted: 0,
            updated: 0,
            deleted: 0,
            total: 0,
            id: None,
            r2_key: None,
            r2_prefix: None,
            r2_turns_prefix: None,
        });
    }

    let mut written = 0i64;

    if let Some(balances) = &req.balances {
        let items_json = balanceItemsJson(balances);
        let res = sqlx::query(
            r#"
            INSERT INTO trainer_economy_balances (
                account_id, region,
                carats_free, carats_paid, monies, support_points, friend_points, club_points,
                tp, max_tp, tp_max_recovery_time, rp, max_rp, rp_max_recovery_time,
                items_json, observed_at, updated_at
            ) VALUES (
                $1, $2,
                $3, $4, $5, $6, $7, $8,
                $9, $10, $11, $12, $13, $14,
                $15, $16, NOW()
            )
            ON CONFLICT (account_id, region) DO UPDATE SET
                carats_free = COALESCE(EXCLUDED.carats_free, trainer_economy_balances.carats_free),
                carats_paid = COALESCE(EXCLUDED.carats_paid, trainer_economy_balances.carats_paid),
                monies = COALESCE(EXCLUDED.monies, trainer_economy_balances.monies),
                support_points = COALESCE(EXCLUDED.support_points, trainer_economy_balances.support_points),
                friend_points = COALESCE(EXCLUDED.friend_points, trainer_economy_balances.friend_points),
                club_points = COALESCE(EXCLUDED.club_points, trainer_economy_balances.club_points),
                tp = COALESCE(EXCLUDED.tp, trainer_economy_balances.tp),
                max_tp = COALESCE(EXCLUDED.max_tp, trainer_economy_balances.max_tp),
                tp_max_recovery_time = COALESCE(EXCLUDED.tp_max_recovery_time, trainer_economy_balances.tp_max_recovery_time),
                rp = COALESCE(EXCLUDED.rp, trainer_economy_balances.rp),
                max_rp = COALESCE(EXCLUDED.max_rp, trainer_economy_balances.max_rp),
                rp_max_recovery_time = COALESCE(EXCLUDED.rp_max_recovery_time, trainer_economy_balances.rp_max_recovery_time),
                items_json = CASE
                    WHEN octet_length((trainer_economy_balances.items_json || EXCLUDED.items_json)::text) <= 4096
                        THEN trainer_economy_balances.items_json || EXCLUDED.items_json
                    ELSE EXCLUDED.items_json
                END,
                observed_at = GREATEST(trainer_economy_balances.observed_at, EXCLUDED.observed_at),
                updated_at = NOW()
            "#,
        )
        .bind(&account_id)
        .bind(&region)
        .bind(balances.carats_free)
        .bind(balances.carats_paid)
        .bind(balances.monies)
        .bind(balances.support_points)
        .bind(balances.friend_points)
        .bind(balances.club_points)
        .bind(balances.tp)
        .bind(balances.max_tp)
        .bind(balances.tp_max_recovery_time)
        .bind(balances.rp)
        .bind(balances.max_rp)
        .bind(balances.rp_max_recovery_time)
        .bind(&items_json)
        .bind(observed_at)
        .execute(&mut *tx)
        .await?;
        written += res.rows_affected() as i64;
    }

    if req.kind == "daily_delta" && (req.totals.is_some() || !req.carat_deltas.is_empty()) {
        let totals = req.totals.unwrap_or_default();
        let existing_daily = sqlx::query_as::<_, (serde_json::Value, serde_json::Value, serde_json::Value)>(
            r#"
            SELECT items_in_json, items_out_json, carat_deltas_json
            FROM trainer_economy_daily
            WHERE account_id = $1 AND region = $2 AND day = $3
            "#,
        )
        .bind(&account_id)
        .bind(&region)
        .bind(day)
        .fetch_optional(&mut *tx)
        .await?;

        let (prev_in, prev_out, prev_deltas) = existing_daily.unwrap_or_else(|| {
            (
                serde_json::json!({}),
                serde_json::json!({}),
                serde_json::json!([]),
            )
        });
        let next_items_in = mergeItemCounts(&prev_in, &totals.items_in);
        let next_items_out = mergeItemCounts(&prev_out, &totals.items_out);
        let next_carat_deltas = appendCappedCaratDeltas(&prev_deltas, &req.carat_deltas);

        let res = sqlx::query(
            r#"
            INSERT INTO trainer_economy_daily (
                account_id, region, day,
                carats_free_in, carats_free_out, carats_paid_in, carats_paid_out,
                monies_in, monies_out, support_points_in, support_points_out,
                friend_points_in, friend_points_out, club_points_in, club_points_out,
                tp_used, tp_recovered, tp_resets, tp_resets_carats, tp_resets_item,
                rp_used, rp_recovered, rp_resets, rp_resets_carats, rp_resets_item,
                fans_gained, items_in_json, items_out_json, carat_deltas_json, updated_at
            ) VALUES (
                $1, $2, $3,
                $4, $5, $6, $7,
                $8, $9, $10, $11,
                $12, $13, $14, $15,
                $16, $17, $18, $19, $20,
                $21, $22, $23, $24, $25,
                $26, $27, $28, $29, NOW()
            )
            ON CONFLICT (account_id, region, day) DO UPDATE SET
                carats_free_in = trainer_economy_daily.carats_free_in + EXCLUDED.carats_free_in,
                carats_free_out = trainer_economy_daily.carats_free_out + EXCLUDED.carats_free_out,
                carats_paid_in = trainer_economy_daily.carats_paid_in + EXCLUDED.carats_paid_in,
                carats_paid_out = trainer_economy_daily.carats_paid_out + EXCLUDED.carats_paid_out,
                monies_in = trainer_economy_daily.monies_in + EXCLUDED.monies_in,
                monies_out = trainer_economy_daily.monies_out + EXCLUDED.monies_out,
                support_points_in = trainer_economy_daily.support_points_in + EXCLUDED.support_points_in,
                support_points_out = trainer_economy_daily.support_points_out + EXCLUDED.support_points_out,
                friend_points_in = trainer_economy_daily.friend_points_in + EXCLUDED.friend_points_in,
                friend_points_out = trainer_economy_daily.friend_points_out + EXCLUDED.friend_points_out,
                club_points_in = trainer_economy_daily.club_points_in + EXCLUDED.club_points_in,
                club_points_out = trainer_economy_daily.club_points_out + EXCLUDED.club_points_out,
                tp_used = trainer_economy_daily.tp_used + EXCLUDED.tp_used,
                tp_recovered = trainer_economy_daily.tp_recovered + EXCLUDED.tp_recovered,
                tp_resets = trainer_economy_daily.tp_resets + EXCLUDED.tp_resets,
                tp_resets_carats = trainer_economy_daily.tp_resets_carats + EXCLUDED.tp_resets_carats,
                tp_resets_item = trainer_economy_daily.tp_resets_item + EXCLUDED.tp_resets_item,
                rp_used = trainer_economy_daily.rp_used + EXCLUDED.rp_used,
                rp_recovered = trainer_economy_daily.rp_recovered + EXCLUDED.rp_recovered,
                rp_resets = trainer_economy_daily.rp_resets + EXCLUDED.rp_resets,
                rp_resets_carats = trainer_economy_daily.rp_resets_carats + EXCLUDED.rp_resets_carats,
                rp_resets_item = trainer_economy_daily.rp_resets_item + EXCLUDED.rp_resets_item,
                fans_gained = trainer_economy_daily.fans_gained + EXCLUDED.fans_gained,
                items_in_json = EXCLUDED.items_in_json,
                items_out_json = EXCLUDED.items_out_json,
                carat_deltas_json = EXCLUDED.carat_deltas_json,
                updated_at = NOW()
            "#,
        )
        .bind(&account_id)
        .bind(&region)
        .bind(day)
        .bind(totals.carats_free_in)
        .bind(totals.carats_free_out)
        .bind(totals.carats_paid_in)
        .bind(totals.carats_paid_out)
        .bind(totals.monies_in)
        .bind(totals.monies_out)
        .bind(totals.support_points_in)
        .bind(totals.support_points_out)
        .bind(totals.friend_points_in)
        .bind(totals.friend_points_out)
        .bind(totals.club_points_in)
        .bind(totals.club_points_out)
        .bind(totals.tp_used)
        .bind(totals.tp_recovered)
        .bind(totals.tp_resets)
        .bind(totals.tp_resets_carats)
        .bind(totals.tp_resets_item)
        .bind(totals.rp_used)
        .bind(totals.rp_recovered)
        .bind(totals.rp_resets)
        .bind(totals.rp_resets_carats)
        .bind(totals.rp_resets_item)
        .bind(totals.fans_gained)
        .bind(&next_items_in)
        .bind(&next_items_out)
        .bind(&next_carat_deltas)
        .execute(&mut *tx)
        .await?;
        written += res.rows_affected() as i64;
    }

    sqlx::query(
        r#"
        DELETE FROM trainer_economy_captures
        WHERE account_id = $1 AND observed_at < NOW() - INTERVAL '14 days'
        "#,
    )
    .bind(&account_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(CompanionIngestResponse {
        status: "ok",
        skipped: false,
        reason: None,
        inserted: written,
        updated: 0,
        deleted: 0,
        total: written,
        id: None,
        r2_key: None,
        r2_prefix: None,
        r2_turns_prefix: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn validatesEconomyKindDayAndNegativeTotals() {
        let valid = EconomyIngestRequest {
            capture_id: "cap-1".into(),
            day: "2026-12-23".into(),
            observed_at: None,
            region: "global".into(),
            kind: "daily_delta".into(),
            totals: Some(EconomyDailyTotalsInput {
                carats_free_in: 150,
                ..Default::default()
            }),
            carat_deltas: vec![],
            balances: None,
        };
        assert!(validateEconomyRequest(&valid).is_ok());

        let mut bad_day = valid;
        bad_day.day = "2026/12/23".into();
        assert!(validateEconomyRequest(&bad_day).is_err());

        let bad_negative = EconomyIngestRequest {
            capture_id: "cap-2".into(),
            day: "2026-12-23".into(),
            observed_at: None,
            region: "global".into(),
            kind: "daily_delta".into(),
            totals: Some(EconomyDailyTotalsInput {
                carats_free_in: -10,
                ..Default::default()
            }),
            carat_deltas: vec![],
            balances: None,
        };
        assert!(validateEconomyRequest(&bad_negative).is_err());
    }

    #[test]
    fn mergesItemCountsAndCapsCaratDeltas() {
        let prev = serde_json::json!({ "32": 2, "41": 5 });
        let incoming = BTreeMap::from([(32, 3), (44, 1)]);
        let merged = mergeItemCounts(&prev, &incoming);
        assert_eq!(merged["32"], 5);
        assert_eq!(merged["41"], 5);
        assert_eq!(merged["44"], 1);

        let deltas: Vec<CaratDeltaInput> = (0..120)
            .map(|i| CaratDeltaInput {
                observed_at: format!("2026-12-23T00:00:{:02}Z", i % 60),
                source: "mission".into(),
                free: Some(50),
                paid: None,
                after_free: Some(1000 + i * 50),
                after_paid: None,
            })
            .collect();
        let capped = appendCappedCaratDeltas(&serde_json::json!([]), &deltas);
        assert!(capped.as_array().unwrap().len() <= MAX_ECONOMY_CARAT_DELTAS);
    }

    #[test]
    fn acceptsBalanceFansFieldAndValidatesRequest() {
        let req: EconomyIngestRequest = serde_json::from_value(serde_json::json!({
            "capture_id": "cap-fans-1",
            "day": "2026-12-30",
            "region": "global",
            "kind": "snapshot",
            "balances": {
                "carats_free": 1200,
                "fans": 987654,
                "items": { "32": 4 }
            }
        }))
        .unwrap();

        assert!(validateEconomyRequest(&req).is_ok());
        assert_eq!(req.balances.as_ref().and_then(|b| b.fans), Some(987654));
    }

    #[tokio::test]
    #[ignore = "uses temporary tables in a local PostgreSQL database"]
    async fn economyUploadAcceptsFansWithoutWritingBalanceFans() -> anyhow::Result<()> {
        let connection: sqlx::postgres::PgConnectOptions =
            std::env::var("ACCOUNT_TEST_DATABASE_URL")?.parse()?;
        anyhow::ensure!(matches!(
            connection.get_host(),
            "localhost" | "127.0.0.1" | "::1"
        ));

        let db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with(connection)
            .await?;
        sqlx::raw_sql(
            "CREATE TEMP TABLE linked_accounts(account_id text, user_id uuid, verification_status text);
             CREATE TEMP TABLE companion_sync_prefs(account_id text, sync_economy boolean);
             CREATE TEMP TABLE trainer_economy_captures(
                 account_id varchar, region varchar, capture_id varchar, observed_at timestamptz,
                 PRIMARY KEY (account_id, region, capture_id)
             );
             CREATE TEMP TABLE trainer_economy_balances(
                 account_id varchar, region varchar,
                 carats_free bigint, carats_paid bigint, monies bigint, support_points bigint,
                 friend_points bigint, club_points bigint, tp int, max_tp int,
                 tp_max_recovery_time bigint, rp int, max_rp int, rp_max_recovery_time bigint,
                 fans bigint, items_json jsonb, observed_at timestamptz, updated_at timestamptz,
                 PRIMARY KEY (account_id, region)
             );
             INSERT INTO trainer_economy_balances (account_id, region, carats_free, fans, items_json, observed_at, updated_at)
             VALUES ('known', 'global', 100, 5000, '{}'::jsonb, NOW(), NOW());",
        )
        .execute(&db)
        .await?;

        let user = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO linked_accounts VALUES ('known', $1, 'verified'), ('fresh', $1, 'verified')",
        )
        .bind(user)
        .execute(&db)
        .await?;

        for (account_id, capture_id) in [("known", "cap-known"), ("fresh", "cap-fresh")] {
            let req: EconomyIngestRequest = serde_json::from_value(serde_json::json!({
                "capture_id": capture_id,
                "day": "2026-12-30",
                "region": "global",
                "kind": "snapshot",
                "balances": {
                    "carats_free": 2500,
                    "fans": 99999,
                    "items": { "32": 4 }
                }
            }))?;
            ingestEconomy(&db, user, Some(account_id), req).await?;
        }

        let stored: serde_json::Value = sqlx::query_scalar(
            "SELECT jsonb_agg(jsonb_build_array(account_id, carats_free, fans) ORDER BY account_id)
             FROM trainer_economy_balances",
        )
        .fetch_one(&db)
        .await?;
        assert_eq!(
            stored,
            serde_json::json!([["fresh", 2500, null], ["known", 2500, 5000]])
        );
        Ok(())
    }
}
