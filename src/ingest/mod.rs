use std::collections::{HashMap, HashSet};

use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::types::companion::SyncCategory;
use crate::types::ingest::MAX_VETERANS;
pub use crate::types::ingest::{
    AppError, IngestResponse, Result, VeteranCharacter, VeteranCharacterRow,
};

pub mod career_races;
mod character;
pub mod companion;
pub mod economy;
pub mod rewards;
pub mod race_check;
pub mod replay_setup;
pub mod run_check;
pub mod run_log;
pub mod signature;

use character::{hasChanged, parseGameTime};

pub async fn ingestVeterans(
    db: &PgPool,
    user_id: Uuid,
    requested_account: Option<&str>,
    characters: &[VeteranCharacter],
    append: bool,
) -> Result<IngestResponse> {
    // Validate the upload before resolving the account.
    if characters.is_empty() {
        return Err(AppError::BadRequest(
            "Veteran list must not be empty".into(),
        ));
    }

    // Guard: maximum 512 veterans per account
    if characters.len() > MAX_VETERANS {
        return Err(AppError::BadRequest(format!(
            "Upload contains {} characters; maximum allowed is {}",
            characters.len(),
            MAX_VETERANS
        )));
    }

    // Guard: ensure no duplicate trained_chara_id in a single upload
    {
        let mut seen = HashSet::with_capacity(characters.len());
        for c in characters {
            if !seen.insert(c.trained_chara_id) {
                return Err(AppError::BadRequest(format!(
                    "Duplicate trained_chara_id {} in upload",
                    c.trained_chara_id
                )));
            }
        }
    }

    // --- 2. Resolve account_id from user ---
    let account_id = resolveAccountId(db, user_id, requested_account).await?;

    // --- 3. Serialize and load existing rows for change detection ---
    let mut tx = db.begin().await?;
    lockAccountIngest(&mut tx, &account_id).await?;

    let existing_rows = sqlx::query_as::<_, VeteranCharacterRow>(
        r#"
        SELECT
            trained_chara_id,
            card_id, scenario_id, route_id, rarity,
            succession_trained_chara_id_1, succession_trained_chara_id_2, succession_num,
            speed, stamina, power, wiz, guts, fans,
            rank_score, rank, chara_grade, talent_level, running_style,
            race_cloth_id, nickname_id, wins,
            proper_ground_turf, proper_ground_dirt,
            proper_running_style_nige, proper_running_style_senko,
            proper_running_style_sashi, proper_running_style_oikomi,
            proper_distance_short, proper_distance_mile,
            proper_distance_middle, proper_distance_long,
            skill_array, support_card_list, factor_info_array, win_saddle_id_array,
            succession_chara_array,
            register_time, create_time
        FROM veteran_characters
        WHERE account_id = $1
        "#,
    )
    .bind(&account_id)
    .fetch_all(&mut *tx)
    .await?;

    // --- 4. Compute diff ---
    let existing_map: HashMap<i64, VeteranCharacterRow> = existing_rows
        .into_iter()
        .map(|r| (r.trained_chara_id, r))
        .collect();

    let uploaded_ids: HashSet<i64> = characters.iter().map(|c| c.trained_chara_id).collect();
    let existing_ids: HashSet<i64> = existing_map.keys().copied().collect();

    let to_insert: Vec<&VeteranCharacter> = characters
        .iter()
        .filter(|c| !existing_ids.contains(&c.trained_chara_id))
        .collect();

    let to_delete = reconcileIds(&existing_ids, &uploaded_ids, append)?;

    let to_update: Vec<&VeteranCharacter> = characters
        .iter()
        .filter(|c| {
            existing_ids.contains(&c.trained_chara_id)
                && hasChanged(c, &existing_map[&c.trained_chara_id])
        })
        .collect();

    let inserted = to_insert.len() as i64;
    let deleted = to_delete.len() as i64;
    let updated = to_update.len() as i64;

    // Nothing to do - commit the transaction to release the advisory lock.
    if inserted == 0 && deleted == 0 && updated == 0 {
        tx.commit().await?;

        return Ok(IngestResponse {
            inserted: 0,
            updated: 0,
            deleted: 0,
            total: existing_ids.len() as i64,
        });
    }

    // --- 5. Apply diff inside the same transaction ---
    for chara in &to_insert {
        insertCharacter(&mut tx, &account_id, chara).await?;
    }

    if !to_delete.is_empty() {
        sqlx::query(
            "DELETE FROM veteran_characters WHERE account_id = $1 AND trained_chara_id = ANY($2)",
        )
        .bind(&account_id)
        .bind(&to_delete)
        .execute(&mut *tx)
        .await?;
    }

    for chara in &to_update {
        updateCharacter(&mut tx, &account_id, chara).await?;
    }

    let touched_ids: Vec<i64> = to_insert
        .iter()
        .chain(to_update.iter())
        .map(|c| c.trained_chara_id)
        .collect();
    if !touched_ids.is_empty() {
        companion::syncTrainingRunsFromVeterans(&mut tx, &account_id, &touched_ids).await?;
    }

    tx.commit().await?;

    let total = (existing_ids.len() as i64) + inserted - deleted;
    Ok(IngestResponse {
        inserted,
        updated,
        deleted,
        total,
    })
}

// Serialize ingest writes per account.
pub(crate) async fn lockAccountIngest(
    tx: &mut Transaction<'_, Postgres>,
    account_id: &str,
) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(account_id)
        .fetch_one(&mut **tx)
        .await?;

    Ok(())
}

pub(crate) async fn isSyncEnabled(
    db: &PgPool,
    account_id: &str,
    category: SyncCategory,
) -> Result<bool> {
    let column = match category {
        SyncCategory::SupportRoster => "sync_support_roster",
        SyncCategory::CmResults => "sync_cm_results",
        SyncCategory::Achievements => "sync_achievements",
        SyncCategory::GachaPulls => "sync_gacha_pulls",
        SyncCategory::TrainingRuns => "sync_training_runs",
        SyncCategory::Replays => "sync_replays",
        SyncCategory::ProfileLive => "sync_profile_live",
        SyncCategory::LohResults => "sync_loh_results",
        SyncCategory::Events => "sync_events",
        SyncCategory::AnonAggregates => "allow_anon_aggregates",
        SyncCategory::Trainees => "sync_trainees",
        SyncCategory::Economy => "sync_economy",
    };

    let sql = format!("SELECT {column} FROM companion_sync_prefs WHERE account_id = $1");
    let flag = sqlx::query_scalar::<_, bool>(&sql)
        .bind(account_id)
        .fetch_optional(db)
        .await?;

    Ok(flag.unwrap_or(true))
}

// Resolve account_id from user_id and an optional query parameter.
pub(crate) async fn resolveAccountId(
    db: &PgPool,
    user_id: Uuid,
    requested: Option<&str>,
) -> Result<String> {
    let verified: Vec<String> = sqlx::query_scalar(
        "SELECT account_id FROM linked_accounts WHERE user_id = $1 AND verification_status = 'verified'",
    )
    .bind(user_id)
    .fetch_all(db)
    .await?;

    if verified.is_empty() {
        return Err(AppError::AccountNotLinked {
            message: "No verified linked account. Link and verify your trainer account first."
                .into(),
            account_id: requested.map(ToOwned::to_owned),
        });
    }

    if let Some(req) = requested {
        if verified.contains(&req.to_string()) {
            return Ok(req.to_string());
        }
        return Err(AppError::AccountNotLinked {
            message: "Requested account_id is not verified for this user.".into(),
            account_id: Some(req.to_string()),
        });
    }

    if verified.len() == 1 {
        return Ok(verified.into_iter().next().unwrap());
    }

    Err(AppError::BadRequest(format!(
        "Multiple verified accounts found. Specify ?account_id= with one of: {}",
        verified.join(", ")
    )))
}

async fn insertCharacter(
    tx: &mut Transaction<'_, Postgres>,
    account_id: &str,
    c: &VeteranCharacter,
) -> Result<()> {
    let empty = serde_json::Value::Array(vec![]);
    let register_time = c.register_time.as_deref().and_then(parseGameTime);
    let create_time = c.create_time.as_deref().and_then(parseGameTime);

    sqlx::query(
        r#"
        INSERT INTO veteran_characters (
            account_id, trained_chara_id,
            card_id, scenario_id, route_id, rarity,
            succession_trained_chara_id_1, succession_trained_chara_id_2, succession_num,
            speed, stamina, power, wiz, guts, fans, rank_score, rank,
            chara_grade, talent_level, running_style, race_cloth_id, nickname_id, wins,
            proper_ground_turf, proper_ground_dirt,
            proper_running_style_nige, proper_running_style_senko,
            proper_running_style_sashi, proper_running_style_oikomi,
            proper_distance_short, proper_distance_mile,
            proper_distance_middle, proper_distance_long,
            skill_array, support_card_list, factor_info_array, win_saddle_id_array,
            succession_chara_array,
            register_time, create_time
        ) VALUES (
            $1,  $2,
            $3,  $4,  $5,  $6,
            $7,  $8,  $9,
            $10, $11, $12, $13, $14, $15, $16, $17,
            $18, $19, $20, $21, $22, $23,
            $24, $25,
            $26, $27,
            $28, $29,
            $30, $31,
            $32, $33,
            $34, $35, $36, $37,
            $38,
            $39, $40
        )
        "#,
    )
    .bind(account_id)
    .bind(c.trained_chara_id)
    .bind(c.card_id)
    .bind(c.scenario_id)
    .bind(c.route_id)
    .bind(c.rarity)
    .bind(c.succession_trained_chara_id_1)
    .bind(c.succession_trained_chara_id_2)
    .bind(c.succession_num)
    .bind(c.speed)
    .bind(c.stamina)
    .bind(c.power)
    .bind(c.wiz)
    .bind(c.guts)
    .bind(c.fans)
    .bind(c.rank_score)
    .bind(c.rank)
    .bind(c.chara_grade)
    .bind(c.talent_level)
    .bind(c.running_style)
    .bind(c.race_cloth_id)
    .bind(c.nickname_id)
    .bind(c.wins)
    .bind(c.proper_ground_turf)
    .bind(c.proper_ground_dirt)
    .bind(c.proper_running_style_nige)
    .bind(c.proper_running_style_senko)
    .bind(c.proper_running_style_sashi)
    .bind(c.proper_running_style_oikomi)
    .bind(c.proper_distance_short)
    .bind(c.proper_distance_mile)
    .bind(c.proper_distance_middle)
    .bind(c.proper_distance_long)
    .bind(c.skill_array.as_ref().unwrap_or(&empty))
    .bind(c.support_card_list.as_ref().unwrap_or(&empty))
    .bind(c.factor_info_array.as_ref().unwrap_or(&empty))
    .bind(c.win_saddle_id_array.as_ref().unwrap_or(&empty))
    .bind(c.succession_chara_array.as_ref().unwrap_or(&empty))
    .bind(register_time)
    .bind(create_time)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

async fn updateCharacter(
    tx: &mut Transaction<'_, Postgres>,
    account_id: &str,
    c: &VeteranCharacter,
) -> Result<()> {
    let empty = serde_json::Value::Array(vec![]);
    let register_time = c.register_time.as_deref().and_then(parseGameTime);
    let create_time = c.create_time.as_deref().and_then(parseGameTime);

    sqlx::query(
        r#"
        UPDATE veteran_characters SET
            card_id = $3, scenario_id = $4, route_id = $5, rarity = $6,
            succession_trained_chara_id_1 = $7,
            succession_trained_chara_id_2 = $8,
            succession_num = $9,
            speed = $10, stamina = $11, power = $12, wiz = $13, guts = $14,
            fans = $15, rank_score = $16, rank = $17,
            chara_grade = $18, talent_level = $19, running_style = $20,
            race_cloth_id = $21, nickname_id = $22, wins = $23,
            proper_ground_turf = $24, proper_ground_dirt = $25,
            proper_running_style_nige = $26, proper_running_style_senko = $27,
            proper_running_style_sashi = $28, proper_running_style_oikomi = $29,
            proper_distance_short = $30, proper_distance_mile = $31,
            proper_distance_middle = $32, proper_distance_long = $33,
            skill_array = $34, support_card_list = $35,
            factor_info_array = $36, win_saddle_id_array = $37,
            succession_chara_array = $38,
            register_time = $39, create_time = $40,
            updated_at = NOW()
        WHERE account_id = $1 AND trained_chara_id = $2
        "#,
    )
    .bind(account_id)
    .bind(c.trained_chara_id)
    .bind(c.card_id)
    .bind(c.scenario_id)
    .bind(c.route_id)
    .bind(c.rarity)
    .bind(c.succession_trained_chara_id_1)
    .bind(c.succession_trained_chara_id_2)
    .bind(c.succession_num)
    .bind(c.speed)
    .bind(c.stamina)
    .bind(c.power)
    .bind(c.wiz)
    .bind(c.guts)
    .bind(c.fans)
    .bind(c.rank_score)
    .bind(c.rank)
    .bind(c.chara_grade)
    .bind(c.talent_level)
    .bind(c.running_style)
    .bind(c.race_cloth_id)
    .bind(c.nickname_id)
    .bind(c.wins)
    .bind(c.proper_ground_turf)
    .bind(c.proper_ground_dirt)
    .bind(c.proper_running_style_nige)
    .bind(c.proper_running_style_senko)
    .bind(c.proper_running_style_sashi)
    .bind(c.proper_running_style_oikomi)
    .bind(c.proper_distance_short)
    .bind(c.proper_distance_mile)
    .bind(c.proper_distance_middle)
    .bind(c.proper_distance_long)
    .bind(c.skill_array.as_ref().unwrap_or(&empty))
    .bind(c.support_card_list.as_ref().unwrap_or(&empty))
    .bind(c.factor_info_array.as_ref().unwrap_or(&empty))
    .bind(c.win_saddle_id_array.as_ref().unwrap_or(&empty))
    .bind(c.succession_chara_array.as_ref().unwrap_or(&empty))
    .bind(register_time)
    .bind(create_time)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

// Called under the account lock, so the combined limit includes concurrent uploads.
fn reconcileIds(
    existing: &HashSet<i64>,
    uploaded: &HashSet<i64>,
    append: bool,
) -> Result<Vec<i64>> {
    let count = if append {
        existing.union(uploaded).count()
    } else {
        uploaded.len()
    };
    if count > MAX_VETERANS {
        return Err(AppError::BadRequest(
            "An account can have at most 512 veterans.".into(),
        ));
    }
    Ok(if append {
        vec![]
    } else {
        existing.difference(uploaded).copied().collect()
    })
}

#[cfg(test)]
mod append_tests {
    use super::*;

    #[test]
    fn appendingKeepsExistingVeteransAndEnforcesTheCombinedLimit() {
        let existing = HashSet::from([1, 2]);
        let incoming = HashSet::from([2, 3]);
        assert!(reconcileIds(&existing, &incoming, true).unwrap().is_empty());
        assert_eq!(reconcileIds(&existing, &incoming, false).unwrap(), vec![1]);
        let full = (1..=512).collect();
        assert!(reconcileIds(&full, &HashSet::from([512]), true).is_ok());
        assert!(reconcileIds(&full, &HashSet::from([513]), true).is_err());
    }
}
