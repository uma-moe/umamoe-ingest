//! Compares an uploaded race with what we already know about its room and its runners.
//!
//! Champions Meeting and room match races are the same for everyone in the room. When two of them
//! upload it independently, both uploads have to agree. The backend also runs every race again on
//! our engine, which finds changed runners and results.
//!
//! The companion removes every trainer ID before an upload and says instead in `own_gates` which
//! runners are its player's.

use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

pub use crate::types::race_check::RaceFinding;
use crate::types::race_check::{Race, Runner};

const MAX_RUNNERS: usize = 18;

/// The companion names a race by its content, so everyone in the room sends the same ID. Whoever
/// comes second gets an ID of their own.
pub fn ownReplayId(replay_id: Uuid, account_id: &str) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"race-replay-of-account\0");
    hash.update(replay_id.as_bytes());
    hash.update(account_id.as_bytes());
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hash.finalize()[..16]);
    uuid::Builder::from_sha1_bytes(bytes).into_uuid()
}

/// Notes what speaks against a stored race. The upload itself never fails because of it.
pub async fn noteRace(db: &PgPool, account_id: &str, replay_id: Uuid, payload: &Value) {
    let Some(race) = readRace(payload) else {
        return;
    };
    if let Err(error) = compare(db, account_id, replay_id, &race).await {
        tracing::warn!(%error, %replay_id, "could not check a race");
    }
}

async fn compare(
    db: &PgPool,
    account_id: &str,
    replay_id: Uuid,
    race: &Race,
) -> Result<(), sqlx::Error> {
    let own: Vec<&Runner> = race.runners.iter().filter(|runner| runner.is_own).collect();
    let trainer: Option<String> =
        sqlx::query_scalar("SELECT name FROM trainer WHERE account_id = $1")
            .bind(account_id)
            .fetch_optional(db)
            .await?
            .flatten();
    let is_theirs =
        |runner: &&Runner| Some(runner.trainer.trim()) == trainer.as_deref().map(str::trim);

    let mut findings = Vec::new();
    if own.is_empty() || !own.iter().all(is_theirs) {
        findings.push(RaceFinding::NotInRace);
    }
    if differsFromVeterans(db, account_id, &own).await? {
        findings.push(RaceFinding::RunnerDiffers);
    }

    let names: Vec<&str> = findings.iter().map(|finding| finding.name()).collect();
    sqlx::query(
        "UPDATE race_replays SET race_room = $2, race_print = $3, race_findings = $4 \
         WHERE replay_id = $1",
    )
    .bind(replay_id)
    .bind(&race.room)
    .bind(&race.print)
    .bind(&names)
    .execute(db)
    .await?;

    // The print is stored by now. When two players upload at the same time, at least one of them
    // sees the other. An upload with a finding of its own says nothing about anyone else's.
    let Some(room) = &race.room else {
        return Ok(());
    };
    let changed = sqlx::query(
        r#"
        WITH room AS (
            SELECT replay_id, account_id, race_print, race_confirmed
            FROM race_replays
            WHERE race_room = $1 AND NOT race_findings && ARRAY['not_in_race', 'runner_differs']
            ORDER BY replay_id
            FOR UPDATE
        ), judged AS (
            SELECT replay_id,
                   race_confirmed OR EXISTS (
                       SELECT 1 FROM room other
                       WHERE other.race_print = room.race_print
                         AND other.account_id <> room.account_id) AS confirmed,
                   EXISTS (
                       SELECT 1 FROM room other
                       WHERE other.race_print <> room.race_print) AS differs
            FROM room
        )
        UPDATE race_replays
        SET race_confirmed = judged.confirmed,
            race_findings = CASE WHEN judged.confirmed THEN '{}' ELSE ARRAY['room_differs'] END
        FROM judged
        WHERE race_replays.replay_id = judged.replay_id AND (judged.confirmed OR judged.differs)
        "#,
    )
    .bind(room)
    .execute(db)
    .await?;
    if changed.rows_affected() > 0 {
        tracing::info!(%replay_id, rows = changed.rows_affected(), "compared a room");
    }
    Ok(())
}

/// Whether a runner has other stats than the same veteran in the player's list. They never change.
async fn differsFromVeterans(
    db: &PgPool,
    account_id: &str,
    own: &[&Runner],
) -> Result<bool, sqlx::Error> {
    let ids: Vec<i64> = own.iter().map(|runner| runner.veteran).collect();
    let veterans: Vec<(i64, Vec<Option<i32>>)> = sqlx::query_as(
        "SELECT trained_chara_id, ARRAY[speed, stamina, power, guts, wiz] \
         FROM veteran_characters WHERE account_id = $1 AND trained_chara_id = ANY ($2)",
    )
    .bind(account_id)
    .bind(&ids)
    .fetch_all(db)
    .await?;

    Ok(veterans.iter().any(|(id, known)| {
        let is_other = |runner: &&&Runner| {
            let mut pairs = known.iter().zip(runner.stats);
            pairs.any(|(known, seen)| known.is_some_and(|known| i64::from(known) != seen))
        };
        own.iter()
            .filter(|runner| runner.veteran == *id)
            .any(|runner| is_other(&runner))
    }))
}

/// `None` for anything but a single race with a recording, such as Team Trials.
fn readRace(payload: &Value) -> Option<Race> {
    let room = payload.get("room_info").unwrap_or(&Value::Null);
    let find = |key: &str| payload.get(key).or_else(|| room.get(key));
    let scenario = find("race_scenario")?.as_str()?.trim();
    let entries = find("race_horse_data_array")?.as_array()?;
    if scenario.is_empty() || !(2..=MAX_RUNNERS).contains(&entries.len()) {
        return None;
    }
    let own_gates: Vec<i64> = payload
        .get("own_gates")
        .and_then(Value::as_array)
        .map(|gates| gates.iter().filter_map(Value::as_i64).collect())
        .unwrap_or_default();
    let mut runners = entries
        .iter()
        .map(|entry| readRunner(entry, &own_gates))
        .collect::<Option<Vec<Runner>>>()?;
    runners.sort_by_key(|runner| runner.gate);

    let mut start = Sha256::new();
    let room_id = find("room_id").and_then(Value::as_i64).unwrap_or(0);
    start.update(room_id.to_le_bytes());
    for runner in &runners {
        start.update(runner.gate.to_le_bytes());
        start.update(runner.veteran.to_le_bytes());
    }

    let mut print = start.clone();
    let seed = find("random_seed").and_then(Value::as_i64).unwrap_or(0);
    print.update(seed.to_le_bytes());
    for stat in runners.iter().flat_map(|runner| runner.stats) {
        print.update(stat.to_le_bytes());
    }
    print.update(scenario);
    Some(Race {
        room: (room_id > 0).then(|| start.finalize().to_vec()),
        print: print.finalize().to_vec(),
        runners,
    })
}

fn readRunner(entry: &Value, own_gates: &[i64]) -> Option<Runner> {
    let read = |key: &str| entry.get(key).and_then(Value::as_i64);
    let gate = read("frame_order")?;
    let trainer = entry.get("trainer_name").and_then(Value::as_str);
    Some(Runner {
        gate,
        is_own: own_gates.contains(&gate),
        trainer: trainer.unwrap_or_default().to_owned(),
        veteran: read("trained_chara_id").unwrap_or(0),
        stats: [
            read("speed")?,
            read("stamina")?,
            read("pow")?,
            read("guts")?,
            read("wiz")?,
        ],
    })
}

#[cfg(test)]
mod tests;
