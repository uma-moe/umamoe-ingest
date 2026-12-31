use serde_json::json;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use super::*;

const TRAINERS: [&str; 3] = ["Tunnelblick", "Alb", "Someone"];

/// A Champions Meeting race as the companion sends it for one of its three players.
fn race(player: usize) -> Value {
    let runners: Vec<Value> = (0..9)
        .map(|index| {
            json!({
                "frame_order": index + 1, "trainer_name": TRAINERS[index as usize / 3],
                "trained_chara_id": 4000 + index, "card_id": 100601, "team_id": index / 3 + 1,
                "speed": 1200 + index, "stamina": 900, "pow": 1000, "guts": 500, "wiz": 800,
            })
        })
        .collect();
    let gate = player * 3 + 1;
    json!({
        "room_info": {"room_id": 77, "random_seed": -5, "race_scenario": "recording"},
        "race_horse_data_array": runners,
        "own_gates": [gate, gate + 1, gate + 2],
    })
}

fn changed(player: usize, path: &str, value: Value) -> Value {
    let mut race = race(player);
    *race.pointer_mut(path).unwrap() = value;
    race
}

#[test]
fn everyoneInARoomHasTheSamePrint() {
    let seen = readRace(&race(0)).unwrap();
    let mut other = race(2);
    other["race_horse_data_array"]
        .as_array_mut()
        .unwrap()
        .reverse();
    let other = readRace(&other).unwrap();
    assert!(seen.room.is_some());
    assert_eq!((&other.room, &other.print), (&seen.room, &seen.print));
    let own = |race: &Race| -> Vec<i64> {
        let own = race.runners.iter().filter(|runner| runner.is_own);
        own.map(|runner| runner.gate).collect()
    };
    assert_eq!((own(&seen), own(&other)), (vec![1, 2, 3], vec![7, 8, 9]));

    for (path, value, is_same_room) in [
        ("/room_info/race_scenario", json!("other"), true),
        ("/room_info/random_seed", json!(6), true),
        ("/race_horse_data_array/3/wiz", json!(801), true),
        ("/room_info/room_id", json!(78), false),
        ("/race_horse_data_array/3/trained_chara_id", json!(1), false),
    ] {
        let other = readRace(&changed(0, path, value)).unwrap();
        assert_ne!(other.print, seen.print, "{path}");
        assert_eq!(other.room == seen.room, is_same_room, "{path}");
    }
    let alone = readRace(&changed(0, "/room_info/room_id", json!(0))).unwrap();
    assert_eq!(alone.room, None);
}

#[test]
fn otherUploadsAreNoRace() {
    for payload in [
        json!(null),
        json!({"race_start_params_array": [{}], "race_result_array": [{}]}),
        json!({"race_scenario": "", "race_horse_data_array": [{}, {}]}),
        json!({"race_scenario": "s", "race_horse_data_array": [{}, {}]}),
        json!({"race_scenario": "s", "race_horse_data_array": 5}),
    ] {
        assert_eq!(readRace(&payload), None);
    }
}

#[test]
fn theSecondPlayerGetsAnIdOfTheirOwn() {
    let sent = Uuid::new_v4();
    let own = ownReplayId(sent, "111111111111");
    assert_eq!(own, ownReplayId(sent, "111111111111"));
    assert_ne!(own, ownReplayId(sent, "222222222222"));
    assert_ne!(own, sent);
}

struct Site {
    db: PgPool,
}

impl Site {
    /// The columns come from the backend's migrations.
    async fn open() -> Self {
        let connection: PgConnectOptions = std::env::var("ACCOUNT_TEST_DATABASE_URL")
            .unwrap()
            .parse()
            .unwrap();
        let db = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(connection)
            .await
            .unwrap();
        sqlx::raw_sql(
            "CREATE TEMPORARY TABLE race_replays (replay_id UUID PRIMARY KEY, account_id TEXT, \
                 race_room BYTEA, race_print BYTEA, race_findings TEXT[], \
                 race_confirmed BOOLEAN NOT NULL DEFAULT FALSE); \
             CREATE TEMPORARY TABLE trainer (account_id TEXT PRIMARY KEY, name TEXT); \
             CREATE TEMPORARY TABLE veteran_characters (account_id TEXT, trained_chara_id BIGINT, \
                 speed INT, stamina INT, power INT, guts INT, wiz INT)",
        )
        .execute(&db)
        .await
        .unwrap();
        for (player, name) in TRAINERS.iter().enumerate() {
            sqlx::query("INSERT INTO trainer VALUES ($1, $2)")
                .bind(player.to_string())
                .bind(format!("{name} "))
                .execute(&db)
                .await
                .unwrap();
        }
        Self { db }
    }

    async fn upload(&self, account_id: usize, payload: &Value) -> Uuid {
        let (replay_id, account_id) = (Uuid::new_v4(), account_id.to_string());
        sqlx::query("INSERT INTO race_replays (replay_id, account_id) VALUES ($1, $2)")
            .bind(replay_id)
            .bind(&account_id)
            .execute(&self.db)
            .await
            .unwrap();
        noteRace(&self.db, &account_id, replay_id, payload).await;
        replay_id
    }

    async fn veteran(&self, account_id: usize, veteran: i64, speed: Option<i32>) {
        sqlx::query("INSERT INTO veteran_characters VALUES ($1, $2, $3, 900, 1000, 500, 800)")
            .bind(account_id.to_string())
            .bind(veteran)
            .bind(speed)
            .execute(&self.db)
            .await
            .unwrap();
    }

    async fn expect(&self, replay_id: Uuid, is_confirmed: bool, findings: &[&str]) {
        let judged: (bool, Vec<String>) = sqlx::query_as(
            "SELECT race_confirmed, race_findings FROM race_replays WHERE replay_id = $1",
        )
        .bind(replay_id)
        .fetch_one(&self.db)
        .await
        .unwrap();
        let findings = findings.iter().map(|name| (*name).to_owned()).collect();
        assert_eq!(judged, (is_confirmed, findings));
    }
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn twoPlayersConfirmTheirRace() {
    let site = Site::open().await;
    let first = site.upload(0, &race(0)).await;
    site.expect(first, false, &[]).await;
    // The same player twice is no second witness.
    site.upload(0, &race(0)).await;
    site.expect(first, false, &[]).await;

    let second = site.upload(1, &race(1)).await;
    site.expect(first, true, &[]).await;
    site.expect(second, true, &[]).await;

    // A changed copy only hurts itself, even if the second player deletes the race later.
    let forged = changed(2, "/race_horse_data_array/8/speed", json!(2000));
    let third = site.upload(2, &forged).await;
    site.expect(third, false, &["room_differs"]).await;
    sqlx::query("DELETE FROM race_replays WHERE replay_id = $1")
        .bind(second)
        .execute(&site.db)
        .await
        .unwrap();
    site.upload(2, &forged).await;
    site.expect(first, true, &[]).await;
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn aRoomWithTwoStoriesNeedsAThirdPlayer() {
    let site = Site::open().await;
    let forged = changed(0, "/room_info/race_scenario", json!("another winner"));
    let forged = site.upload(0, &forged).await;
    let honest = site.upload(1, &race(1)).await;
    for replay in [forged, honest] {
        site.expect(replay, false, &["room_differs"]).await;
    }

    let third = site.upload(2, &race(2)).await;
    for replay in [honest, third] {
        site.expect(replay, true, &[]).await;
    }
    site.expect(forged, false, &["room_differs"]).await;
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn aSharedRaceOfSomeoneElseCountsForNobody() {
    let site = Site::open().await;
    let first = site.upload(0, &race(0)).await;

    // Anyone can download a public race. Neither a copy nor a changed one touches the original.
    let mut unmarked = race(1);
    unmarked.as_object_mut().unwrap().remove("own_gates");
    for copy in [
        race(0),
        unmarked,
        changed(0, "/room_info/random_seed", json!(6)),
    ] {
        for account_id in [1, 9] {
            let copy = site.upload(account_id, &copy).await;
            site.expect(copy, false, &["not_in_race"]).await;
        }
    }
    let half = site
        .upload(1, &changed(1, "/own_gates", json!([3, 4])))
        .await;
    site.expect(half, false, &["not_in_race"]).await;
    site.expect(first, false, &[]).await;
}

fn teamTrials(rounds: usize) -> Value {
    let starts: Vec<Value> = (0..rounds)
        .map(|round| {
            let base = (round * 3) as i64;
            let mut horses = Vec::new();
            for slot in 0..3_i64 {
                horses.push(json!({
                    "frame_order": slot + 1,
                    "team_id": 1,
                    "trainer_name": TRAINERS[0],
                    "trained_chara_id": 4000 + base + slot,
                    "card_id": 100601,
                    "speed": 1200 + base + slot,
                    "stamina": 900,
                    "pow": 1000,
                    "guts": 500,
                    "wiz": 800,
                }));
            }
            for slot in 0..3_i64 {
                horses.push(json!({
                    "frame_order": slot + 4,
                    "team_id": 2,
                    "trainer_name": TRAINERS[1],
                    "trained_chara_id": 5000 + base + slot,
                    "card_id": 100701,
                    "speed": 1150 + base + slot,
                    "stamina": 850,
                    "pow": 950,
                    "guts": 450,
                    "wiz": 750,
                }));
            }
            for slot in 0..2_i64 {
                horses.push(json!({
                    "frame_order": slot + 7,
                    "team_id": 0,
                    "trainer_name": "",
                    "trained_chara_id": 0,
                    "card_id": 100101,
                    "speed": 600,
                    "stamina": 600,
                    "pow": 600,
                    "guts": 600,
                    "wiz": 600,
                }));
            }
            json!({
                "random_seed": -10 - round as i64,
                "race_horse_data_array": horses,
            })
        })
        .collect();
    let results: Vec<Value> = (0..rounds)
        .map(|round| {
            json!({
                "race_scenario": format!("tt-recording-{round}"),
                "team_total_score": 80_000,
            })
        })
        .collect();
    json!({
        "race_start_params_array": starts,
        "race_result_array": results,
    })
}

fn veteranRow(id: i64, speed: i32) -> (i64, Vec<Option<i32>>) {
    (
        id,
        vec![Some(speed), Some(900), Some(1000), Some(500), Some(800)],
    )
}

#[test]
fn teamTrialsParsesAcrossRoundsWithoutARoom() {
    let payload = teamTrials(5);
    let parsed = readRace(&payload).unwrap();
    assert_eq!(parsed.room, None);
    assert_eq!(parsed.runners.len(), 40);
    assert_eq!(
        parsed.runners.iter().filter(|runner| runner.is_own).count(),
        15
    );

    let mut reordered = payload.clone();
    reordered["race_start_params_array"][2]["race_horse_data_array"]
        .as_array_mut()
        .unwrap()
        .reverse();
    assert_eq!(readRace(&reordered).unwrap().print, parsed.print);

    for (path, value) in [
        ("/race_result_array/4/race_scenario", json!("other")),
        ("/race_start_params_array/1/random_seed", json!(99)),
        (
            "/race_start_params_array/3/race_horse_data_array/0/speed",
            json!(1400),
        ),
        (
            "/race_start_params_array/0/race_horse_data_array/0/trained_chara_id",
            json!(9999),
        ),
    ] {
        let mut mutated = payload.clone();
        *mutated.pointer_mut(path).unwrap() = value;
        assert_ne!(readRace(&mutated).unwrap().print, parsed.print, "{path}");
    }

    let wrapped = json!({ "data": payload });
    assert_eq!(readRace(&wrapped).unwrap().print, parsed.print);

    let mut scenario_on_start = teamTrials(2);
    scenario_on_start["race_result_array"] = json!([{"team_total_score": 80_000}, {}]);
    scenario_on_start["race_start_params_array"][0]["race_scenario"] = json!("start-recording");
    assert!(readRace(&scenario_on_start).is_some());

    let mut no_scenario = teamTrials(2);
    no_scenario["race_result_array"] = json!([{"race_scenario": ""}, {}]);
    assert_eq!(readRace(&no_scenario), None);

    let mut custom_gates = teamTrials(1);
    custom_gates["race_start_params_array"][0]["own_gates"] = json!([4, 5, 6]);
    let parsed_gates = readRace(&custom_gates).unwrap();
    let own_gates: Vec<i64> = parsed_gates
        .runners
        .iter()
        .filter(|runner| runner.is_own)
        .map(|runner| runner.gate)
        .collect();
    assert_eq!(own_gates, vec![4, 5, 6]);
}

#[test]
fn cleanTeamTrialsHasNoFindings() {
    let mut payload = teamTrials(3);
    payload["race_start_params_array"][0]["race_horse_data_array"][3]["trained_chara_id"] =
        json!(4000);
    payload["race_start_params_array"][0]["race_horse_data_array"][3]["speed"] = json!(1999);
    let race = readRace(&payload).unwrap();
    let veterans: Vec<(i64, Vec<Option<i32>>)> = (0..9)
        .map(|slot| veteranRow(4000 + slot, 1200 + slot as i32))
        .collect();

    assert_eq!(
        checkFindings(&race, Some("Tunnelblick "), &veterans),
        vec![]
    );
}

#[test]
fn teamTrialsDetectsMismatchedVeteranStats() {
    let mut payload = teamTrials(3);
    payload["race_start_params_array"][2]["race_horse_data_array"][1]["speed"] = json!(1600);
    let race = readRace(&payload).unwrap();
    let veterans = vec![veteranRow(4007, 1207)];

    assert_eq!(
        checkFindings(&race, Some(TRAINERS[0]), &veterans),
        vec![RaceFinding::RunnerDiffers]
    );
}

#[test]
fn teamTrialsDetectsWrongTrainer() {
    let race = readRace(&teamTrials(2)).unwrap();
    assert_eq!(
        checkFindings(&race, Some(TRAINERS[1]), &[]),
        vec![RaceFinding::NotInRace]
    );
    assert_eq!(
        checkFindings(&race, Some(TRAINERS[2]), &[]),
        vec![RaceFinding::NotInRace]
    );
    assert_eq!(
        checkFindings(&race, None, &[]),
        vec![RaceFinding::NotInRace]
    );

    let mut tampered = teamTrials(2);
    tampered["race_start_params_array"][1]["race_horse_data_array"][2]["trainer_name"] =
        json!(TRAINERS[2]);
    let tampered_race = readRace(&tampered).unwrap();
    assert_eq!(
        checkFindings(&tampered_race, Some(TRAINERS[0]), &[]),
        vec![RaceFinding::NotInRace]
    );

    let mut empty_gates = teamTrials(1);
    empty_gates["own_gates"] = json!([]);
    let empty_race = readRace(&empty_gates).unwrap();
    assert_eq!(
        checkFindings(&empty_race, Some(TRAINERS[0]), &[]),
        vec![RaceFinding::NotInRace]
    );

    let mut both = teamTrials(2);
    both["race_start_params_array"][0]["race_horse_data_array"][0]["speed"] = json!(1600);
    let both_race = readRace(&both).unwrap();
    assert_eq!(
        checkFindings(&both_race, Some(TRAINERS[1]), &[veteranRow(4000, 1200)]),
        vec![RaceFinding::NotInRace, RaceFinding::RunnerDiffers]
    );
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn teamTrialsWritesFindingsWithoutARoom() {
    let site = Site::open().await;
    site.veteran(0, 4000, Some(1200)).await;
    site.veteran(0, 4004, Some(1204)).await;
    site.veteran(0, 5000, Some(1)).await;

    let clean = site.upload(0, &teamTrials(2)).await;
    site.expect(clean, false, &[]).await;
    let room: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT race_room FROM race_replays WHERE replay_id = $1")
            .bind(clean)
            .fetch_one(&site.db)
            .await
            .unwrap();
    assert_eq!(room, None);

    let mut forged = teamTrials(2);
    forged["race_start_params_array"][1]["race_horse_data_array"][1]["speed"] = json!(1600);
    let forged_id = site.upload(0, &forged).await;
    site.expect(forged_id, false, &["runner_differs"]).await;

    let stolen_id = site.upload(1, &teamTrials(2)).await;
    site.expect(stolen_id, false, &["not_in_race"]).await;
}

#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn ownRunnersHaveToBeOwnVeterans() {
    let site = Site::open().await;
    site.veteran(0, 4000, Some(1200)).await;
    site.veteran(0, 4001, None).await;
    // Numbers are per trainer, so neither of these says anything about the first player's.
    site.veteran(0, 4003, Some(1)).await;
    site.veteran(1, 4002, Some(1)).await;
    let honest = site.upload(0, &race(0)).await;
    site.expect(honest, false, &[]).await;

    let forged = changed(0, "/race_horse_data_array/0/speed", json!(1600));
    let forged = site.upload(0, &forged).await;
    site.expect(forged, false, &["runner_differs"]).await;
    site.expect(honest, false, &[]).await;
}
