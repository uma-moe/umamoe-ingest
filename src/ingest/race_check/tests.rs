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
