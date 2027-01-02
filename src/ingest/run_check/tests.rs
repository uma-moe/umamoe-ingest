use chrono::TimeDelta;
use serde_json::json;
use uuid::Uuid;

use super::*;

const TURNS: i32 = 78;
const DECK: [i32; 6] = [30025, 30028, 30022, 30019, 30015, 30052];

/// Plays a career the way the server answers it. The seed stands for the luck of the game.
struct Career {
    seed: u32,
    stats: [i32; 5],
    fans: i64,
    turns: Vec<TrainingTurnInput>,
}

impl Career {
    fn play(seed: u32) -> Self {
        let mut career = Self {
            seed,
            stats: [150, 115, 135, 129, 102],
            fans: 1,
            turns: Vec::new(),
        };
        for turn in 1..=TURNS {
            career.playTurn(turn);
        }
        career
    }

    fn roll(&mut self, below: u32) -> i32 {
        self.seed = self
            .seed
            .wrapping_mul(1_664_525)
            .wrapping_add(1_013_904_223);
        ((self.seed >> 16) % below) as i32
    }

    fn trainee(&self) -> Value {
        let [speed, stamina, power, guts, wiz] = self.stats;
        json!({
            "speed": speed, "stamina": stamina, "power": power, "guts": guts, "wiz": wiz,
            "max_speed": 1400, "max_stamina": 1400, "max_power": 1400, "max_guts": 1400,
            "max_wiz": 1400, "fans": self.fans, "skill_point": 120,
            "skill_array": [{"skill_id": 100061, "level": 2}],
        })
    }

    fn playTurn(&mut self, turn: i32) {
        let offers: Vec<[i32; 5]> = (0..5)
            .map(|stat| {
                let mut offer = [0; 5];
                offer[stat] = 10 + turn / 4 + self.roll(12);
                offer[(stat + 2) % 5] = 4 + self.roll(8);
                offer
            })
            .collect();
        let commands: Vec<Value> = offers
            .iter()
            .zip([101, 105, 102, 103, 106])
            .map(|(offer, id)| {
                let gains: Vec<Value> = (0..5)
                    .filter(|&stat| offer[stat] > 0)
                    .map(|stat| json!({"target_type": stat + 1, "value": offer[stat]}))
                    .chain([json!({"target_type": 30, "value": 5})])
                    .collect();
                json!({
                    "command_id": id,
                    "params_inc_dec_info_array": gains,
                    "training_partner_array": [self.roll(7), self.roll(7)],
                })
            })
            .collect();
        let home = json!({
            "single_mode_load_common": {
                "chara_info": self.trainee(),
                "home_info": {"command_info_array": commands},
            }
        });

        let kind = self.roll(10);
        match kind {
            0 => self.fans += 8000,
            1 => {}
            2 => self.stats[0] = (self.stats[0] - 10).max(1),
            _ => {
                let offer = offers[self.roll(5) as usize];
                for (stat, gain) in self.stats.iter_mut().zip(offer) {
                    *stat = (*stat + gain).min(1400);
                }
            }
        }
        let event = self.roll(5) as usize;
        self.stats[event] = (self.stats[event] + self.roll(20)).min(1400);
        if turn == TURNS {
            self.stats = self.stats.map(|stat| stat + 40);
        }
        let mut events = Vec::new();
        if turn == TURNS || kind == 0 {
            events.push(json!({
                "captured_at": at(turn, 9).to_rfc3339(),
                "data": {"chara_info": self.trainee()},
            }));
        }
        self.turns.push(TrainingTurnInput {
            turn,
            capture_id: None,
            captured_at: Some(at(turn, 1)),
            payload: json!({"schema": "cygames.single_mode.turn.v1", "home": home, "events": events}),
        });
    }

    fn result(&self) -> RunResult {
        let rating = rating::ratingRange(&self.trainee(), self.stats).unwrap();
        RunResult {
            stats: Some(self.stats),
            rating: Some(i64::from(rating.least) + 120),
            card_id: Some(100601),
            deck: DECK.to_vec(),
        }
    }

    fn log(&self) -> RunLog {
        let mut log = RunLog::default();
        log.observeBuild(Some(100601), &DECK);
        for entry in &self.turns {
            log.observe(entry, at(entry.turn, 2));
        }
        log
    }
}

fn at(turn: i32, seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_798_000_000 + i64::from(turn) * 20 + seconds, 0).unwrap()
}

fn trainee(turn: &mut TrainingTurnInput) -> &mut Value {
    &mut turn.payload["home"]["single_mode_load_common"]["chara_info"]
}

fn judged(log: &RunLog, result: &RunResult) -> (Verdict, Vec<Finding>) {
    log.judge(result)
}

#[test]
fn honestCareersPass() {
    for seed in 0..500 {
        let career = Career::play(seed);
        assert_eq!(
            judged(&career.log(), &career.result()),
            (Verdict::Passed, Vec::new()),
            "seed {seed}"
        );
    }
}

#[test]
fn theStateSurvivesTheDatabase() {
    let career = Career::play(1);
    let mut log = RunLog::default();
    log.observeBuild(Some(100601), &DECK);
    for entry in &career.turns {
        log.observe(entry, at(entry.turn, 2));
        log = serde_json::from_value(serde_json::to_value(&log).unwrap()).unwrap();
    }
    assert_eq!(log, career.log());
    assert!(serde_json::to_string(&log).unwrap().len() < 1500);
}

#[test]
fn aTurnThatGrowsIsOneTurn() {
    let career = Career::play(1);
    let mut log = RunLog::default();
    log.observeBuild(Some(100601), &DECK);
    for entry in &career.turns {
        let mut opened = entry.clone();
        opened.payload["events"] = json!([]);
        log.observe(&opened, at(entry.turn, 2));
        log.observe(entry, at(entry.turn, 10));
    }
    assert_eq!(judged(&log, &career.result()).0, Verdict::Passed);
}

#[test]
fn aBetterResultIsNotTheEndWeSaw() {
    let career = Career::play(2);
    let mut result = career.result();
    result.stats.as_mut().unwrap()[0] += 1;
    assert_eq!(
        judged(&career.log(), &result),
        (Verdict::Incomplete, vec![Finding::EndUnseen])
    );
}

#[test]
fn theRatingHasToFitTheTrainee() {
    let career = Career::play(3);
    let log = career.log();
    for (rating, expected) in [
        (None, Finding::RatingUnknown),
        (Some(99_999), Finding::RatingWrong),
        (Some(100), Finding::RatingWrong),
    ] {
        let result = RunResult {
            rating,
            ..career.result()
        };
        assert_eq!(judged(&log, &result).1, vec![expected]);
    }
}

/// Adds something to every stat from turn to turn and leaves the trainings as they were.
fn raised(seed: u32, extra: i32) -> Career {
    let mut career = Career::play(seed);
    let raise = |chara: &mut Value, turn: i32| {
        for (stat, limit) in STATS.into_iter().zip(LIMITS) {
            chara[stat] = json!(chara[stat].as_i64().unwrap() + i64::from(extra * (turn - 1)));
            chara[limit] = json!(9999);
        }
    };
    for entry in &mut career.turns {
        let turn = entry.turn;
        for event in entry.payload["events"].as_array_mut().unwrap() {
            raise(&mut event["data"]["chara_info"], turn);
        }
        raise(trainee(entry), turn);
    }
    career.stats = career.stats.map(|stat| stat + extra * (TURNS - 1));
    career
}

#[test]
fn growthNeedsTrainings() {
    for seed in 0..100 {
        let career = raised(seed, 20);
        let (verdict, findings) = judged(&career.log(), &career.result());
        assert_eq!(verdict, Verdict::Failed);
        assert_eq!(findings, vec![Finding::GainsUnexplained], "seed {seed}");
    }
}

#[test]
fn mostTurnsNeedTheirTraining() {
    let career = Career::play(13);
    let mut log = career.log();
    log.gain_turns = 40;
    log.explained_turns = 30;
    assert_eq!(judged(&log, &career.result()).0, Verdict::Passed);
    log.explained_turns = 29;
    assert_eq!(
        judged(&log, &career.result()).1,
        vec![Finding::GainsUnexplained]
    );
}

/// Plays turn 1 to 2 with one offered training of 20 speed.
fn afterOneTurn(before: Value, after: Value) -> RunLog {
    let mut log = RunLog::default();
    for (turn, trainee) in [(1, before), (2, after)] {
        let entry = TrainingTurnInput {
            turn,
            capture_id: None,
            captured_at: None,
            payload: json!({"home": {
                "chara_info": trainee,
                "home_info": {"command_info_array": [{
                    "command_id": 101,
                    "params_inc_dec_info_array": [{"target_type": 1, "value": 20}],
                }]},
            }}),
        };
        log.observe(&entry, at(turn, 0));
    }
    log
}

#[test]
fn aTrainingCanEndAtTheLimitButNotOnARaceDay() {
    let trainee = |speed: i32, power: i32, fans: i32| {
        json!({
            "speed": speed, "stamina": 100, "power": power, "guts": 100, "wiz": 100,
            "max_speed": 400, "max_stamina": 400, "max_power": 400, "max_guts": 400,
            "max_wiz": 400, "fans": fans,
        })
    };
    let explained = |before: Value, after: Value| {
        let log = afterOneTurn(before, after);
        (log.gain_turns, log.explained_turns, log.gained_by_training)
    };

    assert_eq!(
        explained(trainee(100, 100, 1), trainee(120, 110, 1)),
        (1, 1, 20)
    );
    assert_eq!(
        explained(trainee(390, 100, 1), trainee(400, 120, 1)),
        (1, 1, 20)
    );
    assert_eq!(
        explained(trainee(380, 100, 1), trainee(390, 120, 1)),
        (1, 0, 0)
    );
    assert_eq!(
        explained(trainee(100, 100, 1), trainee(120, 110, 900)),
        (0, 0, 0)
    );
}

#[test]
fn anOldTurnChangesNothing() {
    let career = Career::play(14);
    let log = career.log();
    let mut late = log.clone();
    late.observe(&career.turns[20], at(TURNS + 1, 0));
    assert_eq!(late, log);
}

#[test]
fn theEndCannotAddEverything() {
    let mut career = Career::play(15);
    career.stats[0] += 700;
    let chara = career.trainee();
    career.turns.last_mut().unwrap().payload["events"] = json!([{"data": {"chara_info": chara}}]);
    assert_eq!(
        judged(&career.log(), &career.result()),
        (Verdict::Failed, vec![Finding::GainTooBig])
    );
}

/// Smaller raises still hold the offered training, but they show on turns without an event.
#[test]
fn quietTurnsAreMeasured() {
    let mut honest = Career::play(12);
    let mut cheated = raised(12, 2);
    for career in [&mut honest, &mut cheated] {
        // Turn 20 to 21, without the event of the simulation.
        let before = trainee(&mut career.turns[19]).clone();
        let after = trainee(&mut career.turns[20]);
        for (stat, gain) in STATS.into_iter().zip([12, 0, 5, 0, 0]) {
            after[stat] = json!(before[stat].as_i64().unwrap() + gain);
        }
        let home = &mut career.turns[19].payload["home"];
        home["single_mode_load_common"]["home_info"]["command_info_array"] = json!([{
            "command_id": 101,
            "params_inc_dec_info_array": [
                {"target_type": 1, "value": 10}, {"target_type": 3, "value": 5}
            ],
        }]);
        home["venus_data_set"] = json!({"command_info_array": [{
            "command_id": 101,
            "params_inc_dec_info_array": [{"target_type": 1, "value": 2}],
        }]});
    }
    let measure = |career: &Career| {
        let mut log = RunLog::default();
        for entry in &career.turns[19..21] {
            log.observe(entry, at(entry.turn, 2));
        }
        (log.quiet_turns, log.exact_turns)
    };
    assert_eq!(measure(&honest), (1, 1));
    trainee(&mut cheated.turns[20])["speed"] = json!(900);
    assert_eq!(measure(&cheated), (1, 0));

    honest.turns[19].payload["events"] = json!([{"data": {}}]);
    assert_eq!(measure(&honest), (0, 0), "events add their own gains");
}

#[test]
fn inventedGainsAreFound() {
    let mut career = Career::play(4);
    for turn in career.turns.iter_mut().filter(|turn| turn.turn > 40) {
        let speed = &mut trainee(turn)["speed"];
        *speed = json!(speed.as_i64().unwrap() + 400);
    }
    for turn in &mut career.turns {
        trainee(turn)["max_speed"] = json!(9999);
    }
    assert!(career.log().findings.contains(&Finding::GainTooBig));

    let mut strong = Career::play(4);
    trainee(&mut strong.turns[0])["speed"] = json!(1200);
    assert!(strong.log().findings.contains(&Finding::GainTooBig));

    let mut swapped = Career::play(4);
    for turn in &mut swapped.turns {
        let chara = trainee(turn);
        let speed = chara["speed"].take();
        chara["speed"] = chara["wiz"].take();
        chara["wiz"] = speed;
    }
    swapped.stats.swap(0, 4);
    let (verdict, findings) = judged(&swapped.log(), &swapped.result());
    assert_eq!(verdict, Verdict::Failed);
    assert!(findings.contains(&Finding::GainsUnexplained));
}

#[test]
fn onlyWholeLiveCareersPass() {
    let career = Career::play(5);
    let observe = |turns: &[TrainingTurnInput], seconds: i64| {
        let mut log = RunLog::default();
        log.observeBuild(Some(100601), &DECK);
        for (index, entry) in turns.iter().enumerate() {
            log.observe(entry, at(1, 0) + TimeDelta::seconds(index as i64 * seconds));
        }
        judged(&log, &career.result())
    };

    assert_eq!(observe(&career.turns, 20).0, Verdict::Passed);
    assert_eq!(
        observe(&career.turns[1..], 20),
        (Verdict::Incomplete, vec![Finding::StartedLate])
    );
    let mut gap = career.turns.clone();
    gap.remove(40);
    assert_eq!(
        observe(&gap, 20),
        (Verdict::Incomplete, vec![Finding::TurnsMissing])
    );
    assert_eq!(
        observe(&career.turns, 0),
        (Verdict::Incomplete, vec![Finding::Rushed])
    );
    assert_eq!(
        observe(&career.turns[..70], 20),
        (Verdict::Incomplete, vec![Finding::EndUnseen])
    );
    let (verdict, findings) = judged(&RunLog::default(), &career.result());
    assert_eq!(verdict, Verdict::Incomplete);
    assert!(findings.contains(&Finding::TurnsMissing));
}

#[test]
fn aShortOutageIsForgiven() {
    let career = Career::play(6);
    let mut log = RunLog::default();
    log.observeBuild(Some(100601), &DECK);
    for entry in &career.turns {
        // The turns 30 to 45 arrive together, once we are back.
        let turn = if (30..45).contains(&entry.turn) {
            45
        } else {
            entry.turn
        };
        log.observe(entry, at(turn, 2));
    }
    assert_eq!(judged(&log, &career.result()).0, Verdict::Passed);
}

#[test]
fn theBuildCannotChange() {
    let career = Career::play(7);
    let log = career.log();
    let mut result = career.result();
    result.deck.reverse();
    assert_eq!(judged(&log, &result).0, Verdict::Passed);
    result.deck[0] = 30099;
    assert_eq!(
        judged(&log, &result),
        (Verdict::Failed, vec![Finding::BuildChanged])
    );
    let result = RunResult {
        card_id: Some(100701),
        ..career.result()
    };
    assert_eq!(judged(&log, &result).0, Verdict::Failed);
}

#[test]
fn oddUploadsAreHarmless() {
    let mut log = RunLog::default();
    for payload in [
        json!(null),
        json!([]),
        json!({"home": null, "events": [null]}),
        json!({"home": {"chara_info": {"speed": -5}, "home_info": {"command_info_array": 3}}}),
        json!({"home": {"chara_info": {"speed": 1e300}}, "events": [{"data": {"chara_info": 1}}]}),
        json!({"turn": 1, "stats": [150, 115, 135, 129, 102]}),
    ] {
        log.observe(
            &TrainingTurnInput {
                turn: log.turn + 1,
                capture_id: None,
                captured_at: None,
                payload,
            },
            at(1, 0),
        );
    }
    assert_eq!(log.last, None);
}

#[test]
fn aStoredTurnIsClosed() {
    let career = Career::play(8);
    let mut log = RunLog::default();
    for entry in &career.turns[..10] {
        log.observe(entry, at(entry.turn, 2));
    }
    let saved: Vec<i16> = (1..=10).collect();
    let open = |turns: &[i32], saved: &[i16], is_finished: bool| {
        let mut uploaded: Vec<TrainingTurnInput> = turns
            .iter()
            .map(|&turn| career.turns[turn as usize - 1].clone())
            .collect();
        closeTurns(&mut uploaded, Some(&log), saved, is_finished);
        uploaded.iter().map(|entry| entry.turn).collect::<Vec<_>>()
    };

    assert_eq!(open(&[9, 10, 11], &saved, false), [10, 11]);
    assert_eq!(open(&[9, 10, 11], &saved, true), [11]);
    assert_eq!(open(&[3], &[1, 2, 4], false), [3], "a gap can be filled");
}

#[test]
fn localArchiveMultiTurnBatchPassesWithoutRushed() {
    let career = Career::play(21);
    let completed_at = at(TURNS, 30);
    let mut batch_turns = career.turns.clone();
    for entry in &mut batch_turns {
        entry.captured_at = None;
    }
    batch_turns.reverse();

    let log = applyArchiveTurns(
        RunLog::default(),
        false,
        &batch_turns,
        (Some(100601), &DECK),
        completed_at,
    );
    let result = career.result();
    assert_eq!(
        log.judge(&result),
        (Verdict::Incomplete, vec![Finding::Rushed])
    );
    assert_eq!(log.judgeArchive(&result), (Verdict::Passed, Vec::new()));

    let mut rapid_turns = career.turns.clone();
    for (index, entry) in rapid_turns.iter_mut().enumerate() {
        entry.captured_at = Some(at(1, 0) + TimeDelta::seconds(index as i64));
    }
    let rapid_log = applyArchiveTurns(
        RunLog::default(),
        false,
        &rapid_turns,
        (Some(100601), &DECK),
        completed_at,
    );
    assert_eq!(
        rapid_log.judgeArchive(&result),
        (Verdict::Passed, Vec::new())
    );
}

#[test]
fn localArchiveTamperedGainsStillFail() {
    let completed_at = at(TURNS, 30);

    let mut boosted = Career::play(22);
    for turn in boosted.turns.iter_mut().filter(|turn| turn.turn > 40) {
        let speed = &mut trainee(turn)["speed"];
        *speed = json!(speed.as_i64().unwrap() + 400);
        trainee(turn)["max_speed"] = json!(9999);
        for event in turn.payload["events"].as_array_mut().unwrap() {
            let speed = &mut event["data"]["chara_info"]["speed"];
            *speed = json!(speed.as_i64().unwrap() + 400);
            event["data"]["chara_info"]["max_speed"] = json!(9999);
        }
    }
    boosted.stats[0] += 400;
    let boosted_log = applyArchiveTurns(
        RunLog::default(),
        false,
        &boosted.turns,
        (Some(100601), &DECK),
        completed_at,
    );
    let (verdict, findings) = boosted_log.judgeArchive(&boosted.result());
    assert_eq!(verdict, Verdict::Failed);
    assert!(findings.contains(&Finding::GainTooBig));
    assert!(!findings.contains(&Finding::Rushed));

    let unexplained = raised(23, 20);
    let unexplained_log = applyArchiveTurns(
        RunLog::default(),
        false,
        &unexplained.turns,
        (Some(100601), &DECK),
        completed_at,
    );
    assert_eq!(
        unexplained_log.judgeArchive(&unexplained.result()),
        (Verdict::Failed, vec![Finding::GainsUnexplained])
    );

    let clean = Career::play(24);
    let clean_log = applyArchiveTurns(
        RunLog::default(),
        false,
        &clean.turns,
        (Some(100601), &DECK),
        completed_at,
    );
    let bad_rating = RunResult {
        rating: Some(99_999),
        ..clean.result()
    };
    assert_eq!(
        clean_log.judgeArchive(&bad_rating),
        (Verdict::Failed, vec![Finding::RatingWrong])
    );

    let mut bad_deck = clean.result();
    bad_deck.deck[0] = 30099;
    assert_eq!(
        clean_log.judgeArchive(&bad_deck),
        (Verdict::Failed, vec![Finding::BuildChanged])
    );
}

#[test]
fn localArchiveUpgradesIncompleteLogWhileGuardingBuild() {
    let career = Career::play(25);
    let completed_at = at(TURNS, 30);

    let mut partial = RunLog::default();
    partial.observeBuild(Some(100601), &DECK);
    for entry in &career.turns[1..30] {
        partial.observe(entry, at(entry.turn, 2));
    }
    assert!(partial.findings.contains(&Finding::StartedLate));

    let upgraded = applyArchiveTurns(
        partial.clone(),
        false,
        &career.turns,
        (Some(100601), &DECK),
        completed_at,
    );
    assert_eq!(
        upgraded.judgeArchive(&career.result()),
        (Verdict::Passed, Vec::new())
    );

    let mut other_deck = DECK;
    other_deck[0] = 30099;
    let swapped = applyArchiveTurns(
        partial,
        false,
        &career.turns,
        (Some(100601), &other_deck),
        completed_at,
    );
    let (verdict, findings) = swapped.judgeArchive(&career.result());
    assert_eq!(verdict, Verdict::Failed);
    assert!(findings.contains(&Finding::BuildChanged));

    let mut first_half = RunLog::default();
    first_half.observeBuild(Some(100601), &DECK);
    for entry in &career.turns[..30] {
        first_half.observe(entry, at(entry.turn, 2));
    }
    let continued = applyArchiveTurns(
        first_half,
        false,
        &career.turns[30..],
        (Some(100601), &DECK),
        completed_at,
    );
    assert_eq!(
        continued.judgeArchive(&career.result()),
        (Verdict::Passed, Vec::new())
    );
}

/// The columns come from the backend's migrations.
#[tokio::test]
#[ignore = "uses temporary tables in a local PostgreSQL database"]
async fn aCopiedLogIsFound() -> anyhow::Result<()> {
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

    let connection: PgConnectOptions = std::env::var("ACCOUNT_TEST_DATABASE_URL")?.parse()?;
    let db = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(connection)
        .await?;
    sqlx::raw_sql(
        "CREATE TEMPORARY TABLE careers ( \
             run_id UUID PRIMARY KEY, account_id TEXT NOT NULL, \
             created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), \
             log_verdict TEXT, log_findings TEXT[]); \
         CREATE TEMPORARY TABLE career_checks ( \
             run_id UUID PRIMARY KEY, \
             rollup_counted BOOLEAN NOT NULL DEFAULT FALSE, \
             log_check JSONB, log_prints INT[])",
    )
    .execute(&db)
    .await?;

    let upload = |account: &'static str, career: Career| {
        let db = db.clone();
        async move {
            let run_id = Uuid::new_v4();
            sqlx::query("INSERT INTO careers (run_id, account_id) VALUES ($1, $2)")
                .bind(run_id)
                .bind(account)
                .execute(&db)
                .await?;
            sqlx::query("INSERT INTO career_checks (run_id) VALUES ($1)")
                .bind(run_id)
                .execute(&db)
                .await?;
            for entry in &career.turns {
                let log = load(&db, account, run_id).await;
                let turn = std::slice::from_ref(entry);
                noteTurns(&db, run_id, log, turn, (Some(100601), &DECK), Utc::now()).await;
            }
            // The turns arrive at once here.
            let mut log = load(&db, account, run_id).await.unwrap();
            assert_eq!(log.rushed_turns, 77);
            log.rushed_turns = 0;
            noteResult(&db, run_id, Some(log), &career.result()).await;
            anyhow::Ok(run_id)
        }
    };
    let verdict = |run_id: Uuid| {
        let db = db.clone();
        async move {
            sqlx::query_as::<_, (String, Vec<String>)>(
                "SELECT log_verdict, log_findings FROM careers WHERE run_id = $1",
            )
            .bind(run_id)
            .fetch_one(&db)
            .await
        }
    };

    let original = upload("1", Career::play(10)).await?;
    let other = upload("2", Career::play(11)).await?;
    let mut copy = Career::play(10);
    for turn in &mut copy.turns {
        trainee(turn)["skill_point"] = json!(999);
    }
    let copied = upload("2", copy).await?;

    assert_eq!(verdict(original).await?, ("passed".to_owned(), vec![]));
    assert_eq!(verdict(other).await?, ("passed".to_owned(), vec![]));
    assert_eq!(
        verdict(copied).await?,
        ("failed".to_owned(), vec!["copied".to_owned()])
    );

    // Uploading the original again does not turn it into the copy.
    let mut log = load(&db, "1", original).await.unwrap();
    log.rushed_turns = 0;
    noteResult(&db, original, Some(log), &Career::play(10).result()).await;
    assert_eq!(verdict(original).await?.0, "passed");
    assert_eq!(load(&db, "2", original).await, Some(RunLog::default()));
    Ok(())
}
