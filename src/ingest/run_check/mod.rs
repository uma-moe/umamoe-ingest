//! Checks a career while it is played, using only what the companion uploads anyway.
//!
//! The player's PC can claim anything, so nothing here trusts a single value. A career has to come
//! in live, turn by turn, and its numbers have to fit together: every gain needs a training the
//! game offered before, and the result has to be the last state we saw. Changing one number
//! afterwards is not possible, because a turn is closed once the next one has begun.

mod rating;
mod store;
pub mod stored;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub use store::{closeTurns, load, noteArchiveResult, noteArchiveTurns, noteResult, noteTurns};

pub use crate::types::run_check::{Finding, RunLog, RunResult, Verdict};
use crate::types::{
    companion::TrainingTurnInput,
    run_check::{Home, Offer, Trainee},
};

const STATS: [&str; 5] = ["speed", "stamina", "power", "guts", "wiz"];
const LIMITS: [&str; 5] = [
    "max_speed",
    "max_stamina",
    "max_power",
    "max_guts",
    "max_wiz",
];
const SCENARIOS: [&str; 6] = [
    "venus_data_set",
    "sport_data_set",
    "arc_data_set",
    "live_data_set",
    "team_data_set",
    "free_data_set",
];

/// A turn takes a player at least ten seconds. Umapyon signs the time of every turn when it sees it,
/// so a backlog after an outage of ours does not look rushed.
const RUSHED_SECONDS: i64 = 4;

/// Smaller gains come from events.
const CLEAR_GAIN: i32 = 25;
const FEWEST_GAIN_TURNS: u16 = 10;
/// Inspirations, New Year and scenario events gave up to 90 points in real careers.
const MAX_EVENT_GAIN: i32 = 300;
/// The end of a career adds more. A real one gave 254 points.
const MAX_END_GAIN: i32 = 600;
/// Real careers start at about 600.
const MAX_START: i32 = 1500;

/// Which turns are remembered to recognize a copied log, and how many equal ones are a copy.
const PRINT_EVERY: i32 = 5;
const COPIED_PRINTS: i64 = 3;

impl RunLog {
    /// Takes in one uploaded turn. The companion sends the open turn again whenever it grows.
    pub fn observe(&mut self, entry: &TrainingTurnInput, now: DateTime<Utc>) {
        if entry.turn < self.turn {
            return;
        }
        if entry.turn > self.turn {
            self.openTurn(entry.turn, now);
        }

        self.has_events |= entry
            .payload
            .get("events")
            .and_then(Value::as_array)
            .is_some_and(|events| !events.is_empty());
        let home = entry.payload.get("home").and_then(trainee);
        if self.home.is_none() {
            if let Some(home) = home.and_then(|trainee| readHome(&entry.payload["home"], trainee)) {
                self.readGains(&home, entry.turn);
                if entry.turn % PRINT_EVERY == 0 && !home.offers.is_empty() {
                    self.prints
                        .push(trainingPrint(&entry.payload["home"], entry.turn));
                }
                self.home = Some(Home {
                    turn: entry.turn,
                    ..home
                });
            }
        }

        if let Some(latest) = latestTrainee(entry).or(home) {
            if let Some(stats) = readStats(latest, STATS) {
                self.last = Some(Trainee {
                    stats,
                    rating: rating::ratingRange(latest, stats),
                });
            }
        }
    }

    /// The build is part of the first upload. A later one must be the same.
    pub fn observeBuild(&mut self, card_id: Option<i32>, deck: &[i32]) {
        let mut deck = deck.to_vec();
        deck.sort_unstable();
        let is_other_card = self.card_id.is_some() && card_id.is_some() && self.card_id != card_id;
        let is_other_deck = !self.deck.is_empty() && !deck.is_empty() && self.deck != deck;
        if is_other_card || is_other_deck {
            self.findings.insert(Finding::BuildChanged);
        }
        self.card_id = self.card_id.or(card_id);
        if self.deck.is_empty() {
            self.deck = deck;
        }
    }

    fn openTurn(&mut self, turn: i32, now: DateTime<Utc>) {
        if self.turn == 0 && turn != 1 {
            self.findings.insert(Finding::StartedLate);
        }
        if self.turn > 0 && turn != self.turn + 1 {
            self.findings.insert(Finding::TurnsMissing);
        }
        if self
            .turn_seen_at
            .is_some_and(|seen_at| (now - seen_at).num_seconds() < RUSHED_SECONDS)
        {
            self.rushed_turns += 1;
        }
        self.turn = turn;
        self.turns += 1;
        self.turn_seen_at = Some(now);
        self.before = self.home.take().map(|home| Home {
            has_events: self.has_events,
            ..home
        });
        self.has_events = false;
    }

    fn readGains(&mut self, home: &Home, turn: i32) {
        if turn == 1 && home.stats.iter().sum::<i32>() > MAX_START {
            self.findings.insert(Finding::GainTooBig);
        }
        let Some(before) = self.before.take().filter(|before| before.turn + 1 == turn) else {
            return;
        };

        let gain = gainBetween(before.stats, home.stats);
        // Fans come from races. A race day has no training.
        let is_race = home.fans > before.fans;
        let is_full =
            |stat: usize| before.limits[stat] > 0 && home.stats[stat] >= before.limits[stat];
        let grown = |stat: usize| home.stats[stat] - before.stats[stat];
        let training = before
            .offers
            .iter()
            .filter(|_| !is_race)
            .filter(|offer| (0..5).all(|stat| grown(stat) >= offer.stats[stat] || is_full(stat)))
            .map(|offer| offer.stats.iter().sum::<i32>().min(gain))
            .max();

        self.gained += gain;
        self.gained_by_training += training.unwrap_or(0);
        if gain - training.unwrap_or(0) > MAX_EVENT_GAIN {
            self.findings.insert(Finding::GainTooBig);
        }
        if gain >= CLEAR_GAIN && !is_race {
            self.gain_turns += 1;
            self.explained_turns += u16::from(training.is_some());
        }

        if training.is_some() && !before.has_events && !self.has_events {
            let is_exact = before.offers.iter().any(|offer| {
                (0..5).all(|stat| {
                    grown(stat) == offer.stats[stat] + offer.bonus[stat] || is_full(stat)
                })
            });
            self.quiet_turns += 1;
            self.exact_turns += u16::from(is_exact);
        }
    }

    pub fn observeArchive(
        &mut self,
        turns: &[TrainingTurnInput],
        build: (Option<i32>, &[i32]),
        fallback_at: DateTime<Utc>,
    ) {
        self.observeBuild(build.0, build.1);
        let mut turns: Vec<&TrainingTurnInput> = turns.iter().collect();
        turns.sort_by_key(|entry| entry.turn);
        for entry in turns {
            self.observe(entry, entry.captured_at.unwrap_or(fallback_at));
        }
    }

    pub fn judge(&self, result: &RunResult) -> (Verdict, Vec<Finding>) {
        self.judgeWithRushed(result, true)
    }

    pub fn judgeArchive(&self, result: &RunResult) -> (Verdict, Vec<Finding>) {
        self.judgeWithRushed(result, false)
    }

    fn judgeWithRushed(&self, result: &RunResult, check_rushed: bool) -> (Verdict, Vec<Finding>) {
        let mut findings = self.findings.clone();
        if !check_rushed {
            findings.remove(&Finding::Rushed);
        }
        if self.turn == 0 {
            findings.insert(Finding::TurnsMissing);
        }
        if check_rushed && self.rushed_turns * 4 > self.turns {
            findings.insert(Finding::Rushed);
        }

        // Three of four turns, and a third of everything gained, has to come from trainings.
        let is_unexplained = u32::from(self.explained_turns) * 4 < u32::from(self.gain_turns) * 3;
        if self.gain_turns >= FEWEST_GAIN_TURNS
            && (is_unexplained || self.gained_by_training * 3 < self.gained)
        {
            findings.insert(Finding::GainsUnexplained);
        }

        let mut build = self.clone();
        build.observeBuild(result.card_id, &result.deck);
        findings.extend(build.findings);

        match &self.last {
            Some(last) if result.stats == Some(last.stats) => {
                if let Some(home) = &self.home {
                    if gainBetween(home.stats, last.stats) > MAX_END_GAIN {
                        findings.insert(Finding::GainTooBig);
                    }
                }
                match (last.rating, result.rating) {
                    (Some(range), Some(rating)) => {
                        if !(i64::from(range.least)..=i64::from(range.most)).contains(&rating) {
                            findings.insert(Finding::RatingWrong);
                        }
                    }
                    _ => {
                        findings.insert(Finding::RatingUnknown);
                    }
                }
            }
            // The companion was closed before the end, or the result was changed. We cannot tell.
            _ => {
                findings.insert(Finding::EndUnseen);
            }
        }

        let findings: Vec<Finding> = findings.into_iter().collect();
        (verdict(&findings), findings)
    }
}

pub fn applyArchiveTurns(
    existing: RunLog,
    existing_is_completed: bool,
    turns: &[TrainingTurnInput],
    build: (Option<i32>, &[i32]),
    fallback_at: DateTime<Utc>,
) -> RunLog {
    let min_turn = turns.iter().map(|entry| entry.turn).min();
    let mut log = if !existing_is_completed && min_turn == Some(1) && existing.turn > 0 {
        let mut fresh = RunLog::default();
        fresh.observeBuild(existing.card_id, &existing.deck);
        fresh
    } else {
        existing
    };
    log.observeArchive(turns, build, fallback_at);
    log
}

/// What the checks say about a log that is already stored.
pub struct Replayed {
    pub verdict: Verdict,
    pub findings: Vec<Finding>,
    pub prints: Vec<i32>,
    pub quiet_turns: u32,
    pub exact_turns: u32,
    /// In percent of everything gained.
    pub training_share: i32,
}

/// Only the last version of every turn is stored, so the time of the capture stands for the time we
/// received it.
pub fn replay(turns: &[TrainingTurnInput], result: &RunResult) -> Replayed {
    let mut turns: Vec<&TrainingTurnInput> = turns.iter().collect();
    turns.sort_by_key(|entry| entry.turn);
    let mut log = RunLog::default();
    log.observeBuild(result.card_id, &result.deck);
    for entry in turns {
        log.observe(entry, entry.captured_at.unwrap_or_default());
    }
    let (verdict, findings) = log.judge(result);
    Replayed {
        verdict,
        findings,
        prints: log.prints,
        quiet_turns: log.quiet_turns.into(),
        exact_turns: log.exact_turns.into(),
        training_share: log.gained_by_training * 100 / log.gained.max(1),
    }
}

pub(super) fn verdict(findings: &[Finding]) -> Verdict {
    let is_wrong = |finding: &Finding| {
        matches!(
            finding,
            Finding::GainsUnexplained
                | Finding::GainTooBig
                | Finding::RatingWrong
                | Finding::BuildChanged
                | Finding::Copied
        )
    };
    if findings.iter().any(is_wrong) {
        return Verdict::Failed;
    }
    if findings.is_empty() {
        Verdict::Passed
    } else {
        Verdict::Incomplete
    }
}

fn gainBetween(before: [i32; 5], after: [i32; 5]) -> i32 {
    (0..5).map(|stat| (after[stat] - before[stat]).max(0)).sum()
}

/// Some answers wrap everything in `single_mode_load_common`.
fn common(answer: &Value) -> &Value {
    answer.get("single_mode_load_common").unwrap_or(answer)
}

fn trainee(answer: &Value) -> Option<&Value> {
    common(answer).get("chara_info")
}

/// The turn is stored as its last home screen and all events, so the newest of them counts.
fn latestTrainee(entry: &TrainingTurnInput) -> Option<&Value> {
    let event = entry.payload.get("events")?.as_array()?.last()?;
    let captured_at = event
        .get("captured_at")
        .and_then(Value::as_str)
        .and_then(|text| DateTime::parse_from_rfc3339(text).ok());
    let is_home_newer = entry.payload.get("home").is_some_and(Value::is_object)
        && entry.captured_at.is_some()
        && captured_at.is_some_and(|at| Some(at.to_utc()) < entry.captured_at);
    if is_home_newer {
        return None;
    }
    trainee(event.get("data")?)
}

fn readStats(trainee: &Value, keys: [&str; 5]) -> Option<[i32; 5]> {
    let mut stats = [0; 5];
    for (stat, key) in stats.iter_mut().zip(keys) {
        *stat = i32::try_from(trainee.get(key)?.as_i64()?).ok()?;
    }
    stats
        .iter()
        .all(|stat| (0..=9999).contains(stat))
        .then_some(stats)
}

fn readHome(answer: &Value, trainee: &Value) -> Option<Home> {
    let commands = common(answer)
        .get("home_info")?
        .get("command_info_array")?
        .as_array()?;
    let mut offers: Vec<Offer> = commands
        .iter()
        .map(|command| Offer {
            id: commandId(command),
            stats: readGainsOf(command),
            bonus: [0; 5],
        })
        .filter(|offer| offer.stats.iter().sum::<i32>() > 0)
        .collect();
    for bonus in SCENARIOS
        .iter()
        .filter_map(|key| answer.get(key).or_else(|| common(answer).get(key)))
        .filter_map(|scenario| scenario.get("command_info_array")?.as_array())
        .flatten()
    {
        let offer = offers.iter_mut().find(|offer| offer.id == commandId(bonus));
        if let Some(offer) = offer {
            offer.bonus = readGainsOf(bonus);
        }
    }
    Some(Home {
        turn: 0,
        stats: readStats(trainee, STATS)?,
        limits: readStats(trainee, LIMITS).unwrap_or_default(),
        fans: trainee.get("fans").and_then(Value::as_i64).unwrap_or(0),
        offers,
        has_events: false,
    })
}

fn commandId(command: &Value) -> i64 {
    command
        .get("command_id")
        .and_then(Value::as_i64)
        .unwrap_or(0)
}

/// The gains shown on a training button. Types 1 to 5 are the stats.
fn readGainsOf(command: &Value) -> [i32; 5] {
    let mut stats = [0i32; 5];
    let gains = command
        .get("params_inc_dec_info_array")
        .and_then(Value::as_array);
    for gain in gains.into_iter().flatten() {
        let kind = gain.get("target_type").and_then(Value::as_i64);
        let value = gain.get("value").and_then(Value::as_i64);
        if let (Some(kind @ 1..=5), Some(value @ 1..=999)) = (kind, value) {
            stats[kind as usize - 1] += value as i32;
        }
    }
    stats
}

/// Who trains where is drawn by the game, so two careers never share it for long.
fn trainingPrint(answer: &Value, turn: i32) -> i32 {
    let commands = common(answer)
        .get("home_info")
        .and_then(|home| home.get("command_info_array"))
        .and_then(Value::as_array);
    let mut hash = Sha256::new();
    hash.update(turn.to_le_bytes());
    for command in commands.into_iter().flatten() {
        for key in [
            "command_id",
            "params_inc_dec_info_array",
            "training_partner_array",
        ] {
            hash.update(command.get(key).unwrap_or(&Value::Null).to_string());
            hash.update([0]);
        }
    }
    let hash = hash.finalize();
    i32::from_le_bytes([hash[0], hash[1], hash[2], hash[3]])
}

#[cfg(test)]
mod tests;
