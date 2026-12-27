use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// What ingest remembers about a career while it is played. One small value per run, updated with
/// every turn, so nothing has to be read again at the end.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RunLog {
    pub(crate) turn: i32,
    pub(crate) turn_seen_at: Option<DateTime<Utc>>,
    pub(crate) turns: u16,
    pub(crate) rushed_turns: u16,
    /// Turns with a clear gain, and how many of them hold a training the game offered.
    pub(crate) gain_turns: u16,
    pub(crate) explained_turns: u16,
    pub(crate) gained: i32,
    pub(crate) gained_by_training: i32,
    /// Trainings without any event, and how many gave exactly what was offered. Only measured, until
    /// real logs show that this always holds.
    pub(crate) quiet_turns: u16,
    pub(crate) exact_turns: u16,
    pub(crate) has_events: bool,
    pub(crate) card_id: Option<i32>,
    pub(crate) deck: Vec<i32>,
    pub(crate) before: Option<Home>,
    pub(crate) home: Option<Home>,
    pub(crate) last: Option<Trainee>,
    pub(crate) prints: Vec<i32>,
    pub(crate) findings: BTreeSet<Finding>,
}

/// The first time a turn shows its trainings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Home {
    pub(crate) turn: i32,
    pub(crate) stats: [i32; 5],
    pub(crate) limits: [i32; 5],
    pub(crate) fans: i64,
    pub(crate) offers: Vec<Offer>,
    pub(crate) has_events: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Offer {
    pub(crate) id: i64,
    pub(crate) stats: [i32; 5],
    /// What the scenario adds on top.
    pub(crate) bonus: [i32; 5],
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Trainee {
    pub(crate) stats: [i32; 5],
    pub(crate) rating: Option<RatingRange>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RatingRange {
    pub(crate) least: i32,
    pub(crate) most: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Finding {
    /// The companion was opened after the first turn.
    StartedLate,
    TurnsMissing,
    /// The turns came faster than anyone can play.
    Rushed,
    /// The result is not the last state we saw.
    EndUnseen,
    RatingUnknown,
    GainsUnexplained,
    GainTooBig,
    RatingWrong,
    BuildChanged,
    /// Another run already had the same trainings.
    Copied,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Passed,
    /// Nothing speaks against the run, but we did not see all of it.
    Incomplete,
    Failed,
}

/// What a finished run claims.
#[derive(Debug, Clone)]
pub struct RunResult {
    pub(crate) stats: Option<[i32; 5]>,
    pub(crate) rating: Option<i64>,
    pub(crate) card_id: Option<i32>,
    pub(crate) deck: Vec<i32>,
}
