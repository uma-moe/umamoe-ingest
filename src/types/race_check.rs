//! What ingest learns from a single uploaded race.

/// Something that speaks against a race. The backend verifies no race with one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaceFinding {
    /// None of the runners is known to belong to the player who uploaded the race.
    NotInRace,
    /// A runner has other stats than the same veteran in the player's own list.
    RunnerDiffers,
}

impl RaceFinding {
    /// The database can also hold `room_differs`: someone else in the room saw another race.
    pub fn name(self) -> &'static str {
        match self {
            Self::NotInRace => "not_in_race",
            Self::RunnerDiffers => "runner_differs",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Race {
    /// Names the room and who runs in which gate. `None` outside of rooms.
    pub room: Option<Vec<u8>>,
    /// Everything that has to be the same for everyone in the room.
    pub print: Vec<u8>,
    pub runners: Vec<Runner>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Runner {
    pub gate: i64,
    pub is_own: bool,
    pub trainer: String,
    pub veteran: i64,
    pub stats: [i64; 5],
}
