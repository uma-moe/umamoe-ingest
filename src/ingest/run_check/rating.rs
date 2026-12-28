//! The rating the game gives a trainee, computed from stats and skills.
//!
//! Ported from the companion, where it matches veterans from the game exactly.

use std::{collections::HashMap, sync::OnceLock};

use serde::Deserialize;
use serde_json::Value;

use crate::types::run_check::RatingRange;

const SKILL_GRADES: &str = include_str!("skill-grades.json");
const MAX_STAT: usize = 2500;

/// Skills newer than our list are worth at most this much. The best unique skill gives 1,020.
const MAX_SKILL_RATING: i32 = 1300;
/// Above this the range says nothing anymore.
const MAX_NEW_SKILLS: i32 = 6;
/// Skills can evolve when the career ends, after the last state we see.
const MAX_EVOLUTION_RATING: i32 = 1000;

#[derive(Debug, Deserialize)]
struct SkillGrade {
    #[serde(rename = "g")]
    grade: i32,
    #[serde(rename = "r")]
    role: Option<String>,
    #[serde(rename = "u")]
    unique: Option<u8>,
}

/// The stars are not part of a turn, so the unique skill counts with both possible factors.
pub(super) fn ratingRange(trainee: &Value, stats: [i32; 5]) -> Option<RatingRange> {
    let skills = trainee.get("skill_array")?.as_array()?;
    let mut least: i32 = stats.iter().map(|&stat| statRating(stat)).sum();
    let mut most = least;
    let mut new_skills = 0;
    for skill in skills {
        let id = i32::try_from(skill.get("skill_id")?.as_i64()?).ok()?;
        let level = i32::try_from(skill.get("level")?.as_i64()?).ok()?;
        match skillGrades().get(&id) {
            Some(skill) if skill.unique == Some(1) => {
                let level = level.clamp(0, 6);
                least += level * 120;
                most += level * 170;
            }
            Some(skill) => {
                let factor = skill
                    .role
                    .as_deref()
                    .map_or(1.0, |role| roleFactor(trainee, role));
                let rating = (skill.grade as f32 * factor).round() as i32;
                least += rating;
                most += rating;
            }
            None => {
                new_skills += 1;
                most += MAX_SKILL_RATING;
            }
        }
    }
    (new_skills <= MAX_NEW_SKILLS).then_some(RatingRange {
        least,
        most: most + MAX_EVOLUTION_RATING,
    })
}

fn skillGrades() -> &'static HashMap<i32, SkillGrade> {
    static GRADES: OnceLock<HashMap<i32, SkillGrade>> = OnceLock::new();
    GRADES
        .get_or_init(|| serde_json::from_str(SKILL_GRADES).expect("the bundled skill list parses"))
}

/// The best aptitude of each kind counts, for example "sprint/mile/front". Turf and dirt change
/// nothing: real veterans have the full rating of a dirt skill with every aptitude.
fn roleFactor(trainee: &Value, role: &str) -> f32 {
    let mut best: [Option<f32>; 2] = [None; 2];
    for part in role.split('/') {
        let (kind, key) = match part {
            "sprint" => (0, "proper_distance_short"),
            "mile" => (0, "proper_distance_mile"),
            "medium" => (0, "proper_distance_middle"),
            "long" => (0, "proper_distance_long"),
            "front" => (1, "proper_running_style_nige"),
            "pace" => (1, "proper_running_style_senko"),
            "late" => (1, "proper_running_style_sashi"),
            "end" => (1, "proper_running_style_oikomi"),
            _ => continue,
        };
        let factor = match trainee.get(key).and_then(Value::as_i64) {
            Some(7..) => 1.1,
            Some(5..=6) => 0.9,
            Some(2..=4) => 0.8,
            Some(1) => 0.7,
            _ => 1.0,
        };
        best[kind] = Some(best[kind].map_or(factor, |known: f32| known.max(factor)));
    }
    best.into_iter().flatten().product()
}

fn statRating(stat: i32) -> i32 {
    static RATINGS: OnceLock<Vec<i32>> = OnceLock::new();
    let ratings = RATINGS.get_or_init(statRatings);
    ratings[stat.clamp(0, MAX_STAT as i32) as usize]
}

/// The game adds a bit more for every point the higher the stat is.
fn statRatings() -> Vec<i32> {
    const TO_1200: [i32; 25] = [
        5, 8, 10, 13, 16, 18, 21, 24, 26, 28, 29, 30, 31, 33, 34, 35, 39, 41, 42, 43, 52, 55, 66,
        68, 68,
    ];
    const TO_2000: [i32; 80] = [
        79, 80, 81, 83, 84, 85, 86, 88, 89, 90, 92, 93, 94, 96, 97, 98, 100, 101, 102, 103, 105,
        106, 107, 109, 110, 111, 113, 114, 115, 117, 118, 119, 121, 122, 123, 124, 126, 127, 128,
        130, 131, 132, 134, 135, 136, 138, 139, 140, 141, 143, 144, 145, 147, 148, 149, 151, 152,
        153, 155, 156, 157, 159, 160, 161, 162, 164, 165, 166, 168, 169, 170, 172, 173, 174, 176,
        177, 178, 179, 181, 182,
    ];

    let mut ratings = vec![0; MAX_STAT + 1];
    let mut total = 0;
    for (stat, rating) in ratings.iter_mut().enumerate().skip(1) {
        total = match stat {
            1..=1200 => total + TO_1200[(stat / 50).min(24)],
            1201 => 38413 + TO_2000[0],
            1202..=2000 => total + TO_2000[((stat - 1200) / 10).min(79)],
            2001 => 142_796 + 183,
            _ => total + 183 + ((stat - 2001) / 25) as i32,
        };
        *rating = (total + 5) / 10;
    }
    ratings
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reference values from the companion's own tests.
    #[test]
    fn statRatingsMatchTheGame() {
        for (stat, rating) in [
            (0, 0),
            (50, 25),
            (564, 1035),
            (826, 1910),
            (988, 2582),
            (1159, 3563),
            (1195, 3807),
        ] {
            assert_eq!(statRating(stat), rating, "{stat}");
        }
        assert_eq!(statRating(2500), statRating(3000));
    }

    /// Two veterans from the companion's capture of a real career end.
    #[test]
    fn realVeteransAreInTheRange() {
        let veterans: Value = serde_json::from_str(include_str!("veterans.json")).unwrap();
        for veteran in veterans.as_array().unwrap() {
            let stats = ["speed", "stamina", "power", "guts", "wiz"]
                .map(|key| veteran[key].as_i64().unwrap() as i32);
            let range = ratingRange(veteran, stats).unwrap();
            let rating = veteran["rank_score"].as_i64().unwrap() as i32;
            assert!(
                (range.least..=range.most).contains(&rating),
                "{rating} is not in {range:?}"
            );
        }
    }

    /// The list has every skill of these veterans, so their ratings come out exactly.
    #[test]
    fn knownSkillsGiveTheExactRating() {
        let veterans: Value = serde_json::from_str(include_str!("veterans.json")).unwrap();
        for veteran in veterans.as_array().unwrap() {
            let stats = ["speed", "stamina", "power", "guts", "wiz"]
                .map(|key| veteran[key].as_i64().unwrap() as i32);
            let range = ratingRange(veteran, stats).unwrap();
            let rating = veteran["rank_score"].as_i64().unwrap() as i32;
            assert_eq!(range.most - MAX_EVOLUTION_RATING, rating);
        }
    }

    #[test]
    fn groundAptitudeDoesNotChangeASkill() {
        // Top Pick is a dirt skill worth 217.
        for dirt in 1..=8 {
            let trainee = serde_json::json!({
                "proper_ground_dirt": dirt, "skill_array": [{"skill_id": 201672, "level": 1}],
            });
            assert_eq!(ratingRange(&trainee, [0; 5]).unwrap().least, 217);
        }
    }

    #[test]
    fn manyNewSkillsLeaveTheRatingOpen() {
        let skills = |count: i32| {
            let skills: Vec<Value> = (0..count)
                .map(|id| serde_json::json!({"skill_id": 999_000 + id, "level": 1}))
                .collect();
            serde_json::json!({ "skill_array": skills })
        };
        assert!(ratingRange(&skills(6), [100; 5]).is_some());
        assert!(ratingRange(&skills(7), [100; 5]).is_none());
    }
}
