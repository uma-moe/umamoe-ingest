use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};

use super::{VeteranCharacter, VeteranCharacterRow};

/// Parse game timestamp string into UTC.
pub(super) fn parseGameTime(s: &str) -> Option<DateTime<Utc>> {
    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
        .ok()
        .map(|ndt| Utc.from_utc_datetime(&ndt))
}

/// Returns true if the uploaded character differs from the stored row
/// in any field persisted by the ingester.
pub(super) fn hasChanged(upload: &VeteranCharacter, existing: &VeteranCharacterRow) -> bool {
    let empty = serde_json::Value::Array(vec![]);
    let register_time = upload.register_time.as_deref().and_then(parseGameTime);
    let create_time = upload.create_time.as_deref().and_then(parseGameTime);

    upload.card_id != existing.card_id
        || upload.scenario_id != existing.scenario_id
        || upload.route_id != existing.route_id
        || upload.rarity != existing.rarity
        || upload.succession_trained_chara_id_1 != existing.succession_trained_chara_id_1
        || upload.succession_trained_chara_id_2 != existing.succession_trained_chara_id_2
        || upload.succession_num != existing.succession_num
        || upload.speed != existing.speed
        || upload.stamina != existing.stamina
        || upload.power != existing.power
        || upload.wiz != existing.wiz
        || upload.guts != existing.guts
        || upload.fans != existing.fans
        || upload.rank_score != existing.rank_score
        || upload.rank != existing.rank
        || upload.chara_grade != existing.chara_grade
        || upload.talent_level != existing.talent_level
        || upload.running_style != existing.running_style
        || upload.race_cloth_id != existing.race_cloth_id
        || upload.nickname_id != existing.nickname_id
        || upload.wins != existing.wins
        || upload.proper_ground_turf != existing.proper_ground_turf
        || upload.proper_ground_dirt != existing.proper_ground_dirt
        || upload.proper_running_style_nige != existing.proper_running_style_nige
        || upload.proper_running_style_senko != existing.proper_running_style_senko
        || upload.proper_running_style_sashi != existing.proper_running_style_sashi
        || upload.proper_running_style_oikomi != existing.proper_running_style_oikomi
        || upload.proper_distance_short != existing.proper_distance_short
        || upload.proper_distance_mile != existing.proper_distance_mile
        || upload.proper_distance_middle != existing.proper_distance_middle
        || upload.proper_distance_long != existing.proper_distance_long
        || upload.skill_array.as_ref().unwrap_or(&empty) != &existing.skill_array
        || upload.support_card_list.as_ref().unwrap_or(&empty) != &existing.support_card_list
        || upload.factor_info_array.as_ref().unwrap_or(&empty) != &existing.factor_info_array
        || upload.win_saddle_id_array.as_ref().unwrap_or(&empty) != &existing.win_saddle_id_array
        || upload.succession_chara_array.as_ref().unwrap_or(&empty)
            != &existing.succession_chara_array
        || register_time != existing.register_time
        || create_time != existing.create_time
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn upload() -> VeteranCharacter {
        VeteranCharacter {
            trained_chara_id: 1,
            card_id: Some(1001),
            scenario_id: Some(2),
            route_id: Some(3),
            rarity: Some(5),
            succession_trained_chara_id_1: Some(10),
            succession_trained_chara_id_2: Some(11),
            succession_num: Some(2),
            speed: Some(1200),
            stamina: Some(900),
            power: Some(1100),
            wiz: Some(800),
            guts: Some(700),
            fans: Some(123456),
            rank_score: Some(456789),
            rank: Some(7),
            chara_grade: Some(4),
            talent_level: Some(5),
            running_style: Some(2),
            race_cloth_id: Some(3001),
            nickname_id: Some(4001),
            wins: Some(12),
            proper_ground_turf: Some(8),
            proper_ground_dirt: Some(1),
            proper_running_style_nige: Some(2),
            proper_running_style_senko: Some(8),
            proper_running_style_sashi: Some(5),
            proper_running_style_oikomi: Some(3),
            proper_distance_short: Some(4),
            proper_distance_mile: Some(8),
            proper_distance_middle: Some(7),
            proper_distance_long: Some(2),
            skill_array: Some(json!([{"skill_id": 1}])),
            support_card_list: Some(json!([{"support_card_id": 2}])),
            factor_info_array: Some(json!([{"factor_id": 3}])),
            win_saddle_id_array: Some(json!([100, 200])),
            succession_chara_array: Some(json!([{"trained_chara_id": 4}])),
            register_time: Some("2026-01-02 03:04:05".to_string()),
            create_time: Some("2026-01-01 02:03:04".to_string()),
        }
    }

    fn row() -> VeteranCharacterRow {
        VeteranCharacterRow {
            trained_chara_id: 1,
            card_id: Some(1001),
            scenario_id: Some(2),
            route_id: Some(3),
            rarity: Some(5),
            succession_trained_chara_id_1: Some(10),
            succession_trained_chara_id_2: Some(11),
            succession_num: Some(2),
            speed: Some(1200),
            stamina: Some(900),
            power: Some(1100),
            wiz: Some(800),
            guts: Some(700),
            fans: Some(123456),
            rank_score: Some(456789),
            rank: Some(7),
            chara_grade: Some(4),
            talent_level: Some(5),
            running_style: Some(2),
            race_cloth_id: Some(3001),
            nickname_id: Some(4001),
            wins: Some(12),
            proper_ground_turf: Some(8),
            proper_ground_dirt: Some(1),
            proper_running_style_nige: Some(2),
            proper_running_style_senko: Some(8),
            proper_running_style_sashi: Some(5),
            proper_running_style_oikomi: Some(3),
            proper_distance_short: Some(4),
            proper_distance_mile: Some(8),
            proper_distance_middle: Some(7),
            proper_distance_long: Some(2),
            skill_array: json!([{"skill_id": 1}]),
            support_card_list: json!([{"support_card_id": 2}]),
            factor_info_array: json!([{"factor_id": 3}]),
            win_saddle_id_array: json!([100, 200]),
            succession_chara_array: json!([{"trained_chara_id": 4}]),
            register_time: parseGameTime("2026-01-02 03:04:05"),
            create_time: parseGameTime("2026-01-01 02:03:04"),
        }
    }

    #[test]
    fn unchangedSnapshotIsNotChanged() {
        assert!(!hasChanged(&upload(), &row()));
    }

    #[test]
    fn detectsChangedCardIdentity() {
        let mut upload = upload();
        upload.card_id = Some(9999);

        assert!(hasChanged(&upload, &row()));
    }

    #[test]
    fn detectsChangedMetadataFields() {
        let mut upload = upload();
        upload.race_cloth_id = Some(9999);

        assert!(hasChanged(&upload, &row()));
    }

    #[test]
    fn detectsChangedGameTimestamps() {
        let mut upload = upload();
        upload.create_time = Some("2026-02-01 02:03:04".to_string());

        assert!(hasChanged(&upload, &row()));
    }
}
