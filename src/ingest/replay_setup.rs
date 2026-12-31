use std::io::{Read, Write};

use anyhow::{bail, ensure};
use serde_json::Value;

use crate::types::workdir::{MAX_SETUP_UNPACKED_BYTES, SETUP_FORMAT_ZSTD, WORK_DIR_ZSTD_LEVEL};

pub fn packSetup(setup_json: &Value, dictionary: Option<&[u8]>) -> anyhow::Result<Vec<u8>> {
    let raw = serde_json::to_vec(setup_json)?;
    let mut encoder = match dictionary {
        Some(dict) if !dict.is_empty() => {
            zstd::stream::Encoder::with_dictionary(Vec::new(), WORK_DIR_ZSTD_LEVEL, dict)?
        }
        _ => zstd::stream::Encoder::new(Vec::new(), WORK_DIR_ZSTD_LEVEL)?,
    };
    encoder.write_all(&raw)?;
    Ok(encoder.finish()?)
}

pub fn unpackSetup(format: i16, packed: &[u8], dictionary: Option<&[u8]>) -> anyhow::Result<Value> {
    ensure!(
        format == SETUP_FORMAT_ZSTD,
        "unsupported setup format: {format}"
    );
    let decoder = match dictionary {
        Some(dict) if !dict.is_empty() => {
            zstd::stream::Decoder::with_dictionary(std::io::BufReader::new(packed), dict)?
        }
        _ => zstd::stream::Decoder::new(packed)?,
    };
    let mut out = Vec::new();
    let limit = (MAX_SETUP_UNPACKED_BYTES as u64) + 1;
    decoder.take(limit).read_to_end(&mut out)?;
    if out.len() > MAX_SETUP_UNPACKED_BYTES {
        bail!("unpacked setup exceeds {MAX_SETUP_UNPACKED_BYTES} bytes");
    }
    Ok(serde_json::from_slice(&out)?)
}

pub fn packAndVerifySetup(
    setup_json: &Value,
    dictionary: Option<&[u8]>,
) -> anyhow::Result<Vec<u8>> {
    let packed = packSetup(setup_json, dictionary)?;
    let unpacked = unpackSetup(SETUP_FORMAT_ZSTD, &packed, dictionary)?;
    ensure!(
        &unpacked == setup_json,
        "unpacked setup differed from original JSON"
    );
    Ok(packed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn packsAndUnpacksFixtureWithAndWithoutDictionary() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../fixtures/race_setup_sample.json")).unwrap();

        let no_dict = packAndVerifySetup(&fixture, None).unwrap();
        assert_eq!(
            unpackSetup(SETUP_FORMAT_ZSTD, &no_dict, None).unwrap(),
            fixture
        );

        let sample_bytes = serde_json::to_vec(&fixture).unwrap();
        let samples = vec![sample_bytes.as_slice(); 32];
        let dict = zstd::dict::from_samples(&samples, 16 * 1024).unwrap();

        let with_dict = packAndVerifySetup(&fixture, Some(&dict)).unwrap();
        assert_eq!(
            unpackSetup(SETUP_FORMAT_ZSTD, &with_dict, Some(&dict)).unwrap(),
            fixture
        );
    }

    #[test]
    fn roundTripsAllRaceKindsAndPreservesUnknownRunnerFields() {
        let setups = [
            json!({
                "room_info": { "room_id": 1001, "random_seed": 42, "race_course_set": { "id": 10504 } },
                "race_horse_data_array": [
                    { "frame_order": 1, "card_id": 100101, "jp_future_field": { "flag": true, "score": 9 } }
                ]
            }),
            json!({
                "season": 12,
                "weather": 1,
                "ground_condition": 2,
                "random_seed": 999,
                "race_horse_data_array": [
                    { "frame_order": 1, "card_id": 100201, "unknown_runner_tag": "loh_v2" }
                ]
            }),
            json!({
                "room_info": { "room_id": 800013, "random_seed": -7 },
                "race_horse_data_array": [
                    { "frame_order": 1, "card_id": 100301, "custom_attr": [1, 2, 3] }
                ]
            }),
            json!({
                "race_start_params_array": [{ "race_instance_id": 1, "random_seed": 77 }],
                "race_result_array": [{ "race_horse_data_array": [{ "frame_order": 1, "card_id": 100401, "extra_tt": 5 }] }]
            }),
        ];

        for setup in &setups {
            let packed = packAndVerifySetup(setup, None).unwrap();
            let unpacked = unpackSetup(SETUP_FORMAT_ZSTD, &packed, None).unwrap();
            assert_eq!(&unpacked, setup);
        }
    }
}
