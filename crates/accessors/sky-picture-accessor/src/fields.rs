use common::Track;
use redis::{ErrorKind, RedisResult};
use serde_json::{Map, Value};

pub const TIMESTAMP_FIELD: &str = "timestamp_us";

pub fn track_fields(track: &Track) -> RedisResult<Vec<(String, String)>> {
    let json: Map<String, Value> = track
        .to_json()
        .and_then(|json| serde_json::from_slice(&json))
        .map_err(|error| (ErrorKind::Client, "track to fields", error.to_string()))?;
    Ok(json
        .into_iter()
        .map(|(name, value)| (name, value.to_string()))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_have_the_names_and_values_of_the_track() {
        let track = Track {
            sensor_id: 3,
            seq: 42,
            timestamp_us: 1_798_066_289_658_772,
            target_id: 17,
            range_m: 1200.1,
            azimuth_deg: 45.0,
            elevation_deg: 10.0,
            radial_velocity_mps: -30.0,
            rcs_dbsm: 5.0,
            received_at_us: 1_798_066_289_659_000,
        };
        let fields = track_fields(&track).unwrap();
        let has = |name: &str, value: &str| fields.contains(&(name.into(), value.into()));

        assert_eq!(fields.len(), 10);
        assert!(has("range_m", "1200.1"));
        // `store` reads this one back to find out which Track is newer.
        assert!(has(TIMESTAMP_FIELD, "1798066289658772"));
    }
}
