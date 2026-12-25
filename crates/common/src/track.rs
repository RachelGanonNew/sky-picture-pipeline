use serde::{Deserialize, Serialize};

/// A Detection plus the time the REM received it. Sent to NATS as JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Track {
    pub sensor_id: u16,
    pub seq: u32,
    pub timestamp_us: u64,
    pub target_id: u32,
    pub range_m: f32,
    pub azimuth_deg: f32,
    pub elevation_deg: f32,
    pub radial_velocity_mps: f32,
    pub rcs_dbsm: f32,
    pub received_at_us: u64,
}

impl Track {
    pub fn to_json(&self) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(self)
    }

    pub fn from_json(json: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(json)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track() -> Track {
        Track {
            sensor_id: 1,
            seq: 42,
            timestamp_us: 1_798_066_289_658_772,
            target_id: 7,
            range_m: 1200.5,
            azimuth_deg: 45.1,
            elevation_deg: 10.0,
            radial_velocity_mps: -30.0,
            rcs_dbsm: 5.0,
            received_at_us: 1_798_066_289_659_000,
        }
    }

    #[test]
    fn json_round_trip_keeps_every_field() {
        let json = track().to_json().unwrap();
        assert_eq!(Track::from_json(&json).unwrap(), track());
    }

    #[test]
    fn json_uses_the_protocol_field_names() {
        let json = String::from_utf8(track().to_json().unwrap()).unwrap();
        assert!(json.contains(r#""sensor_id":1"#));
        assert!(json.contains(r#""received_at_us":1798066289659000"#));
    }

    #[test]
    fn invalid_json_is_an_error() {
        assert!(Track::from_json(b"{\"sensor_id\":1}").is_err());
    }
}
