use bytes::Buf;
use common::Track;
use thiserror::Error;

const DETECTION_PAYLOAD_LEN: usize = 38;

#[derive(Debug, PartialEq, Eq, Error)]
pub enum DecodeError {
    #[error("detection payload must be {DETECTION_PAYLOAD_LEN} bytes, got {0}")]
    WrongLength(usize),
    #[error("field {0} is not a finite number")]
    NotFinite(&'static str),
}

/// Decodes one Detection payload (big-endian, without the header and the CRC).
pub fn decode(mut payload: &[u8], received_at_us: u64) -> Result<Track, DecodeError> {
    // Checked first, because the `get_*` calls below panic if there are too few bytes.
    if payload.len() != DETECTION_PAYLOAD_LEN {
        return Err(DecodeError::WrongLength(payload.len()));
    }

    // The fields are read in the order they are written here, which is the wire order.
    let track = Track {
        sensor_id: payload.get_u16(),
        seq: payload.get_u32(),
        timestamp_us: payload.get_u64(),
        target_id: payload.get_u32(),
        range_m: payload.get_f32(),
        azimuth_deg: payload.get_f32(),
        elevation_deg: payload.get_f32(),
        radial_velocity_mps: payload.get_f32(),
        rcs_dbsm: payload.get_f32(),
        received_at_us,
    };
    check_finite(&track)?;
    Ok(track)
}

/// JSON has no NaN or infinity: they become `null`, which the consumer could not read back.
fn check_finite(track: &Track) -> Result<(), DecodeError> {
    let fields = [
        ("range_m", track.range_m),
        ("azimuth_deg", track.azimuth_deg),
        ("elevation_deg", track.elevation_deg),
        ("radial_velocity_mps", track.radial_velocity_mps),
        ("rcs_dbsm", track.rcs_dbsm),
    ];
    for (name, value) in fields {
        if !value.is_finite() {
            return Err(DecodeError::NotFinite(name));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BufMut;

    fn payload(range_m: f32) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.put_u16(3);
        payload.put_u32(42);
        payload.put_u64(1_000);
        payload.put_u32(7);
        payload.put_f32(range_m);
        payload.put_f32(45.0);
        payload.put_f32(10.0);
        payload.put_f32(-30.0);
        payload.put_f32(5.0);
        payload
    }

    #[test]
    fn decodes_every_field() {
        let track = decode(&payload(1200.0), 2_000).unwrap();
        let expected = Track {
            sensor_id: 3,
            seq: 42,
            timestamp_us: 1_000,
            target_id: 7,
            range_m: 1200.0,
            azimuth_deg: 45.0,
            elevation_deg: 10.0,
            radial_velocity_mps: -30.0,
            rcs_dbsm: 5.0,
            received_at_us: 2_000,
        };
        assert_eq!(track, expected);
    }

    #[test]
    fn rejects_a_wrong_length() {
        let payload = payload(1200.0);
        assert_eq!(decode(&payload[..37], 0), Err(DecodeError::WrongLength(37)));
        assert_eq!(decode(&[], 0), Err(DecodeError::WrongLength(0)));
    }

    #[test]
    fn rejects_nan() {
        let result = decode(&payload(f32::NAN), 0);
        assert_eq!(result, Err(DecodeError::NotFinite("range_m")));
    }
}
