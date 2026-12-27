use bytes::Buf;
use common::Track;
use thiserror::Error;

const DETECTION_PAYLOAD_LEN: usize = 38;

#[derive(Debug, PartialEq, Error)]
pub enum DecodeError {
    #[error("detection payload must be {DETECTION_PAYLOAD_LEN} bytes, got {0}")]
    WrongLength(usize),
    #[error("{0} is not a finite number")]
    NotFinite(f32),
}

pub fn decode_detection(mut payload: &[u8], received_at_us: u64) -> Result<Track, DecodeError> {
    if payload.len() != DETECTION_PAYLOAD_LEN {
        return Err(DecodeError::WrongLength(payload.len()));
    }

    Ok(Track {
        sensor_id: payload.get_u16(),
        seq: payload.get_u32(),
        timestamp_us: payload.get_u64(),
        target_id: payload.get_u32(),
        range_m: read_finite_f32(&mut payload)?,
        azimuth_deg: read_finite_f32(&mut payload)?,
        elevation_deg: read_finite_f32(&mut payload)?,
        radial_velocity_mps: read_finite_f32(&mut payload)?,
        rcs_dbsm: read_finite_f32(&mut payload)?,
        received_at_us,
    })
}

fn read_finite_f32(payload: &mut &[u8]) -> Result<f32, DecodeError> {
    let value = payload.get_f32();
    if value.is_finite() {
        Ok(value)
    } else {
        Err(DecodeError::NotFinite(value))
    }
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
        let track = decode_detection(&payload(1200.0), 2_000).unwrap();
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
        assert_eq!(
            decode_detection(&payload[..37], 0),
            Err(DecodeError::WrongLength(37))
        );
        assert_eq!(decode_detection(&[], 0), Err(DecodeError::WrongLength(0)));
    }

    #[test]
    fn rejects_nan() {
        let result = decode_detection(&payload(f32::NAN), 0);
        assert!(matches!(result, Err(DecodeError::NotFinite(_))));
    }
}
