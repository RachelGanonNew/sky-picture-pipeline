//! Wire format: 8-byte header, payload, then a CRC32 over everything before it. All big-endian.

use bytes::BufMut;

use crate::message::{DETECTION_PAYLOAD_LEN, Message};

const MAGIC: u16 = 0x5350;
const VERSION: u8 = 1;

const HEADER_LEN: usize = 8;
const CRC_LEN: usize = 4;
/// The largest frame the simulator sends (a Detection), used to size the send buffer once.
pub const MAX_FRAME_LEN: usize = HEADER_LEN + DETECTION_PAYLOAD_LEN as usize + CRC_LEN;

/// Encodes `message` as one frame into `buf`, replacing what it held.
///
/// The caller keeps `buf` between calls, so after the first frame no allocation happens.
pub fn encode_into(message: &Message, buf: &mut Vec<u8>) {
    buf.clear();
    buf.put_u16(MAGIC);
    buf.put_u8(VERSION);
    buf.put_u8(message.msg_type());
    buf.put_u32(message.payload_len());
    message.write_payload(buf);
    debug_assert_eq!(buf.len(), HEADER_LEN + message.payload_len() as usize);

    let crc = crc32fast::hash(buf);
    buf.put_u32(crc);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{Detection, Heartbeat};

    fn detection() -> Message {
        Message::Detection(Detection {
            sensor_id: 1,
            seq: 1,
            timestamp_us: 0,
            target_id: 7,
            range_m: 1200.0,
            azimuth_deg: 45.0,
            elevation_deg: 10.0,
            radial_velocity_mps: -30.0,
            rcs_dbsm: 5.0,
        })
    }

    #[test]
    fn detection_frame_is_50_bytes() {
        let mut frame = Vec::new();
        encode_into(&detection(), &mut frame);

        assert_eq!(frame.len(), 50);
        assert_eq!(frame.len(), MAX_FRAME_LEN);
        assert_eq!(frame[..8], [0x53, 0x50, 1, 1, 0, 0, 0, 38]);
    }

    #[test]
    fn heartbeat_frame_is_22_bytes_with_valid_crc() {
        let message = Message::Heartbeat(Heartbeat {
            sensor_id: 1,
            timestamp_us: 0,
        });
        let mut frame = Vec::new();
        encode_into(&message, &mut frame);

        assert_eq!(frame.len(), 22);
        assert_eq!(frame[..8], [0x53, 0x50, 1, 2, 0, 0, 0, 10]);
        let expected = crc32fast::hash(&frame[..18]);
        assert_eq!(frame[18..], expected.to_be_bytes());
    }

    #[test]
    fn reused_buffer_holds_only_the_latest_frame() {
        let mut frame = Vec::new();
        encode_into(&detection(), &mut frame);
        let capacity = frame.capacity();

        encode_into(
            &Message::Heartbeat(Heartbeat {
                sensor_id: 1,
                timestamp_us: 0,
            }),
            &mut frame,
        );

        assert_eq!(frame.len(), 22);
        assert_eq!(frame.capacity(), capacity, "the buffer must not reallocate");
    }
}
