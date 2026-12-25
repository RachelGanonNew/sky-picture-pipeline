use bytes::Buf;
use thiserror::Error;

const MAGIC: u16 = 0x5350;
const VERSION: u8 = 1;
const HEADER_LEN: usize = 8;
const CRC_LEN: usize = 4;
const MAX_PAYLOAD_LEN: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageType {
    Detection,
    Heartbeat,
}

/// One complete message whose CRC was checked. The payload is still raw bytes.
#[derive(Debug, PartialEq, Eq)]
pub struct Frame {
    pub message_type: MessageType,
    pub payload: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq, Error)]
pub enum FrameError {
    #[error("bad magic 0x{0:04x}")]
    BadMagic(u16),
    #[error("unsupported version {0}")]
    UnsupportedVersion(u8),
    #[error("payload of {0} bytes is over the limit of {MAX_PAYLOAD_LEN}")]
    PayloadTooLarge(usize),
    #[error("bad CRC")]
    BadCrc,
    #[error("unknown message type {0}")]
    UnknownMessageType(u8),
}

impl FrameError {
    /// Fatal: we no longer know where the next frame starts, so the connection must be closed.
    /// Otherwise only this frame was dropped, and reading can continue.
    pub const fn is_fatal(&self) -> bool {
        match self {
            Self::BadMagic(_) | Self::UnsupportedVersion(_) | Self::PayloadTooLarge(_) => true,
            Self::BadCrc | Self::UnknownMessageType(_) => false,
        }
    }
}

/// Collects bytes as they arrive and cuts them into frames.
///
/// TCP may deliver half a frame or several at once, so bytes that do not form a whole
/// frame yet stay in `buf` until the rest arrives.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buf: Vec<u8>,
}

impl FrameDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds bytes that were just read from the connection.
    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Returns the next frame, or `None` if more bytes are needed.
    /// Call it until it returns `None`, because one read can contain several frames.
    pub fn next_frame(&mut self) -> Result<Option<Frame>, FrameError> {
        if self.buf.len() < HEADER_LEN {
            return Ok(None);
        }

        let mut header = &self.buf[..HEADER_LEN];
        let magic = header.get_u16();
        let version = header.get_u8();
        let message_type = header.get_u8();
        let payload_len = header.get_u32() as usize;

        if magic != MAGIC {
            return Err(FrameError::BadMagic(magic));
        }
        if version != VERSION {
            return Err(FrameError::UnsupportedVersion(version));
        }
        // Checked before we wait for the payload or allocate memory for it.
        if payload_len > MAX_PAYLOAD_LEN {
            return Err(FrameError::PayloadTooLarge(payload_len));
        }

        let crc_start = HEADER_LEN + payload_len;
        let frame_len = crc_start + CRC_LEN;
        if self.buf.len() < frame_len {
            return Ok(None);
        }

        let result = check_frame(&self.buf[..frame_len], crc_start, message_type);
        // Good or bad, this frame is finished: remove it so the next one is at the start.
        self.buf.drain(..frame_len);
        result.map(Some)
    }
}

fn check_frame(frame: &[u8], crc_start: usize, message_type: u8) -> Result<Frame, FrameError> {
    let (content, mut crc) = frame.split_at(crc_start);
    if crc32fast::hash(content) != crc.get_u32() {
        return Err(FrameError::BadCrc);
    }

    let message_type = match message_type {
        1 => MessageType::Detection,
        2 => MessageType::Heartbeat,
        other => return Err(FrameError::UnknownMessageType(other)),
    };
    Ok(Frame {
        message_type,
        payload: content[HEADER_LEN..].to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BufMut;

    /// A real Detection frame printed by the simulator.
    const SIMULATOR_FRAME: [u8; 50] = [
        0x53, 0x50, 0x01, 0x01, 0x00, 0x00, 0x00, 0x26, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x06, 0x63, 0x54, 0xee, 0x7a, 0x4b, 0x94, 0x00, 0x00, 0x00, 0x01, 0x44, 0x89, 0x80, 0x00,
        0x41, 0x94, 0x00, 0x00, 0x41, 0x20, 0x00, 0x00, 0x42, 0xc8, 0x00, 0x00, 0x40, 0xa0, 0x00,
        0x00, 0x60, 0xd5, 0xb2, 0x8f,
    ];

    fn frame_bytes(message_type: u8, payload: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.put_u16(MAGIC);
        bytes.put_u8(VERSION);
        bytes.put_u8(message_type);
        bytes.put_u32(payload.len() as u32);
        bytes.put_slice(payload);
        let crc = crc32fast::hash(&bytes);
        bytes.put_u32(crc);
        bytes
    }

    fn heartbeat(payload: &[u8]) -> Frame {
        Frame {
            message_type: MessageType::Heartbeat,
            payload: payload.to_vec(),
        }
    }

    #[test]
    fn reads_a_frame_from_the_simulator() {
        let mut decoder = FrameDecoder::new();
        decoder.push(&SIMULATOR_FRAME);

        let frame = decoder.next_frame().unwrap().unwrap();
        assert_eq!(frame.message_type, MessageType::Detection);
        assert_eq!(frame.payload, SIMULATOR_FRAME[8..46]);
        assert_eq!(decoder.next_frame(), Ok(None));
    }

    #[test]
    fn partial_frame_waits_for_the_rest() {
        let mut decoder = FrameDecoder::new();
        let bytes = frame_bytes(2, b"hello");
        let (last, start) = bytes.split_last().unwrap();

        for byte in start {
            decoder.push(&[*byte]);
            assert_eq!(decoder.next_frame(), Ok(None));
        }
        decoder.push(&[*last]);
        assert_eq!(decoder.next_frame(), Ok(Some(heartbeat(b"hello"))));
    }

    #[test]
    fn frames_that_arrive_together_are_separated() {
        let mut bytes = frame_bytes(2, b"one");
        bytes.extend(frame_bytes(2, b"two"));
        let half = frame_bytes(2, b"three");
        bytes.extend(&half[..6]);

        let mut decoder = FrameDecoder::new();
        decoder.push(&bytes);
        assert_eq!(decoder.next_frame(), Ok(Some(heartbeat(b"one"))));
        assert_eq!(decoder.next_frame(), Ok(Some(heartbeat(b"two"))));
        assert_eq!(decoder.next_frame(), Ok(None));

        decoder.push(&half[6..]);
        assert_eq!(decoder.next_frame(), Ok(Some(heartbeat(b"three"))));
    }

    #[test]
    fn bad_crc_drops_only_that_frame() {
        let mut bytes = frame_bytes(2, b"damaged");
        bytes[HEADER_LEN] ^= 1;
        bytes.extend(frame_bytes(2, b"good"));

        let mut decoder = FrameDecoder::new();
        decoder.push(&bytes);
        let error = decoder.next_frame().unwrap_err();
        assert_eq!(error, FrameError::BadCrc);
        assert!(!error.is_fatal());
        assert_eq!(decoder.next_frame(), Ok(Some(heartbeat(b"good"))));
    }

    #[test]
    fn unknown_message_type_drops_only_that_frame() {
        let mut bytes = frame_bytes(9, b"new");
        bytes.extend(frame_bytes(2, b"good"));

        let mut decoder = FrameDecoder::new();
        decoder.push(&bytes);
        assert_eq!(decoder.next_frame(), Err(FrameError::UnknownMessageType(9)));
        assert_eq!(decoder.next_frame(), Ok(Some(heartbeat(b"good"))));
    }

    #[test]
    fn bad_magic_is_fatal() {
        let mut decoder = FrameDecoder::new();
        decoder.push(b"GET / HTTP/1.1");
        let error = decoder.next_frame().unwrap_err();
        assert_eq!(error, FrameError::BadMagic(0x4745));
        assert!(error.is_fatal());
    }

    #[test]
    fn huge_length_is_refused_from_the_header_alone() {
        let mut decoder = FrameDecoder::new();
        decoder.push(&[0x53, 0x50, 1, 1, 0xff, 0xff, 0xff, 0xff]);
        let error = decoder.next_frame().unwrap_err();
        assert_eq!(error, FrameError::PayloadTooLarge(4_294_967_295));
        assert!(error.is_fatal());
    }

    #[test]
    fn largest_allowed_payload_is_accepted() {
        let payload = vec![7; MAX_PAYLOAD_LEN];
        let mut decoder = FrameDecoder::new();
        decoder.push(&frame_bytes(2, &payload));
        assert_eq!(decoder.next_frame(), Ok(Some(heartbeat(&payload))));
    }
}
