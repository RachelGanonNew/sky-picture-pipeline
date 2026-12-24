use bytes::BufMut;

const MSG_DETECTION: u8 = 1;
const MSG_HEARTBEAT: u8 = 2;

pub const DETECTION_PAYLOAD_LEN: u32 = 38;
const HEARTBEAT_PAYLOAD_LEN: u32 = 10;

pub struct Detection {
    pub sensor_id: u16,
    pub seq: u32,
    pub timestamp_us: u64,
    pub target_id: u32,
    pub range_m: f32,
    pub azimuth_deg: f32,
    pub elevation_deg: f32,
    pub radial_velocity_mps: f32,
    pub rcs_dbsm: f32,
}

impl Detection {
    /// Writes the 38-byte payload, big-endian, in wire order.
    fn write_payload(&self, buf: &mut impl BufMut) {
        buf.put_u16(self.sensor_id);
        buf.put_u32(self.seq);
        buf.put_u64(self.timestamp_us);
        buf.put_u32(self.target_id);
        buf.put_f32(self.range_m);
        buf.put_f32(self.azimuth_deg);
        buf.put_f32(self.elevation_deg);
        buf.put_f32(self.radial_velocity_mps);
        buf.put_f32(self.rcs_dbsm);
    }
}

pub struct Heartbeat {
    pub sensor_id: u16,
    pub timestamp_us: u64,
}

impl Heartbeat {
    /// Writes the 10-byte payload, big-endian, in wire order.
    fn write_payload(&self, buf: &mut impl BufMut) {
        buf.put_u16(self.sensor_id);
        buf.put_u64(self.timestamp_us);
    }
}

pub enum Message {
    Detection(Detection),
    Heartbeat(Heartbeat),
}

impl Message {
    pub const fn msg_type(&self) -> u8 {
        match self {
            Self::Detection(_) => MSG_DETECTION,
            Self::Heartbeat(_) => MSG_HEARTBEAT,
        }
    }

    pub const fn payload_len(&self) -> u32 {
        match self {
            Self::Detection(_) => DETECTION_PAYLOAD_LEN,
            Self::Heartbeat(_) => HEARTBEAT_PAYLOAD_LEN,
        }
    }

    pub fn write_payload(&self, buf: &mut impl BufMut) {
        match self {
            Self::Detection(detection) => detection.write_payload(buf),
            Self::Heartbeat(heartbeat) => heartbeat.write_payload(buf),
        }
    }
}
