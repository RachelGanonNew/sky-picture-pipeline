use utilities::now_us;

use crate::message::{Detection, Heartbeat, Message};
use crate::target::Target;

/// One simulated sensor: its targets, and the sequence number of its next detection.
pub struct Sensor {
    id: u16,
    seq: u32,
    next_target: usize,
    targets: Vec<Target>,
}

impl Sensor {
    pub fn new(id: u16, target_count: u32) -> Self {
        Self {
            id,
            seq: 0,
            next_target: 0,
            targets: (1..=target_count).map(Target::new).collect(),
        }
    }

    pub const fn id(&self) -> u16 {
        self.id
    }

    pub fn update(&mut self, seconds: f32) {
        for target in &mut self.targets {
            target.update(seconds);
        }
    }

    /// Reports the next target in round-robin order, or `None` if the sensor sees no targets.
    pub fn next_detection(&mut self) -> Option<Message> {
        let target = self.targets.get(self.next_target)?;
        let detection = Detection {
            sensor_id: self.id,
            seq: self.seq,
            timestamp_us: now_us(),
            target_id: target.id,
            range_m: target.range_m,
            azimuth_deg: target.azimuth_deg,
            elevation_deg: target.elevation_deg,
            radial_velocity_mps: target.radial_velocity_mps,
            rcs_dbsm: target.rcs_dbsm,
        };

        self.seq = self.seq.wrapping_add(1);
        self.next_target = (self.next_target + 1) % self.targets.len();
        Some(Message::Detection(detection))
    }

    pub fn heartbeat(&self) -> Message {
        Message::Heartbeat(Heartbeat {
            sensor_id: self.id,
            timestamp_us: now_us(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target_id(message: &Message) -> u32 {
        match message {
            Message::Detection(detection) => detection.target_id,
            Message::Heartbeat(_) => panic!("expected a detection"),
        }
    }

    #[test]
    fn cycles_through_targets_and_counts_seq() {
        let mut sensor = Sensor::new(3, 2);
        let ids: Vec<_> = (0..3)
            .map(|_| target_id(&sensor.next_detection().unwrap()))
            .collect();
        assert_eq!(ids, [1, 2, 1]);
        assert_eq!(sensor.seq, 3);
    }

    #[test]
    fn without_targets_there_is_no_detection_but_still_a_heartbeat() {
        let mut sensor = Sensor::new(1, 0);
        sensor.update(1.0);
        assert!(sensor.next_detection().is_none());
        assert_eq!(sensor.seq, 0);
        assert!(matches!(sensor.heartbeat(), Message::Heartbeat(_)));
    }
}
