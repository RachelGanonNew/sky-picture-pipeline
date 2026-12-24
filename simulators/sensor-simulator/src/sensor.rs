use std::time::{SystemTime, UNIX_EPOCH};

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
    /// # Panics
    /// If `target_count` is 0: a sensor needs at least one target to report.
    pub fn new(id: u16, target_count: u32) -> Self {
        assert!(target_count > 0, "a sensor needs at least one target");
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

    /// Reports the next target in round-robin order.
    pub fn next_detection(&mut self) -> Message {
        let target = &self.targets[self.next_target];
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
        Message::Detection(detection)
    }

    pub fn heartbeat(&self) -> Message {
        Message::Heartbeat(Heartbeat {
            sensor_id: self.id,
            timestamp_us: now_us(),
        })
    }
}

/// Microseconds since the Unix epoch; 0 if the clock is set before 1970.
fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since_epoch| {
            u64::try_from(since_epoch.as_micros()).unwrap_or(u64::MAX)
        })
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
            .map(|_| target_id(&sensor.next_detection()))
            .collect();
        assert_eq!(ids, [1, 2, 1]);
        assert_eq!(sensor.seq, 3);
    }

    #[test]
    #[should_panic(expected = "at least one target")]
    fn rejects_zero_targets() {
        let _ = Sensor::new(1, 0);
    }
}
