const MIN_RANGE_M: f32 = 500.0;
const MAX_RANGE_M: f32 = 50_000.0;
const TURN_DEG_PER_SEC: f32 = 0.5;

pub struct Target {
    pub id: u32,
    pub range_m: f32,
    pub azimuth_deg: f32,
    pub elevation_deg: f32,
    pub radial_velocity_mps: f32,
    pub rcs_dbsm: f32,
}

impl Target {
    pub fn new(id: u32) -> Self {
        Self {
            id,
            range_m: 1000.0 * id as f32,
            azimuth_deg: 18.0 * id as f32 % 360.0,
            elevation_deg: 10.0,
            radial_velocity_mps: 100.0,
            rcs_dbsm: 5.0,
        }
    }

    pub fn update(&mut self, seconds: f32) {
        self.range_m += self.radial_velocity_mps * seconds;
        self.azimuth_deg = (self.azimuth_deg + TURN_DEG_PER_SEC * seconds) % 360.0;

        if self.range_m > MAX_RANGE_M {
            self.radial_velocity_mps = -100.0;
        } else if self.range_m < MIN_RANGE_M {
            self.radial_velocity_mps = 100.0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_moves_away() {
        let mut target = Target::new(1);
        target.update(2.0);
        assert!((target.range_m - 1200.0).abs() < f32::EPSILON * 1200.0);
    }

    #[test]
    fn target_turns_back_when_too_far() {
        let mut target = Target::new(1);
        target.range_m = MAX_RANGE_M;
        target.update(1.0);
        assert!(target.radial_velocity_mps < 0.0);
    }
}
