pub fn track_key(sensor_id: u16, target_id: u32) -> String {
    format!("track:{sensor_id}:{target_id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_names_sensor_and_target() {
        assert_eq!(track_key(3, 17), "track:3:17");
    }
}
