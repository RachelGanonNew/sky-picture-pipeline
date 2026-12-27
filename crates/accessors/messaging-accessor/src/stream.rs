use async_nats::jetstream::{self, stream};

use crate::config::{DUPLICATE_WINDOW, STREAM_MAX_AGE};

pub const STREAM_NAME: &str = "TRACKS";
const SUBJECT_PREFIX: &str = "tracks";

pub fn subject_for_sensor(sensor_id: u16) -> String {
    format!("{SUBJECT_PREFIX}.{sensor_id}")
}

pub async fn ensure_stream(jetstream: &jetstream::Context) -> Result<(), async_nats::Error> {
    jetstream
        .get_or_create_stream(stream::Config {
            name: STREAM_NAME.to_owned(),
            subjects: vec![format!("{SUBJECT_PREFIX}.>")],
            storage: stream::StorageType::File,
            max_age: STREAM_MAX_AGE,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subject_names_the_sensor() {
        assert_eq!(subject_for_sensor(3), "tracks.3");
    }
}
