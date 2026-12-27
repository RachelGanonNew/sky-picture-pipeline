//! The JetStream stream that carries the Tracks. Both the publisher (REM) and the
//! consumer (SPM) make sure it exists, so neither has to start first.

use async_nats::jetstream::{self, stream};

use crate::config::{DUPLICATE_WINDOW, STREAM_MAX_AGE};

pub const STREAM_NAME: &str = "TRACKS";
/// Every subject of the stream: `tracks.<sensor_id>`.
const STREAM_SUBJECTS: &str = "tracks.>";

/// The subject a Track of this sensor is published to.
pub fn subject(sensor_id: u16) -> String {
    format!("tracks.{sensor_id}")
}

/// Creates the stream, or does nothing if it already exists.
pub async fn ensure_stream(jetstream: &jetstream::Context) -> Result<(), async_nats::Error> {
    jetstream
        .get_or_create_stream(stream::Config {
            name: STREAM_NAME.to_owned(),
            subjects: vec![STREAM_SUBJECTS.to_owned()],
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
        assert_eq!(subject(3), "tracks.3");
    }
}
