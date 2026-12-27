//! The live sky picture in Redis: one hash per target, `track:<sensor_id>:<target_id>`,
//! holding the latest Track of that target and expiring 30 s after its last update.
//! Knows Redis and the key layout, but not where the Tracks come from.

use std::sync::atomic::AtomicBool;
use std::time::Duration;

use common::Track;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::{AsyncCommands, ErrorKind, RedisResult};
use serde_json::{Map, Value};
use tracing::info;
use utilities::{Backoff, retry_until_ok};

/// A target not updated for this long disappears from the picture.
const TRACK_TTL_SECS: i64 = 30;
/// The field that decides which of two Tracks is newer.
const TIMESTAMP_FIELD: &str = "timestamp_us";

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);
const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// The key of the hash that holds the latest Track of one target.
pub fn track_key(sensor_id: u16, target_id: u32) -> String {
    format!("track:{sensor_id}:{target_id}")
}

/// What happened to a Track given to [`SkyPictureStore::store`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreOutcome {
    Written,
    /// The hash already held a newer Track of this target, so this one was ignored.
    Stale,
}

pub struct SkyPictureStore {
    /// Reconnects by itself after a Redis restart; commands sent meanwhile fail, and the
    /// caller retries them.
    connection: ConnectionManager,
}

impl SkyPictureStore {
    /// Connects, retrying with backoff while Redis is not reachable.
    /// Returns `None` only if shutdown is requested first.
    pub async fn connect(redis_url: &str, shutdown: &AtomicBool) -> Option<Self> {
        let backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
        let connection = retry_until_ok("connect to Redis", backoff, shutdown, async || {
            try_connect(redis_url).await
        })
        .await?;
        info!(redis_url, "connected to Redis");
        Some(Self { connection })
    }

    /// Writes `track` into its hash and resets the TTL, unless the stored Track is newer.
    ///
    /// "Newer" is decided by `timestamp_us`, the time the sensor measured it, not the
    /// order of arrival: a redelivered old message must not replace a later one.
    ///
    /// The check and the write are two steps, which is safe because the SPM is the only
    /// writer and stores one Track at a time (`&mut self`). With several SPMs, another one
    /// could write in between, and both steps would have to run inside Redis.
    pub async fn store(&mut self, track: &Track) -> RedisResult<StoreOutcome> {
        let key = track_key(track.sensor_id, track.target_id);

        let stored: Option<u64> = self.connection.hget(&key, TIMESTAMP_FIELD).await?;
        if stored.is_some_and(|stored| stored > track.timestamp_us) {
            return Ok(StoreOutcome::Stale);
        }

        let fields = track_fields(track)?;
        redis::pipe()
            // MULTI/EXEC: the write and its TTL are applied together or not at all.
            .atomic()
            .hset_multiple(&key, &fields)
            .expire(&key, TRACK_TTL_SECS)
            .exec_async(&mut self.connection)
            .await?;
        Ok(StoreOutcome::Written)
    }
}

/// Every field of the Track with its name, taken from its JSON form. A field added to
/// `Track` is therefore stored without a change here.
fn track_fields(track: &Track) -> RedisResult<Vec<(String, String)>> {
    let json: Map<String, Value> = track
        .to_json()
        .and_then(|json| serde_json::from_slice(&json))
        .map_err(|error| (ErrorKind::Client, "track to fields", error.to_string()))?;
    Ok(json
        .into_iter()
        .map(|(name, value)| (name, value.to_string()))
        .collect())
}

async fn try_connect(redis_url: &str) -> RedisResult<ConnectionManager> {
    let client = redis::Client::open(redis_url)?;
    let config = ConnectionManagerConfig::new()
        // One attempt at a time: the retries, and noticing a shutdown, are up to our code.
        .set_number_of_retries(0)
        .set_connection_timeout(Some(CONNECT_TIMEOUT))
        .set_response_timeout(Some(RESPONSE_TIMEOUT));
    client.get_connection_manager_with_config(config).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_have_the_names_and_values_of_the_track() {
        let track = Track {
            sensor_id: 3,
            seq: 42,
            timestamp_us: 1_798_066_289_658_772,
            target_id: 17,
            range_m: 1200.1,
            azimuth_deg: 45.0,
            elevation_deg: 10.0,
            radial_velocity_mps: -30.0,
            rcs_dbsm: 5.0,
            received_at_us: 1_798_066_289_659_000,
        };
        let fields = track_fields(&track).unwrap();
        let has = |name: &str, value: &str| fields.contains(&(name.into(), value.into()));

        assert_eq!(fields.len(), 10);
        assert!(has("range_m", "1200.1"));
        // `store` reads this one back to find out which Track is newer.
        assert!(has(TIMESTAMP_FIELD, "1798066289658772"));
    }

    #[test]
    fn key_names_sensor_and_target() {
        assert_eq!(track_key(3, 17), "track:3:17");
    }
}
