//! The live sky picture in Redis: one hash per target, `track:<sensor_id>:<target_id>`,
//! holding the latest Track of that target and expiring 30 s after its last update.
//! Knows Redis and the key layout, but not where the Tracks come from.

use std::sync::atomic::AtomicBool;
use std::time::Duration;

use common::Track;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::{AsyncCommands, RedisResult};
use tracing::{info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

/// A target not updated for this long disappears from the picture.
const TRACK_TTL_SECS: i64 = 30;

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
        let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
        loop {
            match try_connect(redis_url).await {
                Ok(connection) => {
                    info!(redis_url, "connected to Redis");
                    return Some(Self { connection });
                }
                Err(error) => warn!(redis_url, %error, "Redis not available yet"),
            }
            if !sleep_unless_shutdown(backoff.next_delay(), shutdown).await {
                return None;
            }
        }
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

        let stored: Option<u64> = self.connection.hget(&key, "timestamp_us").await?;
        if stored.is_some_and(|stored| stored > track.timestamp_us) {
            return Ok(StoreOutcome::Stale);
        }

        redis::pipe()
            // MULTI/EXEC: the write and its TTL are applied together or not at all.
            .atomic()
            .cmd("HSET")
            .arg(&key)
            .arg("sensor_id")
            .arg(track.sensor_id)
            .arg("seq")
            .arg(track.seq)
            .arg("timestamp_us")
            .arg(track.timestamp_us)
            .arg("target_id")
            .arg(track.target_id)
            .arg("range_m")
            .arg(track.range_m)
            .arg("azimuth_deg")
            .arg(track.azimuth_deg)
            .arg("elevation_deg")
            .arg(track.elevation_deg)
            .arg("radial_velocity_mps")
            .arg(track.radial_velocity_mps)
            .arg("rcs_dbsm")
            .arg(track.rcs_dbsm)
            .arg("received_at_us")
            .arg(track.received_at_us)
            .expire(&key, TRACK_TTL_SECS)
            .exec_async(&mut self.connection)
            .await?;
        Ok(StoreOutcome::Written)
    }
}

async fn try_connect(redis_url: &str) -> RedisResult<ConnectionManager> {
    let client = redis::Client::open(redis_url)?;
    let config = ConnectionManagerConfig::new()
        .set_connection_timeout(Some(CONNECT_TIMEOUT))
        .set_response_timeout(Some(RESPONSE_TIMEOUT));
    client.get_connection_manager_with_config(config).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_names_sensor_and_target() {
        assert_eq!(track_key(3, 17), "track:3:17");
    }
}
