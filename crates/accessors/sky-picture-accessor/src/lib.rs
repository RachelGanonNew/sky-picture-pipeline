//! The live sky picture in Redis: one hash per target, `track:<sensor_id>:<target_id>`,
//! holding the latest Track of that target and expiring 30 s after its last update.
//! Knows Redis and the key layout, but not where the Tracks come from.

use std::sync::atomic::AtomicBool;
use std::time::Duration;

use common::Track;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::{RedisResult, Script};
use tracing::{info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

/// A target not updated for this long disappears from the picture.
pub const TRACK_TTL: Duration = Duration::from_secs(30);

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
    script: Script,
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
                    return Some(Self {
                        connection,
                        script: Script::new(include_str!("store_track.lua")),
                    });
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
    pub async fn store(&mut self, track: &Track) -> RedisResult<StoreOutcome> {
        let mut invocation = self.script.key(track_key(track.sensor_id, track.target_id));
        invocation
            .arg(track.timestamp_us)
            .arg(TRACK_TTL.as_secs())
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
            .arg(track.received_at_us);
        // Sends EVALSHA; if Redis does not know the script yet (first call, or after a
        // restart emptied its script cache), loads it and tries again.
        let written: i64 = invocation.invoke_async(&mut self.connection).await?;
        Ok(if written == 1 {
            StoreOutcome::Written
        } else {
            StoreOutcome::Stale
        })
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
