use std::sync::atomic::AtomicBool;

use common::Track;
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, RedisResult};

use crate::config::TRACK_TTL_SECS;
use crate::connection::connect;
use crate::fields::{TIMESTAMP_FIELD, track_fields};
use crate::key::track_key;

/// What happened to a Track given to [`SkyPictureStore::store`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreOutcome {
    Written,
    Stale,
}

pub struct SkyPictureStore {
    connection: ConnectionManager,
}

impl SkyPictureStore {
    pub async fn connect(redis_url: &str, shutdown: &AtomicBool) -> Option<Self> {
        let connection = connect(redis_url, shutdown).await?;
        Some(Self { connection })
    }

    pub async fn store(&mut self, track: &Track) -> RedisResult<StoreOutcome> {
        let key = track_key(track.sensor_id, track.target_id);

        let stored: Option<u64> = self.connection.hget(&key, TIMESTAMP_FIELD).await?;
        if stored.is_some_and(|stored| stored > track.timestamp_us) {
            return Ok(StoreOutcome::Stale);
        }

        let fields = track_fields(track)?;
        redis::pipe()
            .atomic()
            .hset_multiple(&key, &fields)
            .expire(&key, TRACK_TTL_SECS)
            .exec_async(&mut self.connection)
            .await?;
        Ok(StoreOutcome::Written)
    }
}
