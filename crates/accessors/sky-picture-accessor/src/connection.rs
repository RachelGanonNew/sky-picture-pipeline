use std::sync::atomic::AtomicBool;

use redis::RedisResult;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use tracing::info;
use utilities::{Backoff, retry_until_ok};

use crate::config::{CONNECT_TIMEOUT, INITIAL_BACKOFF, MAX_BACKOFF, RESPONSE_TIMEOUT};

/// Connects, retrying with backoff while Redis is not reachable.
/// Returns `None` only if shutdown is requested first.
pub async fn connect(redis_url: &str, shutdown: &AtomicBool) -> Option<ConnectionManager> {
    let backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    let connection = retry_until_ok("connect to Redis", backoff, shutdown, async || {
        try_connect(redis_url).await
    })
    .await?;
    info!(redis_url, "connected to Redis");
    Some(connection)
}

async fn try_connect(redis_url: &str) -> RedisResult<ConnectionManager> {
    let client = redis::Client::open(redis_url)?;
    let config = ConnectionManagerConfig::new()
        .set_number_of_retries(0)
        .set_connection_timeout(Some(CONNECT_TIMEOUT))
        .set_response_timeout(Some(RESPONSE_TIMEOUT));
    client.get_connection_manager_with_config(config).await
}
