use std::sync::atomic::AtomicBool;

use async_nats::jetstream;
use tracing::{info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

use crate::config::{
    CONNECT_TIMEOUT, INITIAL_BACKOFF, MAX_BACKOFF, MessagingConfig, PUBLISH_ACK_TIMEOUT,
};
use crate::stream::ensure_stream;

/// Connects to NATS and makes sure the stream exists, retrying with backoff until both
/// work. Returns `None` only if shutdown is requested first.
///
/// Once connected, the client reconnects by itself after a NATS restart; this loop is
/// only for the first connection (e.g. NATS still starting up).
pub async fn connect(
    config: &MessagingConfig,
    shutdown: &AtomicBool,
) -> Option<jetstream::Context> {
    let url = &config.url;
    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    loop {
        match try_connect(config).await {
            Ok(jetstream) => {
                info!(url, "connected to NATS");
                return Some(jetstream);
            }
            Err(error) => warn!(url, %error, "NATS not available yet"),
        }
        if !sleep_unless_shutdown(backoff.next_delay(), shutdown).await {
            return None;
        }
    }
}

async fn try_connect(config: &MessagingConfig) -> Result<jetstream::Context, async_nats::Error> {
    let options = async_nats::ConnectOptions::new()
        .name(&config.client_name)
        .connection_timeout(CONNECT_TIMEOUT)
        .event_callback(|event| async move {
            match event {
                async_nats::Event::Connected => info!("NATS connection restored"),
                other => warn!(event = %other, "NATS connection event"),
            }
        });
    let client = async_nats::connect_with_options(&config.url, options).await?;
    let mut jetstream = jetstream::new(client);
    jetstream.set_timeout(PUBLISH_ACK_TIMEOUT);
    ensure_stream(&jetstream).await?;
    Ok(jetstream)
}
