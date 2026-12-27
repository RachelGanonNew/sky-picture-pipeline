use std::sync::atomic::AtomicBool;

use async_nats::jetstream;
use tracing::{info, warn};
use utilities::{Backoff, retry_until_ok};

use crate::config::{
    CONNECT_TIMEOUT, INITIAL_BACKOFF, MAX_BACKOFF, MessagingConfig, PUBLISH_ACK_TIMEOUT,
};
use crate::stream::ensure_stream;

pub async fn connect(
    config: &MessagingConfig,
    shutdown: &AtomicBool,
) -> Option<jetstream::Context> {
    let backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    let jetstream = retry_until_ok("connect to NATS", backoff, shutdown, async || {
        try_connect(config).await
    })
    .await?;
    info!(url = config.url, "connected to NATS");
    Some(jetstream)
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
