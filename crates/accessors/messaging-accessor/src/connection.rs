use std::sync::atomic::AtomicBool;
use std::time::Duration;

use async_nats::jetstream;
use tracing::{info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

use crate::stream::ensure_stream;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// How long to wait for a publish ack before treating the publish as failed.
const ACK_TIMEOUT: Duration = Duration::from_secs(2);
const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Connects to NATS and makes sure the stream exists, retrying with backoff until both
/// work. Returns `None` only if shutdown is requested first.
///
/// Once connected, the client reconnects by itself after a NATS restart; this loop is
/// only for the first connection (e.g. NATS still starting up).
pub async fn connect(
    nats_url: &str,
    client_name: &str,
    shutdown: &AtomicBool,
) -> Option<jetstream::Context> {
    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    loop {
        match try_connect(nats_url, client_name).await {
            Ok(jetstream) => {
                info!(nats_url, "connected to NATS");
                return Some(jetstream);
            }
            Err(error) => warn!(nats_url, %error, "NATS not available yet"),
        }
        if !sleep_unless_shutdown(backoff.next_delay(), shutdown).await {
            return None;
        }
    }
}

async fn try_connect(
    nats_url: &str,
    client_name: &str,
) -> Result<jetstream::Context, async_nats::Error> {
    let options = async_nats::ConnectOptions::new()
        .name(client_name)
        .connection_timeout(CONNECT_TIMEOUT)
        // Makes NATS restarts visible in the log.
        .event_callback(|event| async move {
            match event {
                async_nats::Event::Connected => info!("NATS connection restored"),
                other => warn!(event = %other, "NATS connection event"),
            }
        });
    let client = async_nats::connect_with_options(nats_url, options).await?;
    let mut jetstream = jetstream::new(client);
    jetstream.set_timeout(ACK_TIMEOUT);
    ensure_stream(&jetstream).await?;
    Ok(jetstream)
}
