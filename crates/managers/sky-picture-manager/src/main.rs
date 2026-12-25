//! Sky Picture Manager: keeps the live sky picture in Redis up to date from the Tracks
//! the REM publishes to NATS JetStream.
//!
//! ```text
//! NATS (TRACKS) ─► messaging-accessor ─► SPM loop ─► sky-picture-accessor ─► Redis
//! ```
//!
//! One loop does everything, in order: fetch a batch, write each Track to Redis, and ack
//! a message only after its write succeeded. A message that was not acked is delivered
//! again, so a Redis or NATS outage loses nothing; it only delays the picture.

mod config;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use messaging_accessor::{Delivery, TrackConsumer};
use sky_picture_accessor::{SkyPictureStore, StoreOutcome};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;
use utilities::{Backoff, sleep_unless_shutdown};

use config::SkyPictureManagerConfig;

/// JetStream remembers this consumer's position under this name.
const DURABLE_NAME: &str = "sky-picture-manager";
const REPORT_INTERVAL: Duration = Duration::from_secs(5);
const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Only the main loop updates these, so plain numbers are enough (no atomics).
#[derive(Debug, Default, Clone, Copy)]
struct Counts {
    /// Tracks written to Redis.
    written: u64,
    /// Tracks ignored because Redis already held a newer one for that target.
    stale: u64,
    /// Messages that were not a valid Track; rejected so they are not delivered again.
    invalid: u64,
    /// Failed Redis writes; the messages are delivered again.
    redis_errors: u64,
    /// Failed fetches or acks.
    nats_errors: u64,
}

impl Counts {
    /// One log line with every counter; `written_per_s` is the rate since the last line.
    fn log(&self, message: &str, written_per_s: u64) {
        info!(
            written = self.written,
            stale = self.stale,
            invalid = self.invalid,
            redis_errors = self.redis_errors,
            nats_errors = self.nats_errors,
            written_per_s,
            "{message}"
        );
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    // Log level comes from RUST_LOG (e.g. RUST_LOG=debug), defaulting to info.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = SkyPictureManagerConfig::from_env();
    info!(?config, "starting sky picture manager");

    let shutdown = Arc::new(AtomicBool::new(false));
    {
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            wait_for_signal().await;
            info!("shutdown requested");
            shutdown.store(true, Ordering::Relaxed);
        });
    }

    let Some(mut store) = SkyPictureStore::connect(&config.redis_url, &shutdown).await else {
        return Ok(());
    };
    let Some(mut consumer) =
        TrackConsumer::connect(&config.nats_url, DURABLE_NAME, &shutdown).await
    else {
        return Ok(());
    };

    let mut counts = Counts::default();
    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    let mut last_report = Instant::now();
    let mut written_at_last_report = 0;

    // Each fetch returns within about a second, so the flag is checked often.
    while !shutdown.load(Ordering::Relaxed) {
        let healthy = match consumer.next_batch().await {
            Ok(batch) => store_batch(&mut store, &batch, &mut counts).await,
            Err(error) => {
                counts.nats_errors += 1;
                warn!(%error, "fetch failed");
                if let Err(error) = consumer.recover().await {
                    warn!(%error, "consumer not recovered yet");
                }
                false
            }
        };
        if healthy {
            backoff.reset();
        } else {
            // Wakes early on shutdown, so a long Redis outage does not delay it.
            sleep_unless_shutdown(backoff.next_delay(), &shutdown).await;
        }

        // The loop wakes about once a second, so reports come every 5-6 s; the rate is
        // computed over the time that really passed.
        let elapsed = last_report.elapsed();
        if elapsed >= REPORT_INTERVAL {
            let written = counts.written - written_at_last_report;
            let written_per_s = written * 1000 / u64::try_from(elapsed.as_millis()).unwrap_or(1);
            counts.log("counters", written_per_s);
            written_at_last_report = counts.written;
            last_report = Instant::now();
        }
    }

    counts.log("sky picture manager stopped", 0);
    Ok(())
}

/// Writes every Track of the batch, acking each message after its write. If Redis fails,
/// stops and gives the rest of the batch back to be delivered again. Returns `false`
/// then, so the caller waits before the next try.
async fn store_batch(store: &mut SkyPictureStore, batch: &[Delivery], counts: &mut Counts) -> bool {
    for (index, delivery) in batch.iter().enumerate() {
        let track = match &delivery.track {
            Ok(track) => track,
            Err(error) => {
                counts.invalid += 1;
                warn!(%error, "message is not a valid track, rejecting it");
                if let Err(error) = delivery.reject().await {
                    counts.nats_errors += 1;
                    warn!(%error, "reject failed");
                }
                continue;
            }
        };

        match store.store(track).await {
            Ok(StoreOutcome::Written) => counts.written += 1,
            Ok(StoreOutcome::Stale) => counts.stale += 1,
            Err(error) => {
                counts.redis_errors += 1;
                warn!(%error, "Redis write failed, retrying later");
                give_back(&batch[index..], counts).await;
                return false;
            }
        }
        // Only now, with the Track safely in Redis. If this ack is lost, the message
        // comes again, and writing the same Track twice does no harm.
        if let Err(error) = delivery.ack().await {
            counts.nats_errors += 1;
            warn!(%error, "ack failed");
        }
    }
    true
}

/// Asks JetStream to deliver these messages again soon, instead of waiting for the
/// ack timeout. If even that fails, the ack timeout still brings them back.
async fn give_back(deliveries: &[Delivery], counts: &mut Counts) {
    for delivery in deliveries {
        if delivery.retry_later().await.is_err() {
            counts.nats_errors += 1;
        }
    }
}

/// Returns on Ctrl-C, or on SIGTERM (what `docker stop` sends) where it exists.
async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = terminate.recv() => {}
                }
                return;
            }
            Err(error) => warn!(%error, "cannot listen for SIGTERM, only Ctrl-C will stop"),
        }
    }
    if let Err(error) = tokio::signal::ctrl_c().await {
        warn!(%error, "cannot listen for Ctrl-C");
        std::future::pending::<()>().await;
    }
}
