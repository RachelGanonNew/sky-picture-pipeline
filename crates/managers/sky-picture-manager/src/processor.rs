use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use messaging_accessor::{Delivery, TrackConsumer};
use sky_picture_accessor::{SkyPictureStore, StoreOutcome};
use tracing::{info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

const REPORT_INTERVAL: Duration = Duration::from_secs(5);
const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Only the processor updates these, so plain numbers are enough (no atomics).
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

/// Takes Tracks from NATS and stores them in Redis, one at a time and in order.
///
/// A message is acked only after its write succeeded. One that was not acked is delivered
/// again, so a Redis or NATS outage loses nothing; it only delays the picture.
pub struct TrackProcessor {
    consumer: TrackConsumer,
    store: SkyPictureStore,
    counts: Counts,
}

impl TrackProcessor {
    pub fn new(consumer: TrackConsumer, store: SkyPictureStore) -> Self {
        Self {
            consumer,
            store,
            counts: Counts::default(),
        }
    }

    /// Runs until `shutdown` is set.
    pub async fn run(mut self, shutdown: &AtomicBool) {
        let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
        let mut last_report = Instant::now();
        let mut written_at_last_report = 0;

        // Each fetch returns within about a second, so the flag is checked often.
        while !shutdown.load(Ordering::Relaxed) {
            if self.process_next_batch().await {
                backoff.reset();
            } else {
                // Wakes early on shutdown, so a long Redis outage does not delay it.
                sleep_unless_shutdown(backoff.next_delay(), shutdown).await;
            }

            // The loop wakes about once a second, so reports come every 5-6 s; the rate is
            // computed over the time that really passed.
            let elapsed = last_report.elapsed();
            if elapsed >= REPORT_INTERVAL {
                let written = self.counts.written - written_at_last_report;
                let written_per_s =
                    written * 1000 / u64::try_from(elapsed.as_millis()).unwrap_or(1);
                self.counts.log("counters", written_per_s);
                written_at_last_report = self.counts.written;
                last_report = Instant::now();
            }
        }

        self.counts.log("track processor stopped", 0);
    }

    /// Returns `false` if NATS or Redis failed, so the caller waits before the next try.
    async fn process_next_batch(&mut self) -> bool {
        let batch = match self.consumer.next_batch().await {
            Ok(batch) => batch,
            Err(error) => {
                self.counts.nats_errors += 1;
                warn!(%error, "fetch failed");
                return false;
            }
        };

        for (index, delivery) in batch.iter().enumerate() {
            if !self.process(delivery).await {
                self.give_back(&batch[index..]).await;
                return false;
            }
        }
        true
    }

    /// Handles one message: store its Track, then ack it. Returns `false` if Redis failed;
    /// the message is not acked then.
    async fn process(&mut self, delivery: &Delivery) -> bool {
        let track = match &delivery.track {
            Ok(track) => track,
            Err(error) => {
                self.counts.invalid += 1;
                warn!(%error, "message is not a valid track, rejecting it");
                if let Err(error) = delivery.reject().await {
                    self.counts.nats_errors += 1;
                    warn!(%error, "reject failed");
                }
                return true;
            }
        };

        match self.store.store(track).await {
            Ok(StoreOutcome::Written) => self.counts.written += 1,
            Ok(StoreOutcome::Stale) => self.counts.stale += 1,
            Err(error) => {
                self.counts.redis_errors += 1;
                warn!(%error, "Redis write failed, retrying later");
                return false;
            }
        }

        // Only now, with the Track safely in Redis. If this ack is lost, the message
        // comes again, and writing the same Track twice does no harm.
        if let Err(error) = delivery.ack().await {
            self.counts.nats_errors += 1;
            warn!(%error, "ack failed");
        }
        true
    }

    /// Asks JetStream to deliver these messages again soon, instead of waiting for the
    /// ack timeout. If even that fails, the ack timeout still brings them back.
    async fn give_back(&mut self, deliveries: &[Delivery]) {
        for delivery in deliveries {
            if delivery.retry_later().await.is_err() {
                self.counts.nats_errors += 1;
            }
        }
    }
}
