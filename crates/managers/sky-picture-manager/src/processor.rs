use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use messaging_accessor::{Delivery, MessagingConfig, TrackConsumer};
use sky_picture_accessor::{SkyPictureStore, StoreOutcome};
use tracing::{info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

use crate::config::{
    INITIAL_BACKOFF, MAX_BACKOFF, NATS_CLIENT_NAME, REPORT_INTERVAL, SkyPictureManagerConfig,
};

#[derive(Debug, Default, Clone, Copy)]
struct Counts {
    written: u64,
    stale: u64,
    invalid: u64,
    redis_errors: u64,
    nats_errors: u64,
}

impl Counts {
    fn log_counters(&self, message: &str, written_per_s: u64) {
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

pub struct TrackProcessor {
    consumer: TrackConsumer,
    store: SkyPictureStore,
    counts: Counts,
}

impl TrackProcessor {
    pub async fn connect(config: &SkyPictureManagerConfig, shutdown: &AtomicBool) -> Option<Self> {
        info!(?config, "starting sky picture manager");

        let store = SkyPictureStore::connect(&config.redis_url, shutdown).await?;
        let messaging = MessagingConfig::new(&config.nats_url, NATS_CLIENT_NAME);
        let consumer = TrackConsumer::start(messaging, shutdown).await?;
        Some(Self {
            consumer,
            store,
            counts: Counts::default(),
        })
    }

    pub async fn process_until_shutdown(mut self, shutdown: &AtomicBool) {
        let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
        let mut last_report = Instant::now();
        let mut written_at_last_report = 0;

        while !shutdown.load(Ordering::Relaxed) {
            if self.process_next_batch().await {
                backoff.reset();
            } else {
                sleep_unless_shutdown(backoff.next_delay(), shutdown).await;
            }

            let elapsed = last_report.elapsed();
            if elapsed >= REPORT_INTERVAL {
                let written = self.counts.written - written_at_last_report;
                let written_per_s = (written as f64 / elapsed.as_secs_f64()) as u64;
                self.counts.log_counters("counters", written_per_s);
                written_at_last_report = self.counts.written;
                last_report = Instant::now();
            }
        }

        self.counts.log_counters("sky picture manager stopped", 0);
    }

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
            if !self.process_delivery(delivery).await {
                self.return_to_nats(&batch[index..]).await;
                return false;
            }
        }
        true
    }

    async fn process_delivery(&mut self, delivery: &Delivery) -> bool {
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

        if let Err(error) = delivery.ack().await {
            self.counts.nats_errors += 1;
            warn!(%error, "ack failed");
        }
        true
    }

    async fn return_to_nats(&mut self, deliveries: &[Delivery]) {
        for delivery in deliveries {
            if let Err(error) = delivery.retry_later().await {
                self.counts.nats_errors += 1;
                warn!(%error, "could not return the message to NATS");
            }
        }
    }
}
