use std::sync::atomic::AtomicBool;

use async_nats::jetstream::{
    self, AckKind,
    consumer::{AckPolicy, DeliverPolicy, PullConsumer, pull},
};
use common::Track;
use futures_util::StreamExt;
use tracing::{info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

use crate::config::{
    CONSUMER_ACK_WAIT, FETCH_BATCH, FETCH_WAIT, INITIAL_BACKOFF, MAX_BACKOFF, MessagingConfig,
    RETRY_DELAY,
};
use crate::connection::connect;
use crate::stream::{STREAM_NAME, ensure_stream};

/// One message from the stream. It must be acked once handled, or it is delivered again.
pub struct Delivery {
    /// The Track in the message, or why it could not be read.
    pub track: serde_json::Result<Track>,
    message: jetstream::Message,
}

impl Delivery {
    /// Handled: JetStream will not deliver it to this consumer again.
    pub async fn ack(&self) -> Result<(), async_nats::Error> {
        self.message.ack().await
    }

    /// Not handled now: deliver it again shortly.
    pub async fn retry_later(&self) -> Result<(), async_nats::Error> {
        self.message.ack_with(AckKind::Nak(Some(RETRY_DELAY))).await
    }

    /// Can never be handled (unreadable): never deliver it again.
    pub async fn reject(&self) -> Result<(), async_nats::Error> {
        self.message.ack_with(AckKind::Term).await
    }
}

/// A durable consumer on the TRACKS stream.
///
/// Durable means JetStream remembers, under `durable_name`, which messages were acked.
/// After a restart of the consumer process, delivery continues where it stopped.
pub struct TrackConsumer {
    jetstream: jetstream::Context,
    durable_name: String,
    consumer: PullConsumer,
}

impl TrackConsumer {
    /// Connects, creates the stream and the consumer if they do not exist, and retries
    /// with backoff until all of that works. Returns `None` only on shutdown.
    pub async fn start(config: MessagingConfig, shutdown: &AtomicBool) -> Option<Self> {
        let jetstream = connect(&config, shutdown).await?;
        let durable_name = config.client_name;
        let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
        loop {
            match create_consumer(&jetstream, &durable_name).await {
                Ok(consumer) => {
                    info!(durable_name, "consumer ready");
                    return Some(Self {
                        jetstream,
                        durable_name,
                        consumer,
                    });
                }
                Err(error) => warn!(%error, "could not create the consumer"),
            }
            if !sleep_unless_shutdown(backoff.next_delay(), shutdown).await {
                return None;
            }
        }
    }

    /// Waits up to about a second and returns the messages that arrived, at most
    /// `FETCH_BATCH`. An empty batch only means nothing new came in.
    ///
    /// On an error, wait a little and call it again: everything needed to work again after
    /// a NATS restart is done here.
    pub async fn next_batch(&mut self) -> Result<Vec<Delivery>, async_nats::Error> {
        let result = self.fetch().await;
        if result.is_err() {
            self.recover().await;
        }
        result
    }

    async fn fetch(&self) -> Result<Vec<Delivery>, async_nats::Error> {
        let mut messages = self
            .consumer
            .fetch()
            .max_messages(FETCH_BATCH)
            .expires(FETCH_WAIT)
            .messages()
            .await?;

        let mut batch = Vec::with_capacity(FETCH_BATCH);
        while let Some(message) = messages.next().await {
            let message = message?;
            batch.push(Delivery {
                track: Track::from_json(&message.payload),
                message,
            });
        }
        Ok(batch)
    }

    /// The client reconnects to NATS by itself, but if NATS lost its data the stream and
    /// the consumer are gone and must be created again.
    async fn recover(&mut self) {
        match create_consumer(&self.jetstream, &self.durable_name).await {
            Ok(consumer) => {
                self.consumer = consumer;
                info!("consumer recovered");
            }
            Err(error) => warn!(%error, "consumer not recovered yet"),
        }
    }
}

async fn create_consumer(
    jetstream: &jetstream::Context,
    durable_name: &str,
) -> Result<PullConsumer, async_nats::Error> {
    ensure_stream(jetstream).await?;
    let stream = jetstream.get_stream(STREAM_NAME).await?;
    let consumer = stream
        .get_or_create_consumer(
            durable_name,
            pull::Config {
                durable_name: Some(durable_name.to_owned()),
                ack_policy: AckPolicy::Explicit,
                // On first creation, start from new messages: a Track older than the
                // 30 s TTL would expire from the picture at once anyway. Afterwards the
                // durable consumer continues from its last acked message.
                deliver_policy: DeliverPolicy::New,
                ack_wait: CONSUMER_ACK_WAIT,
                ..Default::default()
            },
        )
        .await?;
    Ok(consumer)
}
