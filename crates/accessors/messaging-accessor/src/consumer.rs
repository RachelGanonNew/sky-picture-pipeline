use std::sync::atomic::AtomicBool;

use async_nats::jetstream::{
    self, AckKind,
    consumer::{AckPolicy, DeliverPolicy, PullConsumer, pull},
};
use common::Track;
use futures_util::StreamExt;
use tracing::{info, warn};
use utilities::{Backoff, retry_until_ok};

use crate::config::{
    CONSUMER_ACK_WAIT, FETCH_BATCH, FETCH_WAIT, INITIAL_BACKOFF, MAX_BACKOFF, MessagingConfig,
    RETRY_DELAY,
};
use crate::connection::connect;
use crate::stream::{STREAM_NAME, ensure_stream};

pub struct Delivery {
    pub track: serde_json::Result<Track>,
    message: jetstream::Message,
}

impl Delivery {
    pub async fn ack(&self) -> Result<(), async_nats::Error> {
        self.message.ack().await
    }

    pub async fn retry_later(&self) -> Result<(), async_nats::Error> {
        self.message.ack_with(AckKind::Nak(Some(RETRY_DELAY))).await
    }

    pub async fn reject(&self) -> Result<(), async_nats::Error> {
        self.message.ack_with(AckKind::Term).await
    }
}

pub struct TrackConsumer {
    jetstream: jetstream::Context,
    durable_name: String,
    consumer: PullConsumer,
}

impl TrackConsumer {
    pub async fn start(config: MessagingConfig, shutdown: &AtomicBool) -> Option<Self> {
        let jetstream = connect(&config, shutdown).await?;
        let durable_name = config.client_name;
        let backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
        let consumer = retry_until_ok("create the consumer", backoff, shutdown, async || {
            create_consumer(&jetstream, &durable_name).await
        })
        .await?;
        info!(durable_name, "consumer ready");
        Some(Self {
            jetstream,
            durable_name,
            consumer,
        })
    }

    pub async fn next_batch(&mut self) -> Result<Vec<Delivery>, async_nats::Error> {
        let result = self.fetch_batch().await;
        if result.is_err() {
            self.recreate_consumer().await;
        }
        result
    }

    async fn fetch_batch(&self) -> Result<Vec<Delivery>, async_nats::Error> {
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

    async fn recreate_consumer(&mut self) {
        match create_consumer(&self.jetstream, &self.durable_name).await {
            Ok(consumer) => {
                self.consumer = consumer;
                info!("consumer recreated");
            }
            Err(error) => warn!(%error, "consumer not recreated yet"),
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
                deliver_policy: DeliverPolicy::New,
                ack_wait: CONSUMER_ACK_WAIT,
                ..Default::default()
            },
        )
        .await?;
    Ok(consumer)
}
