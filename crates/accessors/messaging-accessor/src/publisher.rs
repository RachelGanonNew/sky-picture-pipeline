use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};

use async_nats::jetstream::{self, context::PublishErrorKind, message::PublishMessage};
use bytes::Bytes;
use common::Track;
use crossbeam_channel::Receiver;
use futures_util::future::join_all;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

use crate::config::{INITIAL_BACKOFF, MAX_BACKOFF, MessagingConfig, PUBLISH_BATCH};
use crate::connection::connect;
use crate::stream::{ensure_stream, subject_for_sensor};

#[derive(Debug, Default)]
pub struct PublisherStats {
    published: AtomicU64,
    publish_failures: AtomicU64,
    lost: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PublisherCounts {
    pub published: u64,
    pub publish_failures: u64,
    pub lost: u64,
}

impl PublisherStats {
    pub fn snapshot(&self) -> PublisherCounts {
        PublisherCounts {
            published: self.published.load(Ordering::Relaxed),
            publish_failures: self.publish_failures.load(Ordering::Relaxed),
            lost: self.lost.load(Ordering::Relaxed),
        }
    }
}

pub struct TrackPublisher {
    forwarder: JoinHandle<()>,
    publisher: JoinHandle<()>,
    stats: Arc<PublisherStats>,
}

impl TrackPublisher {
    pub fn start(
        config: MessagingConfig,
        input: Receiver<Track>,
        shutdown: Arc<AtomicBool>,
    ) -> io::Result<Self> {
        let stats = Arc::new(PublisherStats::default());
        let (sender, receiver) = mpsc::channel(PUBLISH_BATCH);

        let forwarder = thread::Builder::new()
            .name("publish-forwarder".to_owned())
            .spawn(move || {
                for track in input.iter() {
                    if sender.blocking_send(track).is_err() {
                        break;
                    }
                }
            })?;

        let publisher = {
            let stats = Arc::clone(&stats);
            thread::Builder::new()
                .name("publisher".to_owned())
                .spawn(move || {
                    let runtime = match tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        Ok(runtime) => runtime,
                        Err(error) => {
                            error!(%error, "could not start the tokio runtime");
                            return;
                        }
                    };
                    runtime.block_on(publish_until_closed(&config, receiver, &stats, &shutdown));
                })?
        };

        Ok(Self {
            forwarder,
            publisher,
            stats,
        })
    }

    pub fn stats(&self) -> Arc<PublisherStats> {
        Arc::clone(&self.stats)
    }

    pub fn join(self) {
        for (name, handle) in [("forwarder", self.forwarder), ("publisher", self.publisher)] {
            if handle.join().is_err() {
                error!(thread = name, "publisher thread panicked");
            }
        }
    }
}

struct Outgoing {
    subject: String,
    message_id: String,
    payload: Bytes,
}

impl Outgoing {
    fn new(track: &Track) -> serde_json::Result<Self> {
        Ok(Self {
            subject: subject_for_sensor(track.sensor_id),
            message_id: format!("{}-{}-{}", track.sensor_id, track.seq, track.timestamp_us),
            payload: Bytes::from(track.to_json()?),
        })
    }
}

async fn publish_until_closed(
    config: &MessagingConfig,
    mut input: mpsc::Receiver<Track>,
    stats: &PublisherStats,
    shutdown: &AtomicBool,
) {
    let Some(jetstream) = connect(config, shutdown).await else {
        info!("shutdown before NATS was reached, publisher stopping");
        count_rest_as_lost(&mut input, stats).await;
        return;
    };

    let mut batch = Vec::with_capacity(PUBLISH_BATCH);
    while let Some(track) = input.recv().await {
        add_to_batch(&mut batch, &track, stats);
        while batch.len() < PUBLISH_BATCH {
            match input.try_recv() {
                Ok(track) => add_to_batch(&mut batch, &track, stats),
                Err(_) => break,
            }
        }
        if !publish_until_acked(&jetstream, &mut batch, stats, shutdown).await {
            count_rest_as_lost(&mut input, stats).await;
            break;
        }
    }
    info!("publisher stopped");
}

async fn count_rest_as_lost(input: &mut mpsc::Receiver<Track>, stats: &PublisherStats) {
    let mut lost = 0;
    while input.recv().await.is_some() {
        lost += 1;
    }
    stats.lost.fetch_add(lost, Ordering::Relaxed);
    if lost > 0 {
        warn!(lost, "queued tracks were not published");
    }
}

fn add_to_batch(batch: &mut Vec<Outgoing>, track: &Track, stats: &PublisherStats) {
    match Outgoing::new(track) {
        Ok(outgoing) => batch.push(outgoing),
        Err(error) => {
            stats.lost.fetch_add(1, Ordering::Relaxed);
            warn!(%error, "track could not be encoded");
        }
    }
}

async fn publish_until_acked(
    jetstream: &jetstream::Context,
    batch: &mut Vec<Outgoing>,
    stats: &PublisherStats,
    shutdown: &AtomicBool,
) -> bool {
    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    loop {
        let attempted = batch.len();
        let failure = publish_batch_once(jetstream, batch).await;
        let failed = batch.len();
        stats
            .published
            .fetch_add((attempted - failed) as u64, Ordering::Relaxed);
        let Some(kind) = failure else {
            return true;
        };

        stats
            .publish_failures
            .fetch_add(failed as u64, Ordering::Relaxed);
        warn!(failed, error = %kind, "publish failed, retrying");

        if !sleep_unless_shutdown(backoff.next_delay(), shutdown).await {
            stats.lost.fetch_add(failed as u64, Ordering::Relaxed);
            warn!(lost = failed, "shutting down with unpublished tracks");
            batch.clear();
            return false;
        }
        if kind == PublishErrorKind::StreamNotFound {
            match ensure_stream(jetstream).await {
                Ok(()) => info!("stream created again"),
                Err(error) => warn!(%error, "could not create the stream"),
            }
        }
    }
}

async fn publish_batch_once(
    jetstream: &jetstream::Context,
    batch: &mut Vec<Outgoing>,
) -> Option<PublishErrorKind> {
    let mut failure = None;
    let mut failed = Vec::new();
    let mut waiting = Vec::with_capacity(batch.len());

    for outgoing in batch.drain(..) {
        let message = PublishMessage::build()
            .payload(outgoing.payload.clone())
            .message_id(&outgoing.message_id);
        match jetstream
            .send_publish(outgoing.subject.clone(), message)
            .await
        {
            Ok(ack) => waiting.push((outgoing, ack)),
            Err(error) => {
                failure = Some(error.kind());
                failed.push(outgoing);
            }
        }
    }

    let acks = waiting
        .into_iter()
        .map(|(outgoing, ack)| async move { (outgoing, ack.await) });
    for (outgoing, result) in join_all(acks).await {
        match result {
            Ok(ack) if ack.duplicate => debug!(stream_seq = ack.sequence, "duplicate dropped"),
            Ok(_) => {}
            Err(error) => {
                failure = Some(error.kind());
                failed.push(outgoing);
            }
        }
    }

    *batch = failed;
    failure
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track(seq: u32, timestamp_us: u64) -> Track {
        Track {
            sensor_id: 4,
            seq,
            timestamp_us,
            target_id: 9,
            range_m: 1200.0,
            azimuth_deg: 45.0,
            elevation_deg: 10.0,
            radial_velocity_mps: -30.0,
            rcs_dbsm: 5.0,
            received_at_us: timestamp_us + 100,
        }
    }

    #[test]
    fn outgoing_goes_to_the_sensor_subject_as_json() {
        let outgoing = Outgoing::new(&track(42, 1_000)).unwrap();
        assert_eq!(outgoing.subject, "tracks.4");
        assert_eq!(
            Track::from_json(&outgoing.payload).unwrap(),
            track(42, 1_000)
        );
    }

    #[test]
    fn message_id_differs_after_a_simulator_restart() {
        let before = Outgoing::new(&track(0, 1_000)).unwrap();
        let after = Outgoing::new(&track(0, 9_000)).unwrap();
        assert_ne!(before.message_id, after.message_id);
        assert_eq!(
            before.message_id,
            Outgoing::new(&track(0, 1_000)).unwrap().message_id
        );
    }
}
