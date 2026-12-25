use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use async_nats::jetstream::{self, context::PublishErrorKind, message::PublishMessage};
use bytes::Bytes;
use common::Track;
use crossbeam_channel::Receiver;
use futures_util::future::join_all;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

use crate::connection::connect;
use crate::stream::{ensure_stream, subject};

const CLIENT_NAME: &str = "resource-exchange-manager";
/// Most Tracks sent before waiting for their acks. Waiting for each ack before sending
/// the next would limit us to one message per round trip.
const MAX_BATCH: usize = 256;
const INITIAL_RETRY: Duration = Duration::from_millis(200);
const MAX_RETRY: Duration = Duration::from_secs(5);

#[derive(Debug, Default)]
pub struct PublisherStats {
    published: AtomicU64,
    publish_failures: AtomicU64,
    lost: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PublisherCounts {
    /// Tracks stored by JetStream (the ack came back).
    pub published: u64,
    /// Failed attempts; each of them is retried.
    pub publish_failures: u64,
    /// Tracks given up on: could not be encoded, or still unpublished at shutdown.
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

/// Publishes every Track from `input` to JetStream and waits for its ack.
///
/// The NATS client is async (tokio), the rest of the REM uses plain threads. This type
/// hides that: it owns one thread that runs a small tokio runtime, and one thread that
/// moves Tracks from the crossbeam channel into a tokio channel the async code can await.
pub struct TrackPublisher {
    forwarder: JoinHandle<()>,
    publisher: JoinHandle<()>,
    stats: Arc<PublisherStats>,
}

impl TrackPublisher {
    /// Starts publishing. Returns at once; connecting to NATS happens in the background,
    /// and until it succeeds the input channel fills up and pushes back on the pipeline.
    ///
    /// Stops when `input` is closed and everything taken from it is published, or, when
    /// shutdown is requested, as soon as it cannot make progress (NATS unreachable).
    pub fn start(
        nats_url: String,
        input: Receiver<Track>,
        shutdown: Arc<AtomicBool>,
    ) -> io::Result<Self> {
        let stats = Arc::new(PublisherStats::default());
        let (sender, receiver) = mpsc::channel(MAX_BATCH);

        let forwarder = thread::Builder::new()
            .name("publish-forwarder".to_owned())
            .spawn(move || {
                for track in input.iter() {
                    // Fails only when the publisher has stopped; then stop too, which
                    // drops `input` and lets the stages before us notice.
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
                    runtime.block_on(run(&nats_url, receiver, &stats, &shutdown));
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

/// A Track ready to send. Kept until its ack arrives, so it can be sent again on failure.
struct Outgoing {
    subject: String,
    /// `Nats-Msg-Id`: if a retry stores the same Track twice, JetStream drops the copy.
    message_id: String,
    payload: Bytes,
}

impl Outgoing {
    fn new(track: &Track) -> serde_json::Result<Self> {
        Ok(Self {
            subject: subject(track.sensor_id),
            message_id: format!("{}-{}-{}", track.sensor_id, track.seq, track.timestamp_us),
            // `Vec<u8>` → `Bytes` takes ownership of the buffer; nothing is copied.
            payload: Bytes::from(track.to_json()?),
        })
    }
}

async fn run(
    nats_url: &str,
    mut input: mpsc::Receiver<Track>,
    stats: &PublisherStats,
    shutdown: &AtomicBool,
) {
    let Some(jetstream) = connect(nats_url, CLIENT_NAME, shutdown).await else {
        info!("shutdown before NATS was reached, publisher stopping");
        discard_rest(&mut input, stats).await;
        return;
    };

    let mut batch = Vec::with_capacity(MAX_BATCH);
    // `None` means the forwarder is done: the pipeline before us has stopped.
    while let Some(track) = input.recv().await {
        add(&mut batch, &track, stats);
        // Take whatever else is already waiting, without waiting for more.
        while batch.len() < MAX_BATCH {
            match input.try_recv() {
                Ok(track) => add(&mut batch, &track, stats),
                Err(_) => break,
            }
        }
        if !publish_batch(&jetstream, &mut batch, stats, shutdown).await {
            // Trying the remaining batches too would take longer than the shutdown may.
            discard_rest(&mut input, stats).await;
            break;
        }
    }
    info!("publisher stopped");
}

/// Counts everything still in the pipeline as lost. Used only during shutdown, when the
/// stages before us are stopping, so `input` closes soon and this ends.
async fn discard_rest(input: &mut mpsc::Receiver<Track>, stats: &PublisherStats) {
    let mut lost = 0;
    while input.recv().await.is_some() {
        lost += 1;
    }
    stats.lost.fetch_add(lost, Ordering::Relaxed);
    if lost > 0 {
        warn!(lost, "queued tracks were not published");
    }
}

fn add(batch: &mut Vec<Outgoing>, track: &Track, stats: &PublisherStats) {
    match Outgoing::new(track) {
        Ok(outgoing) => batch.push(outgoing),
        Err(error) => {
            stats.lost.fetch_add(1, Ordering::Relaxed);
            warn!(%error, "track could not be encoded");
        }
    }
}

/// Publishes the whole batch, retrying the Tracks whose publish failed until all are
/// acked. Gives up only when shutdown is requested, and then returns `false`.
/// Leaves `batch` empty.
async fn publish_batch(
    jetstream: &jetstream::Context,
    batch: &mut Vec<Outgoing>,
    stats: &PublisherStats,
    shutdown: &AtomicBool,
) -> bool {
    let mut backoff = Backoff::new(INITIAL_RETRY, MAX_RETRY);
    loop {
        let attempted = batch.len();
        let failure = publish_once(jetstream, batch).await;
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
        // NATS came back without its data (e.g. a new container): create the stream again.
        if kind == PublishErrorKind::StreamNotFound {
            match ensure_stream(jetstream).await {
                Ok(()) => info!("stream created again"),
                Err(error) => warn!(%error, "could not create the stream"),
            }
        }
    }
}

/// Sends every message in `batch`, then waits for all the acks. Removes the acked ones
/// from `batch`, so only the failed ones are left. Returns the kind of the last failure.
async fn publish_once(
    jetstream: &jetstream::Context,
    batch: &mut Vec<Outgoing>,
) -> Option<PublishErrorKind> {
    let mut failure = None;
    let mut failed = Vec::new();
    let mut waiting = Vec::with_capacity(batch.len());

    for outgoing in batch.drain(..) {
        // Cloning `Bytes` only adds a reference to the same buffer; we keep our handle
        // so the message can be sent again if this attempt fails.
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

    // All acks are awaited together. One by one, each would get its own timeout, so a full
    // batch of lost acks would block for `MAX_BATCH` timeouts instead of one.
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
        // After a restart the simulator counts seq from 0 again; the timestamp keeps the
        // IDs apart, so JetStream does not drop the new Tracks as duplicates.
        let before = Outgoing::new(&track(0, 1_000)).unwrap();
        let after = Outgoing::new(&track(0, 9_000)).unwrap();
        assert_ne!(before.message_id, after.message_id);
        assert_eq!(
            before.message_id,
            Outgoing::new(&track(0, 1_000)).unwrap().message_id
        );
    }
}
