use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};

use async_nats::jetstream::{
    self,
    context::{PublishError, PublishErrorKind},
    message::PublishMessage,
};
use bytes::Bytes;
use common::Track;
use crossbeam_channel::Receiver;
use tokio::runtime::Runtime;
use tracing::{debug, error, info, warn};
use utilities::{Backoff, sleep_unless_shutdown};

use crate::config::{INITIAL_BACKOFF, MAX_BACKOFF, MessagingConfig, RUNTIME_THREADS};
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
    thread: JoinHandle<()>,
    stats: Arc<PublisherStats>,
}

impl TrackPublisher {
    pub fn start(
        config: MessagingConfig,
        input: Receiver<Track>,
        shutdown: Arc<AtomicBool>,
    ) -> io::Result<Self> {
        let stats = Arc::new(PublisherStats::default());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(RUNTIME_THREADS)
            .enable_all()
            .build()?;

        let thread_stats = Arc::clone(&stats);
        let thread = thread::Builder::new()
            .name("publisher".to_owned())
            .spawn(move || publish_tracks(&runtime, &config, &input, &thread_stats, &shutdown))?;

        Ok(Self { thread, stats })
    }

    pub fn stats(&self) -> Arc<PublisherStats> {
        Arc::clone(&self.stats)
    }

    pub fn join(self) {
        if self.thread.join().is_err() {
            error!("the publisher thread panicked");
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

fn publish_tracks(
    runtime: &Runtime,
    config: &MessagingConfig,
    input: &Receiver<Track>,
    stats: &PublisherStats,
    shutdown: &AtomicBool,
) {
    if let Some(jetstream) = runtime.block_on(connect(config, shutdown)) {
        for track in input {
            if !runtime.block_on(publish_until_acked(&jetstream, &track, stats, shutdown)) {
                break;
            }
        }
    }
    count_rest_as_lost(input, stats);
    info!("publisher stopped");
}

async fn publish_until_acked(
    jetstream: &jetstream::Context,
    track: &Track,
    stats: &PublisherStats,
    shutdown: &AtomicBool,
) -> bool {
    let outgoing = match Outgoing::new(track) {
        Ok(outgoing) => outgoing,
        Err(error) => {
            stats.lost.fetch_add(1, Ordering::Relaxed);
            warn!(%error, "track could not be encoded");
            return true;
        }
    };

    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    loop {
        let error = match publish_once(jetstream, &outgoing).await {
            Ok(()) => {
                stats.published.fetch_add(1, Ordering::Relaxed);
                return true;
            }
            Err(error) => error,
        };
        stats.publish_failures.fetch_add(1, Ordering::Relaxed);
        warn!(%error, "publish failed, retrying");

        if !sleep_unless_shutdown(backoff.next_delay(), shutdown).await {
            stats.lost.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        if error.kind() == PublishErrorKind::StreamNotFound {
            match ensure_stream(jetstream).await {
                Ok(()) => info!("stream created again"),
                Err(error) => warn!(%error, "could not create the stream"),
            }
        }
    }
}

async fn publish_once(
    jetstream: &jetstream::Context,
    outgoing: &Outgoing,
) -> Result<(), PublishError> {
    let message = PublishMessage::build()
        .payload(outgoing.payload.clone())
        .message_id(&outgoing.message_id);
    let ack = jetstream
        .send_publish(outgoing.subject.clone(), message)
        .await?
        .await?;
    if ack.duplicate {
        debug!(stream_seq = ack.sequence, "duplicate dropped");
    }
    Ok(())
}

fn count_rest_as_lost(input: &Receiver<Track>, stats: &PublisherStats) {
    let lost = input.iter().map(|_| 1).sum();
    stats.lost.fetch_add(lost, Ordering::Relaxed);
    if lost > 0 {
        warn!(lost, "queued tracks were not published");
    }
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
