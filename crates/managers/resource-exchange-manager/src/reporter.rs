use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use messaging_accessor::PublisherStats;
use tracing::info;
use transform_engine::TransformStats;
use transport_accessor::TransportStats;

use crate::dispatcher::DispatchStats;

pub const REPORT_INTERVAL: Duration = Duration::from_secs(5);
/// Longest single sleep, so a shutdown is noticed quickly.
const SHUTDOWN_POLL: Duration = Duration::from_millis(100);

/// The counters of every stage. Each component owns its own; the manager only reads them.
#[derive(Clone)]
pub struct PipelineStats {
    pub transport: Arc<TransportStats>,
    pub dispatch: Arc<DispatchStats>,
    pub transform: Arc<TransformStats>,
    pub publisher: Arc<PublisherStats>,
}

impl PipelineStats {
    /// One log line with every counter, in pipeline order. When all is well,
    /// detections ≈ decoded ≈ published, and dropped, decode_errors and lost stay at 0.
    pub fn log(&self, message: &str, detections_per_s: u64, published_per_s: u64) {
        let transport = self.transport.snapshot();
        let dispatch = self.dispatch.snapshot();
        let transform = self.transform.snapshot();
        let publisher = self.publisher.snapshot();
        info!(
            connections = transport.connections_active,
            connections_opened = transport.connections_opened,
            frames = transport.frames_received,
            dropped = transport.frames_dropped,
            detections = dispatch.detections,
            heartbeats = dispatch.heartbeats,
            decoded = transform.decoded,
            decode_errors = transform.decode_errors,
            published = publisher.published,
            publish_failures = publisher.publish_failures,
            lost = publisher.lost,
            detections_per_s,
            published_per_s,
            "{message}"
        );
    }
}

/// Logs the counters every `REPORT_INTERVAL` until shutdown, with the rates over the last
/// interval (compare them with the ~500 per second the simulator sends).
pub fn run(stats: &PipelineStats, shutdown: &AtomicBool) {
    let mut previous_detections = 0;
    let mut previous_published = 0;
    let mut next_report = Instant::now() + REPORT_INTERVAL;

    while !shutdown.load(Ordering::Relaxed) {
        let now = Instant::now();
        if now < next_report {
            thread::sleep((next_report - now).min(SHUTDOWN_POLL));
            continue;
        }
        next_report += REPORT_INTERVAL;

        let detections = stats.dispatch.snapshot().detections;
        let published = stats.publisher.snapshot().published;
        stats.log(
            "counters",
            per_second(detections, previous_detections),
            per_second(published, previous_published),
        );
        previous_detections = detections;
        previous_published = published;
    }
}

fn per_second(now: u64, before: u64) -> u64 {
    now.saturating_sub(before) / REPORT_INTERVAL.as_secs()
}
