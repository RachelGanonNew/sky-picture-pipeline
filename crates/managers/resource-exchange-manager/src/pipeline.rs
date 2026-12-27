use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread::{self, JoinHandle};

use anyhow::Context;
use common::Track;
use crossbeam_channel::bounded;
use messaging_accessor::{MessagingConfig, TrackPublisher};
use tracing::{error, info};
use transform_engine::{RawDetection, TransformEngine};
use transport_accessor::{ListenerConfig, ReceivedFrame, SensorListener};

use crate::config::{NATS_CLIENT_NAME, QUEUE_LEN, ResourceExchangeManagerConfig};
use crate::dispatcher::{DispatchStats, dispatch_frames};
use crate::reporter::{PipelineStats, report_until_shutdown};
use crate::shutdown::exit_if_shutdown_takes_too_long;

pub struct Pipeline {
    listener: SensorListener,
    dispatcher: JoinHandle<()>,
    engine: TransformEngine,
    publisher: TrackPublisher,
    reporter: JoinHandle<()>,
    stats: PipelineStats,
}

impl Pipeline {
    pub fn start(
        config: &ResourceExchangeManagerConfig,
        shutdown: Arc<AtomicBool>,
    ) -> anyhow::Result<Self> {
        info!(?config, "starting resource exchange manager");

        let (frame_sender, frames) = bounded::<ReceivedFrame>(QUEUE_LEN);
        let (detection_sender, detections) = bounded::<RawDetection>(QUEUE_LEN);
        let (track_sender, tracks) = bounded::<Track>(QUEUE_LEN);

        let messaging = MessagingConfig::new(&config.nats_url, NATS_CLIENT_NAME);
        let publisher = TrackPublisher::start(messaging, tracks, Arc::clone(&shutdown))
            .context("failed to start the publisher")?;

        let engine = TransformEngine::start(config.workers, detections, track_sender)
            .context("failed to start the transform engine")?;

        let dispatch_stats = Arc::new(DispatchStats::default());
        let dispatcher_stats = Arc::clone(&dispatch_stats);
        let dispatcher = spawn_thread("dispatcher", move || {
            dispatch_frames(&frames, &detection_sender, &dispatcher_stats);
        })?;

        let listener = SensorListener::start(
            ListenerConfig::new(&config.listen_addr),
            frame_sender,
            Arc::clone(&shutdown),
        )
        .with_context(|| format!("failed to listen on {}", config.listen_addr))?;

        let stats = PipelineStats {
            transport: listener.stats(),
            dispatch: dispatch_stats,
            transform: engine.stats(),
            publisher: publisher.stats(),
        };
        let reporter_stats = stats.clone();
        let reporter = spawn_thread("reporter", move || {
            report_until_shutdown(&reporter_stats, &shutdown);
        })?;

        Ok(Self {
            listener,
            dispatcher,
            engine,
            publisher,
            reporter,
            stats,
        })
    }

    pub fn stop(self) {
        exit_if_shutdown_takes_too_long();

        self.listener.join();
        join_thread("dispatcher", self.dispatcher);
        self.engine.join();
        self.publisher.join();
        join_thread("reporter", self.reporter);

        self.stats.log_counters("final counters", 0, 0);
        info!("resource exchange manager stopped");
    }
}

fn spawn_thread(
    name: &str,
    body: impl FnOnce() + Send + 'static,
) -> anyhow::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name(name.to_owned())
        .spawn(body)
        .with_context(|| format!("failed to spawn the {name} thread"))
}

fn join_thread(name: &str, handle: JoinHandle<()>) {
    if handle.join().is_err() {
        error!(thread = name, "thread panicked");
    }
}
