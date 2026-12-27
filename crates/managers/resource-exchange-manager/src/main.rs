//! Resource Exchange Manager: receives detections from the sensors, turns them into Tracks
//! and publishes them to NATS JetStream.
//!
//! It holds no business logic of its own. It wires the components together with threads
//! and bounded channels, reports counters, and shuts everything down in order:
//!
//! ```text
//! sensors ─TCP─► transport-accessor ─frames─► dispatcher ─detections─► transform-engine
//!                                                                          │ tracks
//!                                                     NATS ◄─ messaging-accessor
//! ```
//!
//! Every channel is bounded. When NATS is slow, the queues fill one after another until
//! the connection threads stop reading, and TCP pushes back on the sensors.

mod config;
mod dispatcher;
mod reporter;

use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use anyhow::Context;
use common::Track;
use crossbeam_channel::bounded;
use messaging_accessor::{MessagingConfig, TrackPublisher};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;
use transform_engine::{RawDetection, TransformEngine};
use transport_accessor::{ListenerConfig, ReceivedFrame, SensorListener};

use config::ResourceExchangeManagerConfig;
use dispatcher::DispatchStats;
use reporter::PipelineStats;

/// How this program is named in NATS.
const CLIENT_NAME: &str = "resource-exchange-manager";
/// Capacity of each queue between two stages: about two seconds of traffic at 500/s.
const QUEUE_LEN: usize = 1024;
/// The whole REM must have stopped this long after SIGTERM.
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(5);

fn main() -> anyhow::Result<()> {
    // Log level comes from RUST_LOG (e.g. RUST_LOG=debug), defaulting to info.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = ResourceExchangeManagerConfig::from_env()?;
    info!(?config, "starting resource exchange manager");

    let shutdown = Arc::new(AtomicBool::new(false));
    // The signal handler sets the flag for the threads and wakes `main` through this channel.
    let (signal_sender, signal) = bounded::<()>(1);
    {
        let shutdown = Arc::clone(&shutdown);
        ctrlc::set_handler(move || {
            shutdown.store(true, Ordering::Relaxed);
            // Full means a signal is already pending; that is fine.
            let _ = signal_sender.try_send(());
        })
        .context("failed to install the signal handler")?;
    }

    // Each channel end is moved into exactly one stage and `main` keeps none. That is
    // what makes shutdown work: when a stage stops, it drops its sender, and the next
    // stage's loop ends after it has taken everything still in the queue.
    let (frame_sender, frames) = bounded::<ReceivedFrame>(QUEUE_LEN);
    let (detection_sender, detections) = bounded::<RawDetection>(QUEUE_LEN);
    let (track_sender, tracks) = bounded::<Track>(QUEUE_LEN);

    // Started from the last stage to the first, so everything is ready before the first
    // sensor is accepted.
    let messaging = MessagingConfig::new(&config.nats_url, CLIENT_NAME);
    let publisher = TrackPublisher::start(messaging, tracks, Arc::clone(&shutdown))
        .context("failed to start the publisher")?;
    let engine = TransformEngine::start(config.workers, detections, track_sender)
        .context("failed to start the transform engine")?;
    let dispatch_stats = Arc::new(DispatchStats::default());
    let dispatcher = {
        let stats = Arc::clone(&dispatch_stats);
        spawn("dispatcher", move || {
            dispatcher::run(&frames, &detection_sender, &stats);
        })?
    };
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
    let reporter = {
        let stats = stats.clone();
        let shutdown = Arc::clone(&shutdown);
        spawn("reporter", move || reporter::run(&stats, &shutdown))?
    };

    // Wait for SIGTERM / Ctrl-C. `Err` would mean the handler was dropped; stop then too.
    let _ = signal.recv();
    info!("shutdown requested");
    start_shutdown_watchdog();

    // Upstream first: each stage stops after the one feeding it, so queues drain in order.
    listener.join();
    join("dispatcher", dispatcher);
    engine.join();
    publisher.join();
    join("reporter", reporter);

    stats.log("final counters", 0, 0);
    info!("resource exchange manager stopped");
    Ok(())
}

fn spawn(name: &str, body: impl FnOnce() + Send + 'static) -> anyhow::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name(name.to_owned())
        .spawn(body)
        .with_context(|| format!("failed to spawn the {name} thread"))
}

fn join(name: &str, handle: JoinHandle<()>) {
    if handle.join().is_err() {
        error!(thread = name, "thread panicked");
    }
}

/// A std `JoinHandle` cannot be joined with a timeout. Instead this thread ends the process
/// if the orderly shutdown takes longer than the deadline, so SIGTERM always wins in time.
fn start_shutdown_watchdog() {
    let started = thread::Builder::new()
        .name("shutdown-watchdog".to_owned())
        .spawn(|| {
            thread::sleep(SHUTDOWN_DEADLINE);
            error!(deadline = ?SHUTDOWN_DEADLINE, "shutdown took too long, exiting");
            process::exit(1);
        });
    if let Err(error) = started {
        error!(%error, "failed to start the shutdown watchdog");
    }
}
