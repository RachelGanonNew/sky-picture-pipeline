//! Sky Picture Manager: keeps the live sky picture in Redis up to date from the Tracks
//! the REM publishes to NATS JetStream.
//!
//! ```text
//! NATS (TRACKS) ─► messaging-accessor ─► TrackProcessor ─► sky-picture-accessor ─► Redis
//! ```
//!
//! `main` only sets things up and connects; the work is in [`processor`].

mod config;
mod processor;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use messaging_accessor::{MessagingConfig, TrackConsumer};
use sky_picture_accessor::SkyPictureStore;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use config::SkyPictureManagerConfig;
use processor::TrackProcessor;

/// How this program is named in NATS. JetStream remembers its position under this name.
const CLIENT_NAME: &str = "sky-picture-manager";

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    // Log level comes from RUST_LOG (e.g. RUST_LOG=debug), defaulting to info.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = SkyPictureManagerConfig::from_env();
    info!(?config, "starting sky picture manager");

    let shutdown = Arc::new(AtomicBool::new(false));
    {
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            wait_for_signal().await;
            info!("shutdown requested");
            shutdown.store(true, Ordering::Relaxed);
        });
    }

    let Some(store) = SkyPictureStore::connect(&config.redis_url, &shutdown).await else {
        return Ok(());
    };
    let messaging = MessagingConfig::new(&config.nats_url, CLIENT_NAME);
    let Some(consumer) = TrackConsumer::start(messaging, &shutdown).await else {
        return Ok(());
    };

    TrackProcessor::new(consumer, store).run(&shutdown).await;
    info!("sky picture manager stopped");
    Ok(())
}

/// Returns on Ctrl-C, or on SIGTERM (what `docker stop` sends) where it exists.
async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = terminate.recv() => {}
                }
                return;
            }
            Err(error) => warn!(%error, "cannot listen for SIGTERM, only Ctrl-C will stop"),
        }
    }
    if let Err(error) = tokio::signal::ctrl_c().await {
        warn!(%error, "cannot listen for Ctrl-C");
        std::future::pending::<()>().await;
    }
}
