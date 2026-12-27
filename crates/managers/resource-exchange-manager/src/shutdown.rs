use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use anyhow::Context;
use crossbeam_channel::{Receiver, bounded};
use tracing::{error, info};

use crate::config::SHUTDOWN_DEADLINE;

pub struct ShutdownSignal {
    requested: Arc<AtomicBool>,
    received: Receiver<()>,
}

impl ShutdownSignal {
    pub fn install() -> anyhow::Result<Self> {
        let requested = Arc::new(AtomicBool::new(false));
        let (sender, received) = bounded::<()>(1);

        let flag = Arc::clone(&requested);
        ctrlc::set_handler(move || {
            flag.store(true, Ordering::Relaxed);
            let _ = sender.try_send(());
        })
        .context("failed to install the signal handler")?;

        Ok(Self {
            requested,
            received,
        })
    }

    pub fn flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.requested)
    }

    pub fn wait(&self) {
        match self.received.recv() {
            Ok(()) => info!("shutdown requested"),
            Err(error) => error!(%error, "signal handler is gone, shutting down"),
        }
    }
}

pub fn exit_if_shutdown_takes_too_long() {
    let watchdog = thread::Builder::new()
        .name("shutdown-watchdog".to_owned())
        .spawn(|| {
            thread::sleep(SHUTDOWN_DEADLINE);
            error!(deadline = ?SHUTDOWN_DEADLINE, "shutdown took too long, exiting");
            process::exit(1);
        });
    if let Err(error) = watchdog {
        error!(%error, "failed to start the shutdown watchdog");
    }
}
