use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use anyhow::Context;
use tracing::{error, info};

use crate::config::{SHUTDOWN_DEADLINE, SHUTDOWN_POLL};

pub fn flag_set_on_shutdown_signal() -> anyhow::Result<Arc<AtomicBool>> {
    let requested = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&requested);
    ctrlc::set_handler(move || {
        info!("shutdown requested");
        flag.store(true, Ordering::Relaxed);
    })
    .context("failed to install the signal handler")?;
    Ok(requested)
}

pub fn wait_until_set(shutdown: &AtomicBool) {
    while !shutdown.load(Ordering::Relaxed) {
        thread::sleep(SHUTDOWN_POLL);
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
