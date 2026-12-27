use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Context;
use tracing::info;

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
