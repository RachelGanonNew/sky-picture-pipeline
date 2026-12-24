//! Sensor simulator: one thread per sensor, each streaming binary frames to the REM over TCP.

mod backoff;
mod message;
mod protocol;
mod runner;
mod sender;
mod sensor;
mod target;

use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use anyhow::Context;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use sensor::Sensor;

const SENSOR_COUNT: u16 = 5;
const TARGETS_PER_SENSOR: u32 = 20;
const DEFAULT_REM_ADDR: &str = "127.0.0.1:7000";

fn main() -> anyhow::Result<()> {
    // Log level comes from RUST_LOG (e.g. RUST_LOG=debug), defaulting to info.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let address = env::var("REM_ADDR").unwrap_or_else(|_| DEFAULT_REM_ADDR.to_owned());

    // Set on Ctrl-C / SIGTERM; every sensor thread polls it and exits its loop.
    let shutdown = Arc::new(AtomicBool::new(false));
    {
        let shutdown = Arc::clone(&shutdown);
        ctrlc::set_handler(move || {
            info!("shutdown requested");
            shutdown.store(true, Ordering::Relaxed);
        })
        .context("failed to install the signal handler")?;
    }

    info!(%address, sensors = SENSOR_COUNT, targets_per_sensor = TARGETS_PER_SENSOR, "starting simulator");

    let handles = (1..=SENSOR_COUNT)
        .map(|sensor_id| spawn_sensor(sensor_id, address.clone(), Arc::clone(&shutdown)))
        .collect::<anyhow::Result<Vec<_>>>()?;

    for handle in handles {
        if handle.join().is_err() {
            error!("a sensor thread panicked");
        }
    }

    info!("simulator stopped");
    Ok(())
}

fn spawn_sensor(
    sensor_id: u16,
    address: String,
    shutdown: Arc<AtomicBool>,
) -> anyhow::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name(format!("sensor-{sensor_id}"))
        .spawn(move || {
            let mut sensor = Sensor::new(sensor_id, TARGETS_PER_SENSOR);
            runner::run(&mut sensor, &address, &shutdown);
        })
        .with_context(|| format!("failed to spawn the thread for sensor {sensor_id}"))
}
