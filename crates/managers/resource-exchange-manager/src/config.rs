use std::env::{self, VarError};
use std::num::NonZeroUsize;
use std::thread;
use std::time::Duration;

use anyhow::Context;
use utilities::env_or_default;

pub const NATS_CLIENT_NAME: &str = "resource-exchange-manager";
pub const QUEUE_LEN: usize = 1024;
pub const REPORT_INTERVAL: Duration = Duration::from_secs(5);
pub const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(5);
pub const SHUTDOWN_POLL: Duration = Duration::from_millis(100);

const DEFAULT_WORKERS: usize = 2;
const DEFAULT_LISTEN_ADDR: &str = "0.0.0.0:7000";
const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";

#[derive(Debug, Clone)]
pub struct ResourceExchangeManagerConfig {
    pub listen_addr: String,
    pub nats_url: String,
    pub workers: usize,
}

impl ResourceExchangeManagerConfig {
    pub fn from_env() -> anyhow::Result<Self> {
        let workers = match env::var("WORKERS") {
            Ok(value) => value
                .parse::<NonZeroUsize>()
                .with_context(|| format!("WORKERS must be a positive number, got {value:?}"))?
                .get(),
            Err(VarError::NotPresent) => {
                thread::available_parallelism().map_or(DEFAULT_WORKERS, NonZeroUsize::get)
            }
            Err(error) => return Err(error).context("WORKERS cannot be read"),
        };
        Ok(Self {
            listen_addr: env_or_default("LISTEN_ADDR", DEFAULT_LISTEN_ADDR)
                .context("LISTEN_ADDR cannot be read")?,
            nats_url: env_or_default("NATS_URL", DEFAULT_NATS_URL)
                .context("NATS_URL cannot be read")?,
            workers,
        })
    }
}
