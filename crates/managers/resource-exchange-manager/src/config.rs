use std::env;
use std::num::NonZeroUsize;
use std::thread;

use anyhow::Context;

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
            Err(_) => thread::available_parallelism().map_or(2, NonZeroUsize::get),
        };
        Ok(Self {
            listen_addr: var_or("LISTEN_ADDR", DEFAULT_LISTEN_ADDR),
            nats_url: var_or("NATS_URL", DEFAULT_NATS_URL),
            workers,
        })
    }
}

fn var_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}
