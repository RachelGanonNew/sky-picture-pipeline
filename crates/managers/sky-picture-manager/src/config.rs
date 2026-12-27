use std::time::Duration;

use anyhow::Context;
use utilities::env_or_default;

pub const NATS_CLIENT_NAME: &str = "sky-picture-manager";
pub const REPORT_INTERVAL: Duration = Duration::from_secs(5);
pub const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
pub const MAX_BACKOFF: Duration = Duration::from_secs(5);

const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";
const DEFAULT_REDIS_URL: &str = "redis://127.0.0.1:6379";

#[derive(Debug, Clone)]
pub struct SkyPictureManagerConfig {
    pub nats_url: String,
    pub redis_url: String,
}

impl SkyPictureManagerConfig {
    pub fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            nats_url: env_or_default("NATS_URL", DEFAULT_NATS_URL)
                .context("NATS_URL cannot be read")?,
            redis_url: env_or_default("REDIS_URL", DEFAULT_REDIS_URL)
                .context("REDIS_URL cannot be read")?,
        })
    }
}
