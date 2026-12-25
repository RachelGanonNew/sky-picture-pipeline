use std::env;

const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";
const DEFAULT_REDIS_URL: &str = "redis://127.0.0.1:6379";

#[derive(Debug, Clone)]
pub struct SkyPictureManagerConfig {
    pub nats_url: String,
    pub redis_url: String,
}

impl SkyPictureManagerConfig {
    pub fn from_env() -> Self {
        Self {
            nats_url: var_or("NATS_URL", DEFAULT_NATS_URL),
            redis_url: var_or("REDIS_URL", DEFAULT_REDIS_URL),
        }
    }
}

fn var_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}
