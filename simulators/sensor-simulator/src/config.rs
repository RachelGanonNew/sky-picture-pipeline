use std::time::Duration;

use anyhow::Context;
use utilities::env_or_default;

pub const SENSOR_COUNT: u16 = 5;
pub const TARGETS_PER_SENSOR: u32 = 20;
pub const SEND_INTERVAL: Duration = Duration::from_millis(10);
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
pub const MAX_LAG: Duration = Duration::from_millis(100);
pub const REPORT_INTERVAL: Duration = Duration::from_secs(5);
pub const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
pub const MAX_BACKOFF: Duration = Duration::from_secs(5);
pub const SHUTDOWN_POLL: Duration = Duration::from_millis(100);
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

const DEFAULT_REM_ADDR: &str = "127.0.0.1:7000";

#[derive(Debug, Clone)]
pub struct SimulatorConfig {
    pub rem_address: String,
}

impl SimulatorConfig {
    pub fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            rem_address: env_or_default("REM_ADDR", DEFAULT_REM_ADDR)
                .context("REM_ADDR cannot be read")?,
        })
    }
}
