use std::time::Duration;

pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(10);
pub const POLL_INTERVAL: Duration = Duration::from_millis(200);
pub const READ_BUF_LEN: usize = 8 * 1024;

#[derive(Debug, Clone)]
pub struct ListenerConfig {
    pub listen_addr: String,
    pub idle_timeout: Duration,
}

impl ListenerConfig {
    pub fn new(listen_addr: impl Into<String>) -> Self {
        Self {
            listen_addr: listen_addr.into(),
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
        }
    }
}
