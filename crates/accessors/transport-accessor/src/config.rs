use std::time::Duration;

/// A connection that sends no valid frame for this long is closed.
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(10);
/// How often blocked threads wake up to check the shutdown flag and the idle timer.
pub const POLL_INTERVAL: Duration = Duration::from_millis(200);
/// Size of the read buffer each connection reuses for every read.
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
