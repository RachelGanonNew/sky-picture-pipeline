//! Everything that can be tuned in this crate. The name and the subjects of the stream are
//! not here but in `stream.rs`: they are the contract between the REM and the SPM.

use std::time::Duration;

#[derive(Debug, Clone)]
pub struct MessagingConfig {
    pub url: String,
    pub client_name: String,
}

impl MessagingConfig {
    pub fn new(url: impl Into<String>, client_name: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            client_name: client_name.into(),
        }
    }
}

// --- Connecting and retrying ---

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
pub const INITIAL_BACKOFF: Duration = Duration::from_millis(200);
pub const MAX_BACKOFF: Duration = Duration::from_secs(5);

// --- The stream ---
// Used only when the stream is created; an existing stream keeps its settings.

/// Old Tracks are useless for a live picture; this keeps the stream from growing forever.
pub const STREAM_MAX_AGE: Duration = Duration::from_secs(60 * 60);
/// A message ID seen again within this window is a retry and is stored only once.
pub const DUPLICATE_WINDOW: Duration = Duration::from_secs(2 * 60);

// --- Publishing ---

pub const PUBLISH_ACK_TIMEOUT: Duration = Duration::from_secs(2);
pub const PUBLISH_BATCH: usize = 256;

// --- Consuming ---

pub const FETCH_BATCH: usize = 200;
pub const FETCH_WAIT: Duration = Duration::from_secs(1);
pub const CONSUMER_ACK_WAIT: Duration = Duration::from_secs(10);
pub const RETRY_DELAY: Duration = Duration::from_secs(1);
