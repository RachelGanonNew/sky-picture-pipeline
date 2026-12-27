//! Small technical helpers that know nothing about Tracks, sensors, NATS or Redis.

mod backoff;
#[cfg(feature = "async")]
mod retry;
#[cfg(feature = "async")]
mod shutdown;
mod time;

pub use backoff::Backoff;
#[cfg(feature = "async")]
pub use retry::retry_until_ok;
#[cfg(feature = "async")]
pub use shutdown::sleep_unless_shutdown;
pub use time::now_us;
