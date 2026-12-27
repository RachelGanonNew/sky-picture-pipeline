use std::fmt::Display;
use std::sync::atomic::AtomicBool;

use tracing::warn;

use crate::{Backoff, sleep_unless_shutdown};

/// Runs `attempt` until it succeeds, waiting longer after each failure.
/// Returns `None` only if shutdown is requested first. `action` is used in the log.
pub async fn retry_until_ok<T, E: Display>(
    action: &str,
    mut backoff: Backoff,
    shutdown: &AtomicBool,
    mut attempt: impl AsyncFnMut() -> Result<T, E>,
) -> Option<T> {
    loop {
        match attempt().await {
            Ok(value) => return Some(value),
            Err(error) => warn!(action, %error, "failed, retrying"),
        }
        if !sleep_unless_shutdown(backoff.next_delay(), shutdown).await {
            return None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn backoff() -> Backoff {
        Backoff::new(Duration::from_millis(1), Duration::from_millis(5))
    }

    #[tokio::test]
    async fn retries_until_it_works() {
        let mut attempts = 0;
        let result = retry_until_ok("test", backoff(), &AtomicBool::new(false), async || {
            attempts += 1;
            if attempts < 3 {
                Err("not yet")
            } else {
                Ok("connected")
            }
        })
        .await;
        assert_eq!(result, Some("connected"));
        assert_eq!(attempts, 3);
    }

    #[tokio::test]
    async fn gives_up_on_shutdown() {
        let result: Option<()> =
            retry_until_ok("test", backoff(), &AtomicBool::new(true), async || {
                Err("never works")
            })
            .await;
        assert_eq!(result, None);
    }
}
