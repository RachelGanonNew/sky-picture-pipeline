use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Longest single sleep, so a shutdown request is noticed quickly.
const SHUTDOWN_POLL: Duration = Duration::from_millis(100);

/// Sleeps for `total`, waking early if `shutdown` is set.
/// Returns `false` if shutdown was requested before the time was up.
pub async fn sleep_unless_shutdown(total: Duration, shutdown: &AtomicBool) -> bool {
    let deadline = tokio::time::Instant::now() + total;
    loop {
        if shutdown.load(Ordering::Relaxed) {
            return false;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return true;
        }
        tokio::time::sleep((deadline - now).min(SHUTDOWN_POLL)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn returns_true_when_the_time_is_up() {
        let shutdown = AtomicBool::new(false);
        assert!(sleep_unless_shutdown(Duration::from_millis(10), &shutdown).await);
    }

    #[tokio::test]
    async fn returns_false_at_once_on_shutdown() {
        let shutdown = AtomicBool::new(true);
        let start = std::time::Instant::now();
        assert!(!sleep_unless_shutdown(Duration::from_secs(10), &shutdown).await);
        assert!(start.elapsed() < Duration::from_secs(1));
    }
}
