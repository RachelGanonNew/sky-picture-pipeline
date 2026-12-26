use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crossbeam_channel::tick;
use tracing::{debug, info, warn};

use utilities::Backoff;

use crate::connection::Connection;
use crate::sensor::Sensor;

/// 10 ms between detections = 100 detections per second per sensor.
const SEND_INTERVAL: Duration = Duration::from_millis(10);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
/// If we fall this far behind schedule (e.g. the REM applied back-pressure), skip ahead
/// instead of sending a burst of stale detections to catch up.
const MAX_LAG: Duration = Duration::from_millis(100);
const REPORT_INTERVAL: Duration = Duration::from_secs(5);

const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);
/// Longest single sleep while waiting to reconnect, so a shutdown is noticed quickly.
const SHUTDOWN_POLL: Duration = Duration::from_millis(100);

/// Runs one sensor until `shutdown` is set: connects, streams, and reconnects with
/// exponential backoff whenever the connection fails.
pub fn run(sensor: &mut Sensor, address: &str, shutdown: &AtomicBool) {
    let sensor_id = sensor.id();
    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);

    while !shutdown.load(Ordering::Relaxed) {
        match Connection::connect(address) {
            Ok(mut connection) => {
                info!(sensor_id, address, "connected");
                backoff.reset();
                match stream(sensor, &mut connection, shutdown) {
                    Ok(()) => break,
                    Err(error) => warn!(sensor_id, %error, "connection lost"),
                }
            }
            Err(error) => warn!(sensor_id, address, %error, "connect failed"),
        }

        let delay = backoff.next_delay();
        info!(sensor_id, ?delay, "reconnecting");
        sleep_unless_shutdown(delay, shutdown);
    }

    info!(sensor_id, "sensor stopped");
}

/// Sends detections at a fixed rate plus a heartbeat every second.
/// Returns `Ok` when shutdown is requested and `Err` when the connection fails.
fn stream(
    sensor: &mut Sensor,
    connection: &mut Connection,
    shutdown: &AtomicBool,
) -> io::Result<()> {
    let start = Instant::now();
    let mut next_send = start;
    let mut last_update = start;
    let mut next_report = start + REPORT_INTERVAL;
    let mut sent_since_report: u32 = 0;
    // A timer that puts a message in this channel every second, by itself.
    let heartbeat_timer = tick(HEARTBEAT_INTERVAL);

    while !shutdown.load(Ordering::Relaxed) {
        let now = Instant::now();
        // Move targets by the real elapsed time, so a stall does not distort their motion.
        sensor.update((now - last_update).as_secs_f32());
        last_update = now;

        // A sensor that sees nothing sends only heartbeats.
        if let Some(detection) = sensor.next_detection() {
            connection.send(&detection)?;
            sent_since_report += 1;
        }

        // Does not wait: only asks whether the timer has fired since the last round.
        if heartbeat_timer.try_recv().is_ok() {
            connection.send(&sensor.heartbeat())?;
        }

        if now >= next_report {
            debug!(
                sensor_id = sensor.id(),
                detections = sent_since_report,
                "sent in the last 5 s"
            );
            sent_since_report = 0;
            next_report = now + REPORT_INTERVAL;
        }

        // Fixed-rate schedule: add the interval to the planned time, not to "now", so
        // small sleep inaccuracies do not add up over time.
        next_send += SEND_INTERVAL;
        let now = Instant::now();
        if now > next_send + MAX_LAG {
            debug!(sensor_id = sensor.id(), lag = ?(now - next_send), "behind schedule, skipping ahead");
            next_send = now;
        }
        thread::sleep(next_send.saturating_duration_since(now));
    }
    Ok(())
}

/// Sleeps for `total`, waking early if shutdown is requested.
fn sleep_unless_shutdown(total: Duration, shutdown: &AtomicBool) {
    let deadline = Instant::now() + total;
    while !shutdown.load(Ordering::Relaxed) {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        thread::sleep(left.min(SHUTDOWN_POLL));
    }
}
