use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crossbeam_channel::tick;
use tracing::{debug, info, warn};

use utilities::Backoff;

use crate::config::{
    HEARTBEAT_INTERVAL, INITIAL_BACKOFF, MAX_BACKOFF, MAX_LAG, REPORT_INTERVAL, SEND_INTERVAL,
    SHUTDOWN_POLL,
};
use crate::connection::Connection;
use crate::sensor::Sensor;

pub fn stream_until_shutdown(sensor: &mut Sensor, address: &str, shutdown: &AtomicBool) {
    let sensor_id = sensor.id();
    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);

    while !shutdown.load(Ordering::Relaxed) {
        match Connection::connect(address) {
            Ok(mut connection) => {
                info!(sensor_id, address, "connected");
                backoff.reset();
                match send_messages(sensor, &mut connection, shutdown) {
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

fn send_messages(
    sensor: &mut Sensor,
    connection: &mut Connection,
    shutdown: &AtomicBool,
) -> io::Result<()> {
    let start = Instant::now();
    let mut next_send = start;
    let mut last_update = start;
    let mut next_report = start + REPORT_INTERVAL;
    let mut sent_since_report: u32 = 0;
    let heartbeat_timer = tick(HEARTBEAT_INTERVAL);

    while !shutdown.load(Ordering::Relaxed) {
        let now = Instant::now();
        sensor.move_targets((now - last_update).as_secs_f32());
        last_update = now;

        if let Some(detection) = sensor.next_detection() {
            connection.send(&detection)?;
            sent_since_report += 1;
        }

        if heartbeat_timer.try_recv().is_ok() {
            connection.send(&sensor.heartbeat())?;
        }

        if now >= next_report {
            debug!(
                sensor_id = sensor.id(),
                detections = sent_since_report,
                "detections sent since the last report"
            );
            sent_since_report = 0;
            next_report = now + REPORT_INTERVAL;
        }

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
