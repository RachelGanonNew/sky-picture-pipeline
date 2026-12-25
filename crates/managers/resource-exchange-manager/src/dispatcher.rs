use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_channel::{Receiver, Sender};
use tracing::info;
use transform_engine::RawDetection;
use transport_accessor::{MessageType, ReceivedFrame};

/// What the dispatcher has seen, by message type.
#[derive(Debug, Default)]
pub struct DispatchStats {
    detections: AtomicU64,
    heartbeats: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DispatchCounts {
    pub detections: u64,
    pub heartbeats: u64,
}

impl DispatchStats {
    pub fn snapshot(&self) -> DispatchCounts {
        DispatchCounts {
            detections: self.detections.load(Ordering::Relaxed),
            heartbeats: self.heartbeats.load(Ordering::Relaxed),
        }
    }
}

/// Routes each frame by type: Detections go to the transform engine, Heartbeats are only
/// counted. Runs until every sender of `frames` is dropped (the transport server has
/// stopped), so nothing already received is lost, or until the engine has stopped.
///
/// This is the manager's job: the transport accessor does not know about the engine,
/// and the engine does not know about frames.
pub fn run(
    frames: &Receiver<ReceivedFrame>,
    detections: &Sender<RawDetection>,
    stats: &DispatchStats,
) {
    for received in frames {
        match received.frame.message_type {
            MessageType::Detection => {
                stats.detections.fetch_add(1, Ordering::Relaxed);
                // The payload is moved out of the frame into the engine's input: no copy.
                let raw = RawDetection {
                    payload: received.frame.payload,
                    received_at_us: received.received_at_us,
                };
                if detections.send(raw).is_err() {
                    info!("transform engine stopped, dispatcher stopping");
                    return;
                }
            }
            // A heartbeat only proves the sensor is alive, and the transport accessor
            // already used it for that (the idle timeout). Nothing is published for it.
            MessageType::Heartbeat => {
                stats.heartbeats.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    info!("dispatcher stopped");
}
