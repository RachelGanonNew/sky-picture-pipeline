use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_channel::{Receiver, Sender};
use tracing::info;
use transform_engine::RawDetection;
use transport_accessor::{MessageType, ReceivedFrame};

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

pub fn dispatch_frames(
    frames: &Receiver<ReceivedFrame>,
    detections: &Sender<RawDetection>,
    stats: &DispatchStats,
) {
    for received in frames {
        match received.frame.message_type {
            MessageType::Detection => {
                stats.detections.fetch_add(1, Ordering::Relaxed);
                let raw = RawDetection {
                    payload: received.frame.payload,
                    received_at_us: received.received_at_us,
                };
                if detections.send(raw).is_err() {
                    info!("transform engine stopped, dispatcher stopping");
                    return;
                }
            }
            MessageType::Heartbeat => {
                stats.heartbeats.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    info!("dispatcher stopped");
}
