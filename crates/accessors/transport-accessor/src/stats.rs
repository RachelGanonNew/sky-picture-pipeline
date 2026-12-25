use std::sync::atomic::{AtomicU64, Ordering};

/// Counters updated by the connection threads and read by whoever reports them (the REM).
///
/// Each counter is independent, so `Relaxed` is enough: we only need every increment
/// to be counted, not to be ordered against other memory.
#[derive(Debug, Default)]
pub struct TransportStats {
    connections_opened: AtomicU64,
    connections_active: AtomicU64,
    frames_received: AtomicU64,
    frames_dropped: AtomicU64,
}

/// A copy of the counters at one moment, for logging.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransportCounts {
    /// Connections accepted since start.
    pub connections_opened: u64,
    /// Connections open right now.
    pub connections_active: u64,
    /// Frames with a good CRC and a known type, passed on.
    pub frames_received: u64,
    /// Frames dropped because of a bad CRC or an unknown type.
    pub frames_dropped: u64,
}

impl TransportStats {
    pub fn snapshot(&self) -> TransportCounts {
        TransportCounts {
            connections_opened: self.connections_opened.load(Ordering::Relaxed),
            connections_active: self.connections_active.load(Ordering::Relaxed),
            frames_received: self.frames_received.load(Ordering::Relaxed),
            frames_dropped: self.frames_dropped.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn connection_opened(&self) {
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        self.connections_active.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn connection_closed(&self) {
        self.connections_active.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn frame_received(&self) {
        self.frames_received.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn frame_dropped(&self) {
        self.frames_dropped.fetch_add(1, Ordering::Relaxed);
    }
}
