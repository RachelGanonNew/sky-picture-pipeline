use std::io::{self, Read};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::Sender;
use thiserror::Error;
use tracing::{info, warn};

use crate::config::{ListenerConfig, POLL_INTERVAL, READ_BUF_LEN};
use crate::frame::{Frame, FrameDecoder, FrameError};
use crate::stats::TransportStats;

/// A checked frame, plus the time its bytes were read from the socket.
#[derive(Debug)]
pub struct ReceivedFrame {
    pub frame: Frame,
    pub received_at_us: u64,
}

/// Starts the thread that serves one sensor.
pub fn spawn_connection(
    stream: TcpStream,
    peer: SocketAddr,
    config: &ListenerConfig,
    frames: &Sender<ReceivedFrame>,
    shutdown: &Arc<AtomicBool>,
    stats: &Arc<TransportStats>,
) -> io::Result<JoinHandle<()>> {
    // On Windows an accepted socket inherits non-blocking mode from the listener; on Linux
    // it does not. Set it explicitly so the read timeout below works the same everywhere.
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(POLL_INTERVAL))?;

    let connection = SensorConnection {
        stream,
        peer,
        idle_timeout: config.idle_timeout,
        frames: frames.clone(),
        shutdown: Arc::clone(shutdown),
        stats: Arc::clone(stats),
    };
    thread::Builder::new()
        .name(format!("tcp-{peer}"))
        .spawn(move || connection.run())
}

/// Why a connection was closed; logged once when it ends.
#[derive(Debug, Error)]
enum CloseReason {
    #[error("closed by the sensor")]
    PeerClosed,
    #[error("no valid frame for {0:?}")]
    Idle(Duration),
    #[error("shutting down")]
    Shutdown,
    /// The receiver of `frames` is gone: the rest of the pipeline has stopped.
    #[error("pipeline stopped")]
    PipelineClosed,
    /// The stream is out of sync (e.g. bad magic), so we cannot find the next frame.
    #[error("protocol error: {0}")]
    Protocol(FrameError),
    #[error("read failed: {0}")]
    Io(io::Error),
}

struct SensorConnection {
    stream: TcpStream,
    peer: SocketAddr,
    idle_timeout: Duration,
    frames: Sender<ReceivedFrame>,
    shutdown: Arc<AtomicBool>,
    stats: Arc<TransportStats>,
}

impl SensorConnection {
    fn run(mut self) {
        let peer = self.peer;
        self.stats.connection_opened();
        info!(%peer, "sensor connected");

        let reason = self.serve();

        self.stats.connection_closed();
        match reason {
            CloseReason::PeerClosed | CloseReason::Shutdown | CloseReason::PipelineClosed => {
                info!(%peer, %reason, "connection closed");
            }
            CloseReason::Idle(_) | CloseReason::Protocol(_) | CloseReason::Io(_) => {
                warn!(%peer, %reason, "connection closed");
            }
        }
    }

    fn serve(&mut self) -> CloseReason {
        // Both are created once per connection and reused for every read.
        let mut buf = [0_u8; READ_BUF_LEN];
        let mut decoder = FrameDecoder::new();
        // Only a complete, valid frame counts as activity: a client trickling bytes that
        // never form a frame is treated as silent and closed.
        let mut last_frame_at = Instant::now();

        loop {
            if self.shutdown.load(Ordering::Relaxed) {
                return CloseReason::Shutdown;
            }
            if last_frame_at.elapsed() >= self.idle_timeout {
                return CloseReason::Idle(self.idle_timeout);
            }

            let read = match self.stream.read(&mut buf) {
                Ok(0) => return CloseReason::PeerClosed,
                Ok(read) => read,
                // The read timeout fired: nothing arrived, go round and check the timers.
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock
                            | io::ErrorKind::TimedOut
                            | io::ErrorKind::Interrupted
                    ) =>
                {
                    continue;
                }
                Err(error) => return CloseReason::Io(error),
            };

            let received_at_us = utilities::now_us();
            decoder.push(&buf[..read]);
            loop {
                match decoder.next_frame() {
                    Ok(Some(frame)) => {
                        self.stats.frame_received();
                        // Blocks while the pipeline is full: this is the back-pressure.
                        let received = ReceivedFrame {
                            frame,
                            received_at_us,
                        };
                        if self.frames.send(received).is_err() {
                            return CloseReason::PipelineClosed;
                        }
                        // Taken after `send`: the time we were blocked by a full pipeline
                        // is not silence of the sensor.
                        last_frame_at = Instant::now();
                    }
                    Ok(None) => break,
                    Err(error) if error.is_fatal() => return CloseReason::Protocol(error),
                    Err(error) => {
                        self.stats.frame_dropped();
                        warn!(peer = %self.peer, %error, "frame dropped");
                    }
                }
            }
        }
    }
}
