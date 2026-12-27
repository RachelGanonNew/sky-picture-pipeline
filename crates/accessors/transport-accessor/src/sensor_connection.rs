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

#[derive(Debug)]
pub struct ReceivedFrame {
    pub frame: Frame,
    pub received_at_us: u64,
}

pub fn spawn_sensor_connection(
    stream: TcpStream,
    peer: SocketAddr,
    config: &ListenerConfig,
    frames: &Sender<ReceivedFrame>,
    shutdown: &Arc<AtomicBool>,
    stats: &Arc<TransportStats>,
) -> io::Result<JoinHandle<()>> {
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
        .spawn(move || connection.handle_until_closed())
}

#[derive(Debug, Error)]
enum CloseReason {
    #[error("closed by the sensor")]
    PeerClosed,
    #[error("no valid frame for {0:?}")]
    Idle(Duration),
    #[error("shutting down")]
    Shutdown,
    #[error("pipeline stopped")]
    PipelineClosed,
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
    fn handle_until_closed(mut self) {
        let peer = self.peer;
        self.stats.connection_opened();
        info!(%peer, "sensor connected");

        let reason = self.receive_frames();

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

    fn receive_frames(&mut self) -> CloseReason {
        let mut buf = [0_u8; READ_BUF_LEN];
        let mut decoder = FrameDecoder::new();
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
            decoder.push_bytes(&buf[..read]);
            loop {
                match decoder.next_frame() {
                    Ok(Some(frame)) => {
                        self.stats.frame_received();
                        let received = ReceivedFrame {
                            frame,
                            received_at_us,
                        };
                        if self.frames.send(received).is_err() {
                            return CloseReason::PipelineClosed;
                        }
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
