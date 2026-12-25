use std::io::{self, Read};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::Sender;
use thiserror::Error;
use tracing::{debug, error, info, warn};

use crate::frame::{Frame, FrameDecoder, FrameError};
use crate::stats::TransportStats;

/// A connection that sends no valid frame for this long is closed.
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(10);
/// How often blocked threads wake up to check the shutdown flag and the idle timer.
const POLL_INTERVAL: Duration = Duration::from_millis(200);
/// Size of the read buffer each connection reuses for every read.
const READ_BUF_LEN: usize = 8 * 1024;

/// A checked frame, plus the time its bytes were read from the socket.
#[derive(Debug)]
pub struct ReceivedFrame {
    pub frame: Frame,
    pub received_at_us: u64,
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub listen_addr: String,
    pub idle_timeout: Duration,
}

impl ServerConfig {
    pub fn new(listen_addr: impl Into<String>) -> Self {
        Self {
            listen_addr: listen_addr.into(),
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
        }
    }
}

/// Accepts sensor connections and sends every checked frame into `frames`.
///
/// One thread accepts connections and one thread serves each connection, so a slow or
/// broken client only ever blocks its own thread. `frames` is bounded: when it is full,
/// connection threads wait in `send` and stop reading, and TCP pushes back on the sensors.
pub struct TransportServer {
    local_addr: SocketAddr,
    stats: Arc<TransportStats>,
    acceptor: JoinHandle<()>,
}

impl TransportServer {
    /// Binds the listening socket and starts accepting. Returns once the socket is bound,
    /// so a bad address is reported here rather than in a background thread.
    pub fn start(
        config: ServerConfig,
        frames: Sender<ReceivedFrame>,
        shutdown: Arc<AtomicBool>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(&config.listen_addr)?;
        // Non-blocking, so the accept loop can notice a shutdown instead of waiting forever.
        listener.set_nonblocking(true)?;
        let local_addr = listener.local_addr()?;
        let stats = Arc::new(TransportStats::default());

        let acceptor = {
            let stats = Arc::clone(&stats);
            thread::Builder::new()
                .name("tcp-acceptor".to_owned())
                .spawn(move || accept_loop(&listener, &config, &frames, &shutdown, &stats))?
        };

        info!(%local_addr, "transport server listening");
        Ok(Self {
            local_addr,
            stats,
            acceptor,
        })
    }

    /// The address actually bound (useful when listening on port 0).
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn stats(&self) -> Arc<TransportStats> {
        Arc::clone(&self.stats)
    }

    /// Waits for the acceptor, which itself waits for every connection thread.
    /// Returns once shutdown was requested and all of them have finished.
    pub fn join(self) {
        if self.acceptor.join().is_err() {
            error!("the acceptor thread panicked");
        }
    }
}

fn accept_loop(
    listener: &TcpListener,
    config: &ServerConfig,
    frames: &Sender<ReceivedFrame>,
    shutdown: &Arc<AtomicBool>,
    stats: &Arc<TransportStats>,
) {
    let mut connections: Vec<JoinHandle<()>> = Vec::new();

    while !shutdown.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, peer)) => {
                match spawn_connection(stream, peer, config, frames, shutdown, stats) {
                    Ok(handle) => connections.push(handle),
                    Err(error) => warn!(%peer, %error, "could not start a connection thread"),
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(POLL_INTERVAL);
            }
            // E.g. too many open files: keep serving the existing connections and retry.
            Err(error) => {
                warn!(%error, "accept failed");
                thread::sleep(POLL_INTERVAL);
            }
        }
        join_finished(&mut connections);
    }

    debug!(
        open = connections.len(),
        "acceptor stopping, waiting for connections"
    );
    for handle in connections {
        join_connection(handle);
    }
    info!("transport server stopped");
}

/// Joins the threads of connections that already closed, so the list does not grow forever.
fn join_finished(connections: &mut Vec<JoinHandle<()>>) {
    let (finished, running) = std::mem::take(connections)
        .into_iter()
        .partition(JoinHandle::is_finished);
    *connections = running;
    for handle in finished {
        join_connection(handle);
    }
}

fn join_connection(handle: JoinHandle<()>) {
    if handle.join().is_err() {
        error!("a connection thread panicked");
    }
}

fn spawn_connection(
    stream: TcpStream,
    peer: SocketAddr,
    config: &ServerConfig,
    frames: &Sender<ReceivedFrame>,
    shutdown: &Arc<AtomicBool>,
    stats: &Arc<TransportStats>,
) -> io::Result<JoinHandle<()>> {
    // On Windows an accepted socket inherits non-blocking mode from the listener; on Linux
    // it does not. Set it explicitly so the read timeout below works the same everywhere.
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(POLL_INTERVAL))?;

    let connection = Connection {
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
    #[error("server shutting down")]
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

struct Connection {
    stream: TcpStream,
    peer: SocketAddr,
    idle_timeout: Duration,
    frames: Sender<ReceivedFrame>,
    shutdown: Arc<AtomicBool>,
    stats: Arc<TransportStats>,
}

impl Connection {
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
