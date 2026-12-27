use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use crossbeam_channel::Sender;
use tracing::{debug, error, info, warn};

use crate::config::{ListenerConfig, POLL_INTERVAL};
use crate::sensor_connection::{ReceivedFrame, spawn_connection};
use crate::stats::TransportStats;

/// Accepts sensor connections and sends every checked frame into `frames`.
///
/// One thread accepts connections and one thread serves each connection, so a slow or
/// broken client only ever blocks its own thread. `frames` is bounded: when it is full,
/// connection threads wait in `send` and stop reading, and TCP pushes back on the sensors.
pub struct SensorListener {
    local_addr: SocketAddr,
    stats: Arc<TransportStats>,
    acceptor: JoinHandle<()>,
}

impl SensorListener {
    /// Binds the listening socket and starts accepting. Returns once the socket is bound,
    /// so a bad address is reported here rather than in a background thread.
    pub fn start(
        config: ListenerConfig,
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

        info!(%local_addr, "listening for sensors");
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
    config: &ListenerConfig,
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
    info!("sensor listener stopped");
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
