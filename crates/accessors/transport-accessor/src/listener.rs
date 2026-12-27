use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use crossbeam_channel::Sender;
use tracing::{debug, error, info, warn};

use crate::config::{ListenerConfig, POLL_INTERVAL};
use crate::sensor_connection::{ReceivedFrame, spawn_sensor_connection};
use crate::stats::TransportStats;

pub struct SensorListener {
    local_addr: SocketAddr,
    stats: Arc<TransportStats>,
    acceptor: JoinHandle<()>,
}

impl SensorListener {
    pub fn start(
        config: ListenerConfig,
        frames: Sender<ReceivedFrame>,
        shutdown: Arc<AtomicBool>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(&config.listen_addr)?;
        listener.set_nonblocking(true)?;
        let local_addr = listener.local_addr()?;
        let stats = Arc::new(TransportStats::default());

        let acceptor = {
            let stats = Arc::clone(&stats);
            thread::Builder::new()
                .name("tcp-acceptor".to_owned())
                .spawn(move || accept_sensors(&listener, &config, &frames, &shutdown, &stats))?
        };

        info!(%local_addr, "listening for sensors");
        Ok(Self {
            local_addr,
            stats,
            acceptor,
        })
    }

    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn stats(&self) -> Arc<TransportStats> {
        Arc::clone(&self.stats)
    }

    pub fn join(self) {
        if self.acceptor.join().is_err() {
            error!("the acceptor thread panicked");
        }
    }
}

fn accept_sensors(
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
                match spawn_sensor_connection(stream, peer, config, frames, shutdown, stats) {
                    Ok(handle) => connections.push(handle),
                    Err(error) => warn!(%peer, %error, "could not start a connection thread"),
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(POLL_INTERVAL);
            }
            Err(error) => {
                warn!(%error, "accept failed");
                thread::sleep(POLL_INTERVAL);
            }
        }
        join_finished_connections(&mut connections);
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

fn join_finished_connections(connections: &mut Vec<JoinHandle<()>>) {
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
