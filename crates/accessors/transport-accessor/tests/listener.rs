//! Runs the real listener on a loopback port and talks to it with plain TCP clients.

// A failed setup step should fail the test loudly; `allow-unwrap-in-tests` covers only
// `#[test]` functions, not the helpers in this file.
#![allow(clippy::unwrap_used)]

use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, bounded};
use transport_accessor::{ListenerConfig, MessageType, ReceivedFrame, SensorListener};

const WAIT: Duration = Duration::from_secs(3);

struct Running {
    listener: SensorListener,
    frames: Receiver<ReceivedFrame>,
    shutdown: Arc<AtomicBool>,
}

fn start(idle_timeout: Duration) -> Running {
    start_with_queue(idle_timeout, 64)
}

fn start_with_queue(idle_timeout: Duration, queue_len: usize) -> Running {
    let (sender, frames) = bounded(queue_len);
    let shutdown = Arc::new(AtomicBool::new(false));
    let mut config = ListenerConfig::new("127.0.0.1:0");
    config.idle_timeout = idle_timeout;
    let listener = SensorListener::start(config, sender, Arc::clone(&shutdown)).unwrap();
    Running {
        listener,
        frames,
        shutdown,
    }
}

fn connect(running: &Running) -> TcpStream {
    let stream = TcpStream::connect(running.listener.local_addr()).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream
}

fn frame_bytes(message_type: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0x53, 0x50, 1, message_type];
    bytes.extend(u32::try_from(payload.len()).unwrap().to_be_bytes());
    bytes.extend(payload);
    let crc = crc32fast::hash(&bytes);
    bytes.extend(crc.to_be_bytes());
    bytes
}

/// True once the listener has closed our connection (FIN or RST, depending on the OS).
fn is_closed_by_listener(stream: &mut TcpStream) -> bool {
    let mut buf = [0_u8; 16];
    match stream.read(&mut buf) {
        Ok(0) => true,
        Ok(_) => false,
        Err(error) => !matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
    }
}

#[test]
fn delivers_frames_with_their_receive_time() {
    let running = start(Duration::from_secs(10));
    let mut client = connect(&running);

    let before = utilities::now_us();
    client.write_all(&frame_bytes(1, b"detection")).unwrap();
    let received = running.frames.recv_timeout(WAIT).unwrap();

    assert_eq!(received.frame.message_type, MessageType::Detection);
    assert_eq!(received.frame.payload, b"detection");
    assert!(received.received_at_us >= before);
}

#[test]
fn bad_crc_drops_the_frame_but_keeps_the_connection() {
    let running = start(Duration::from_secs(10));
    let mut client = connect(&running);

    let mut damaged = frame_bytes(2, b"damaged");
    damaged[9] ^= 1;
    client.write_all(&damaged).unwrap();
    client.write_all(&frame_bytes(2, b"good")).unwrap();

    let received = running.frames.recv_timeout(WAIT).unwrap();
    assert_eq!(received.frame.payload, b"good");
    assert_eq!(running.listener.stats().snapshot().frames_dropped, 1);
}

#[test]
fn bad_magic_closes_only_that_client() {
    let running = start(Duration::from_secs(10));
    let mut bad = connect(&running);
    let mut good = connect(&running);

    bad.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();
    assert!(is_closed_by_listener(&mut bad));

    good.write_all(&frame_bytes(2, b"still here")).unwrap();
    let received = running.frames.recv_timeout(WAIT).unwrap();
    assert_eq!(received.frame.payload, b"still here");
}

#[test]
fn silent_client_is_closed() {
    let running = start(Duration::from_millis(300));
    let mut client = connect(&running);

    let start = Instant::now();
    assert!(is_closed_by_listener(&mut client));
    assert!(start.elapsed() >= Duration::from_millis(300));
}

#[test]
fn back_pressure_is_not_counted_as_silence() {
    let idle_timeout = Duration::from_millis(500);
    let running = start_with_queue(idle_timeout, 1);
    let mut client = connect(&running);

    // The second frame blocks the connection thread, because the queue holds only one.
    client.write_all(&frame_bytes(2, b"one")).unwrap();
    client.write_all(&frame_bytes(2, b"two")).unwrap();
    std::thread::sleep(idle_timeout * 2);
    for expected in [b"one", b"two"] {
        let received = running.frames.recv_timeout(WAIT).unwrap();
        assert_eq!(received.frame.payload, expected);
    }

    client.write_all(&frame_bytes(2, b"three")).unwrap();
    let received = running.frames.recv_timeout(WAIT).unwrap();
    assert_eq!(received.frame.payload, b"three");
}

#[test]
fn shutdown_stops_the_listener_and_its_connections() {
    let running = start(Duration::from_secs(10));
    let mut client = connect(&running);
    client.write_all(&frame_bytes(2, b"hello")).unwrap();
    running.frames.recv_timeout(WAIT).unwrap();

    let start = Instant::now();
    running.shutdown.store(true, Ordering::Relaxed);
    running.listener.join();

    assert!(start.elapsed() < Duration::from_secs(2));
    assert!(is_closed_by_listener(&mut client));
}
