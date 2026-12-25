use std::io::{self, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use crate::message::Message;
use crate::protocol;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// If the REM stops reading for this long we give up on the connection and reconnect.
/// Without it a blocked `write_all` would also block shutdown forever.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// A TCP connection to the REM plus a send buffer reused for every frame.
pub struct Connection {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Connection {
    pub fn connect(address: &str) -> io::Result<Self> {
        let stream = connect_any(address)?;
        // Frames are small and time-stamped: send them now instead of waiting to batch (Nagle).
        stream.set_nodelay(true)?;
        stream.set_write_timeout(Some(WRITE_TIMEOUT))?;
        Ok(Self {
            stream,
            buf: Vec::with_capacity(protocol::MAX_FRAME_LEN),
        })
    }

    /// Sends one frame. On error the stream may hold half a frame, so the caller must drop
    /// this `Connection` and reconnect rather than send again.
    pub fn send(&mut self, message: &Message) -> io::Result<()> {
        protocol::encode_into(message, &mut self.buf);
        self.stream.write_all(&self.buf)
    }
}

/// Resolves `address` (e.g. "resource-exchange-manager:7000") and tries each IP in turn.
/// DNS is resolved on every call, so a restarted container with a new IP is found again.
fn connect_any(address: &str) -> io::Result<TcpStream> {
    let mut last_error = None;
    for socket_addr in address.to_socket_addrs()? {
        match TcpStream::connect_timeout(&socket_addr, CONNECT_TIMEOUT) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("{address} resolved to no addresses"),
        )
    }))
}
