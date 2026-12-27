use std::io::{self, Write};
use std::net::{TcpStream, ToSocketAddrs};

use crate::config::{CONNECT_TIMEOUT, WRITE_TIMEOUT};
use crate::message::Message;
use crate::protocol;

pub struct Connection {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Connection {
    pub fn connect(address: &str) -> io::Result<Self> {
        let stream = connect_to_first_reachable(address)?;
        stream.set_nodelay(true)?;
        stream.set_write_timeout(Some(WRITE_TIMEOUT))?;
        Ok(Self {
            stream,
            buf: Vec::with_capacity(protocol::MAX_FRAME_LEN),
        })
    }

    pub fn send(&mut self, message: &Message) -> io::Result<()> {
        protocol::encode_frame_into(message, &mut self.buf);
        self.stream.write_all(&self.buf)
    }
}

fn connect_to_first_reachable(address: &str) -> io::Result<TcpStream> {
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
