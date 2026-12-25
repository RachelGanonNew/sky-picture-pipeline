//! Receives bytes from the sensors over TCP and cuts them into checked frames.
//! Knows the frame format, but not what is inside a payload.

mod frame;
mod server;
mod stats;

pub use frame::{Frame, FrameDecoder, FrameError, MessageType};
pub use server::{DEFAULT_IDLE_TIMEOUT, ReceivedFrame, ServerConfig, TransportServer};
pub use stats::{TransportCounts, TransportStats};
