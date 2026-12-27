//! Receives bytes from the sensors over TCP and cuts them into checked frames.
//! Knows the frame format, but not what is inside a payload.

mod config;
mod frame;
mod listener;
mod sensor_connection;
mod stats;

pub use config::{DEFAULT_IDLE_TIMEOUT, ListenerConfig};
pub use frame::{Frame, FrameDecoder, FrameError, MessageType};
pub use listener::SensorListener;
pub use sensor_connection::ReceivedFrame;
pub use stats::{TransportCounts, TransportStats};
