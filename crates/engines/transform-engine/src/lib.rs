//! Turns the bytes of a Detection payload into a `Track`, on a pool of worker threads.
//! Knows nothing about TCP or NATS.

mod decode;
mod pool;

pub use decode::{DecodeError, decode};
pub use pool::{RawDetection, TransformCounts, TransformEngine, TransformStats};
