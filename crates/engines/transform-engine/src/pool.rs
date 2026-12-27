use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{self, JoinHandle};

use common::Track;
use crossbeam_channel::{Receiver, Sender};
use tracing::{debug, error, warn};

use crate::decode::decode_detection;

#[derive(Debug)]
pub struct RawDetection {
    pub payload: Vec<u8>,
    pub received_at_us: u64,
}

#[derive(Debug, Default)]
pub struct TransformStats {
    decoded: AtomicU64,
    decode_errors: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransformCounts {
    pub decoded: u64,
    pub decode_errors: u64,
}

impl TransformStats {
    pub fn snapshot(&self) -> TransformCounts {
        TransformCounts {
            decoded: self.decoded.load(Ordering::Relaxed),
            decode_errors: self.decode_errors.load(Ordering::Relaxed),
        }
    }
}

pub struct TransformEngine {
    workers: Vec<JoinHandle<()>>,
    stats: Arc<TransformStats>,
}

impl TransformEngine {
    pub fn start(
        worker_count: usize,
        input: Receiver<RawDetection>,
        output: Sender<Track>,
    ) -> io::Result<Self> {
        let stats = Arc::new(TransformStats::default());
        let workers = (0..worker_count.max(1))
            .map(|index| {
                let input = input.clone();
                let output = output.clone();
                let stats = Arc::clone(&stats);
                thread::Builder::new()
                    .name(format!("transform-{index}"))
                    .spawn(move || decode_detections(&input, &output, &stats))
            })
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self { workers, stats })
    }

    pub fn stats(&self) -> Arc<TransformStats> {
        Arc::clone(&self.stats)
    }

    pub fn join(self) {
        for worker in self.workers {
            if worker.join().is_err() {
                error!("a transform worker panicked");
            }
        }
    }
}

fn decode_detections(
    input: &Receiver<RawDetection>,
    output: &Sender<Track>,
    stats: &TransformStats,
) {
    for raw in input.iter() {
        match decode_detection(&raw.payload, raw.received_at_us) {
            Ok(track) => {
                if output.send(track).is_err() {
                    debug!("output closed, worker stopping");
                    return;
                }
                stats.decoded.fetch_add(1, Ordering::Relaxed);
            }
            Err(error) => {
                stats.decode_errors.fetch_add(1, Ordering::Relaxed);
                warn!(%error, "detection dropped");
            }
        }
    }
    debug!("input closed, worker stopping");
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BufMut;
    use crossbeam_channel::bounded;

    fn payload(target_id: u32) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.put_u16(1);
        payload.put_u32(target_id);
        payload.put_u64(1_000);
        payload.put_u32(target_id);
        for value in [1200.0, 45.0, 10.0, -30.0, 5.0] {
            payload.put_f32(value);
        }
        payload
    }

    fn raw(payload: Vec<u8>) -> RawDetection {
        RawDetection {
            payload,
            received_at_us: 2_000,
        }
    }

    #[test]
    fn decodes_everything_and_stops_when_input_closes() {
        let (input_sender, input) = bounded(100);
        let (output, tracks) = bounded(100);
        let engine = TransformEngine::start(4, input, output).unwrap();

        for target_id in 0..50 {
            input_sender.send(raw(payload(target_id))).unwrap();
        }
        drop(input_sender);
        engine.join();

        let mut target_ids: Vec<_> = tracks.iter().map(|track| track.target_id).collect();
        target_ids.sort_unstable();
        assert_eq!(target_ids, (0..50).collect::<Vec<_>>());
    }

    #[test]
    fn bad_payload_is_counted_and_skipped() {
        let (input_sender, input) = bounded(10);
        let (output, tracks) = bounded(10);
        let engine = TransformEngine::start(1, input, output).unwrap();
        let stats = engine.stats();

        input_sender.send(raw(vec![1, 2, 3])).unwrap();
        input_sender.send(raw(payload(7))).unwrap();
        drop(input_sender);
        engine.join();

        assert_eq!(tracks.iter().count(), 1);
        let counts = stats.snapshot();
        assert_eq!((counts.decoded, counts.decode_errors), (1, 1));
    }

    #[test]
    fn workers_stop_when_output_closes() {
        let (input_sender, input) = bounded(10);
        let (output, tracks) = bounded(10);
        let engine = TransformEngine::start(2, input, output).unwrap();
        drop(tracks);

        input_sender.send(raw(payload(1))).unwrap();
        input_sender.send(raw(payload(2))).unwrap();
        engine.join();
    }
}
