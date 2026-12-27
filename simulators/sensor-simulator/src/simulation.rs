use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread::{self, JoinHandle};

use anyhow::Context;
use tracing::{error, info};

use crate::config::{SENSOR_COUNT, SimulatorConfig, TARGETS_PER_SENSOR};
use crate::sensor::Sensor;
use crate::streamer::stream_until_shutdown;

pub struct Simulation {
    sensors: Vec<JoinHandle<()>>,
}

impl Simulation {
    pub fn start(config: &SimulatorConfig, shutdown: &Arc<AtomicBool>) -> anyhow::Result<Self> {
        info!(
            ?config,
            sensors = SENSOR_COUNT,
            targets_per_sensor = TARGETS_PER_SENSOR,
            "starting simulator"
        );
        let sensors = (1..=SENSOR_COUNT)
            .map(|sensor_id| {
                spawn_sensor(sensor_id, config.rem_address.clone(), Arc::clone(shutdown))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(Self { sensors })
    }

    pub fn wait_until_stopped(self) {
        for sensor in self.sensors {
            if sensor.join().is_err() {
                error!("a sensor thread panicked");
            }
        }
        info!("simulator stopped");
    }
}

fn spawn_sensor(
    sensor_id: u16,
    address: String,
    shutdown: Arc<AtomicBool>,
) -> anyhow::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name(format!("sensor-{sensor_id}"))
        .spawn(move || {
            let mut sensor = Sensor::new(sensor_id, TARGETS_PER_SENSOR);
            stream_until_shutdown(&mut sensor, &address, &shutdown);
        })
        .with_context(|| format!("failed to spawn the thread for sensor {sensor_id}"))
}
