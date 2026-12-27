mod config;
mod connection;
mod message;
mod protocol;
mod sensor;
mod shutdown;
mod simulation;
mod streamer;
mod target;

use config::SimulatorConfig;
use shutdown::flag_set_on_shutdown_signal;
use simulation::Simulation;

fn main() -> anyhow::Result<()> {
    utilities::init_logging();

    let config = SimulatorConfig::from_env()?;
    let shutdown = flag_set_on_shutdown_signal()?;

    Simulation::start(&config, &shutdown)?.wait_until_stopped();
    Ok(())
}
