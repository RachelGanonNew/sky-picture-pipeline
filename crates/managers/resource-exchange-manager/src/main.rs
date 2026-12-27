mod config;
mod dispatcher;
mod pipeline;
mod reporter;
mod shutdown;

use config::ResourceExchangeManagerConfig;
use pipeline::Pipeline;
use shutdown::ShutdownSignal;

fn main() -> anyhow::Result<()> {
    utilities::init_logging();

    let config = ResourceExchangeManagerConfig::from_env()?;
    let shutdown = ShutdownSignal::install()?;

    let pipeline = Pipeline::start(&config, shutdown.flag())?;
    shutdown.wait();
    pipeline.stop();
    Ok(())
}
