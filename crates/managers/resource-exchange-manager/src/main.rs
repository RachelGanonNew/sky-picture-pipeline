mod config;
mod dispatcher;
mod pipeline;
mod reporter;
mod shutdown;

use std::sync::Arc;

use config::ResourceExchangeManagerConfig;
use pipeline::Pipeline;
use shutdown::{flag_set_on_shutdown_signal, wait_until_set};

fn main() -> anyhow::Result<()> {
    utilities::init_logging();

    let config = ResourceExchangeManagerConfig::from_env()?;
    let shutdown = flag_set_on_shutdown_signal()?;

    let pipeline = Pipeline::start(&config, Arc::clone(&shutdown))?;
    wait_until_set(&shutdown);
    pipeline.stop();
    Ok(())
}
