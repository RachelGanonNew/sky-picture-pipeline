mod config;
mod processor;
mod shutdown;

use config::SkyPictureManagerConfig;
use processor::TrackProcessor;
use shutdown::flag_set_on_shutdown_signal;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    utilities::init_logging();

    let config = SkyPictureManagerConfig::from_env()?;
    let shutdown = flag_set_on_shutdown_signal();

    if let Some(processor) = TrackProcessor::connect(&config, &shutdown).await {
        processor.process_until_shutdown(&shutdown).await;
    }
    Ok(())
}
