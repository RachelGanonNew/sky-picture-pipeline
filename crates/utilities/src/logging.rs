use tracing::level_filters::LevelFilter;
use tracing_subscriber::EnvFilter;

const DEFAULT_LOG_LEVEL: LevelFilter = LevelFilter::INFO;

pub fn init_logging() {
    let filter = EnvFilter::builder()
        .with_default_directive(DEFAULT_LOG_LEVEL.into())
        .from_env_lossy();
    tracing_subscriber::fmt().with_env_filter(filter).init();
}
