mod client;
mod config;
mod docker;
mod host;
mod protocol;
mod telemetry;

use crate::protocol::PROTOCOL_VERSION;
use clap::Parser;
use tracing_subscriber::EnvFilter;

use crate::config::AgentConfig;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let cfg = AgentConfig::parse();

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        protocol_version = PROTOCOL_VERSION,
        control_plane_url = %cfg.control_plane_url,
        docker_socket = %cfg.docker_socket,
        "labstead-agent starting"
    );

    client::run(cfg).await;
    tracing::info!("labstead-agent stopped");

    Ok(())
}
