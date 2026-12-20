use clap::Parser;

#[derive(Debug, Clone, Parser)]
#[command(
    name = "labstead-agent",
    version,
    about = "Labstead server agent for Docker, host control, Traefik, and Cloudflare Tunnels"
)]
pub struct AgentConfig {
    /// Control plane WebSocket URL (e.g. wss://labstead.homelab.local/ws/agent)
    #[arg(long, env = "LABSTEAD_CONTROL_PLANE_URL")]
    pub control_plane_url: String,

    /// Server enrollment or authentication token issued by the control plane
    #[arg(long, env = "LABSTEAD_SERVER_TOKEN")]
    pub token: String,

    /// Optional display name override for this server
    #[arg(long, env = "LABSTEAD_SERVER_NAME")]
    pub server_name: Option<String>,

    /// Path to the local Docker Engine socket
    #[arg(long, env = "DOCKER_HOST", default_value = "/var/run/docker.sock")]
    pub docker_socket: String,

    /// Heartbeat interval in seconds
    #[arg(long, env = "LABSTEAD_HEARTBEAT_SECS", default_value_t = 10)]
    pub heartbeat_secs: u64,
}
