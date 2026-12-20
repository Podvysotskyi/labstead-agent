use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum DockerCommand {
    ListContainers {
        all: bool,
    },
    InspectContainer {
        container_id: String,
    },
    ContainerAction {
        container_id: String,
        op: ContainerAction,
    },
    CreateAndStartContainer(Box<ContainerCreateSpec>),
    RecreateContainer {
        container_id: String,
        #[serde(default)]
        spec: Option<Box<ContainerCreateSpec>>,
        pull_image: bool,
        #[serde(default)]
        auth: Option<RegistryAuth>,
    },
    UpdateContainer {
        container_id: String,
        #[serde(default)]
        restart_policy: Option<RestartPolicy>,
        #[serde(default)]
        memory_limit_bytes: Option<i64>,
        #[serde(default)]
        nano_cpus: Option<i64>,
    },
    StreamContainerStats {
        stream_id: String,
        container_id: String,
    },
    ContainerTop {
        container_id: String,
    },
    StreamContainerLogs {
        stream_id: String,
        container_id: String,
        tail: Option<u32>,
        follow: bool,
    },
    OpenContainerExec {
        stream_id: String,
        container_id: String,
        #[serde(default)]
        user: Option<String>,
        cmd: Vec<String>,
        cols: u16,
        rows: u16,
    },
    ListImages,
    PullImage {
        stream_id: String,
        image: String,
        #[serde(default)]
        auth: Option<RegistryAuth>,
    },
    RemoveImage {
        image_id: String,
        force: bool,
    },
    ListVolumes,
    CreateVolume {
        name: String,
    },
    RemoveVolume {
        name: String,
        force: bool,
    },
    ListNetworks,
    InspectNetwork {
        network_id: String,
    },
    CreateNetwork {
        name: String,
        driver: Option<String>,
        subnet: Option<String>,
        gateway: Option<String>,
        internal: bool,
        attachable: bool,
        labels: BTreeMap<String, String>,
    },
    ConnectContainerToNetwork {
        network_id: String,
        container_id: String,
        aliases: Vec<String>,
    },
    DisconnectContainerFromNetwork {
        network_id: String,
        container_id: String,
        force: bool,
    },
    RemoveNetwork {
        network_id: String,
    },
    SystemDf,
    Prune {
        containers: bool,
        images: bool,
        volumes: bool,
        networks: bool,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContainerAction {
    Start,
    Stop,
    Restart,
    Pause,
    Unpause,
    Kill,
    Remove {
        force: bool,
        #[serde(default)]
        remove_volumes: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContainerCreateSpec {
    pub name: String,
    pub image: String,
    #[serde(default)]
    pub pull_image: bool,
    #[serde(default)]
    pub auth: Option<RegistryAuth>,
    #[serde(default)]
    pub cmd: Option<Vec<String>>,
    #[serde(default)]
    pub entrypoint: Option<Vec<String>>,
    #[serde(default)]
    pub env: Vec<String>,
    #[serde(default)]
    pub ports: Vec<PortBinding>,
    #[serde(default)]
    pub mounts: Vec<VolumeMount>,
    #[serde(default)]
    pub networks: Vec<String>,
    #[serde(default)]
    pub devices: Vec<String>,
    #[serde(default)]
    pub restart_policy: RestartPolicy,
    #[serde(default)]
    pub memory_limit_bytes: Option<i64>,
    #[serde(default)]
    pub nano_cpus: Option<i64>,
    #[serde(default)]
    pub privileged: bool,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PortBinding {
    pub host_ip: Option<String>,
    pub host_port: u16,
    pub container_port: u16,
    /// `"tcp"` or `"udp"`
    pub protocol: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VolumeMount {
    /// Named volume name or host bind path
    pub source: String,
    /// Container mount target path
    pub target: String,
    #[serde(default)]
    pub read_only: bool,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum RestartPolicy {
    No,
    Always,
    #[default]
    UnlessStopped,
    OnFailure,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContainerStatsSample {
    pub container_id: String,
    pub cpu_percent: f32,
    pub memory_used_bytes: u64,
    pub memory_limit_bytes: u64,
    pub net_rx_bytes: u64,
    pub net_tx_bytes: u64,
    pub block_read_bytes: u64,
    pub block_write_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContainerTopResult {
    pub titles: Vec<String>,
    pub processes: Vec<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContainerInfo {
    pub id: String,
    pub names: Vec<String>,
    pub image: String,
    pub state: String,
    pub status: String,
    pub created: i64,
    pub ports: Vec<String>,
    pub labels: BTreeMap<String, String>,
    pub managed_by_paas: bool,
    #[serde(default)]
    pub resource_type: Option<String>,
    #[serde(default)]
    pub compose_project: Option<String>,
    #[serde(default)]
    pub compose_service: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ImageInfo {
    pub id: String,
    pub repo_tags: Vec<String>,
    pub size_bytes: i64,
    pub created: i64,
    #[serde(default)]
    pub in_use: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VolumeInfo {
    pub name: String,
    pub driver: String,
    pub mountpoint: String,
    #[serde(default)]
    pub in_use: bool,
    #[serde(default)]
    pub attached_containers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NetworkInfo {
    pub id: String,
    pub name: String,
    pub driver: String,
    pub scope: String,
    pub subnet: Option<String>,
    pub gateway: Option<String>,
    pub internal: bool,
    pub attachable: bool,
    pub managed_by_paas: bool,
    pub system_network: bool,
    pub containers: Vec<NetworkContainerRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegistryAuth {
    pub server_address: String,
    pub username: String,
    pub password: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NetworkContainerRef {
    pub id: String,
    pub name: String,
    pub ipv4_address: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContainerNetworkEndpoint {
    pub name: String,
    pub network_id: String,
    pub ipv4_address: Option<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContainerInspectDetail {
    pub id: String,
    pub name: String,
    pub image: String,
    pub state: String,
    pub status: String,
    pub created: String,
    pub managed_by_paas: bool,
    #[serde(default)]
    pub resource_type: Option<String>,
    #[serde(default)]
    pub compose_project: Option<String>,
    #[serde(default)]
    pub compose_service: Option<String>,
    pub spec: ContainerCreateSpec,
    #[serde(default)]
    pub networks: Vec<ContainerNetworkEndpoint>,
    pub raw: serde_json::Value,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SystemDfInfo {
    pub containers_count: u64,
    pub containers_size_bytes: u64,
    pub containers_reclaimable_bytes: u64,
    pub images_count: u64,
    pub images_size_bytes: u64,
    pub images_reclaimable_bytes: u64,
    pub volumes_count: u64,
    pub volumes_size_bytes: u64,
    pub volumes_reclaimable_bytes: u64,
    pub build_cache_size_bytes: u64,
    pub build_cache_reclaimable_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PruneResult {
    pub containers_deleted: u64,
    pub images_deleted: u64,
    pub volumes_deleted: u64,
    pub networks_deleted: u64,
    pub space_reclaimed_bytes: u64,
}

/// Returns `true` when the container belongs to the protected Control Plane stack (`ADR-0007`).
pub fn is_protected_control_plane(resource_type: Option<&str>) -> bool {
    matches!(resource_type, Some("control_plane"))
}

/// Returns `true` when the Docker network is built-in or managed as the Labstead ingress bridge.
pub fn is_protected_network_name(name: &str) -> bool {
    matches!(name, "bridge" | "host" | "none" | "paas-proxy")
}

/// Validates a Docker network name (`[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}`).
pub fn is_valid_docker_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 128 {
        return false;
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
}
