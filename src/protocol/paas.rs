use serde::{Deserialize, Serialize};

use super::docker::RegistryAuth;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum PaasCommand {
    EnsureTraefik(TraefikConfig),
    EnsureCloudflared(CloudflaredConfig),
    DeployComposeStack(Box<DeployComposeSpec>),
    DeploySite(Box<DeploySiteSpec>),
    RollbackSite(Box<RollbackSiteSpec>),
    SiteWorkerAction {
        site_id: String,
        site_slug: String,
        worker_name: String,
        op: SiteWorkerOp,
    },
    SetSitePaused {
        site_id: String,
        site_slug: String,
        paused: bool,
    },
    StopResource {
        resource_id: String,
        remove_volumes: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TraefikConfig {
    pub enabled: bool,
    pub network_name: String,
    pub http_port: u16,
    pub https_port: u16,
    pub acme_email: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CloudflaredConfig {
    pub enabled: bool,
    pub tunnel_token: Option<String>,
    pub network_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegistryPushTarget {
    pub image_ref: String,
    pub auth: RegistryAuth,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DeployComposeSpec {
    pub deployment_id: String,
    pub stream_id: String,
    pub stack_id: String,
    pub project_name: String,
    pub compose_yaml: String,
    pub env: Vec<EnvEntry>,
    pub domains: Vec<DomainRoute>,
    #[serde(default)]
    pub networks: Vec<NetworkAttachment>,
    #[serde(default)]
    pub registries: Vec<RegistryAuth>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SiteFramework {
    LaravelPhp,
    LaravelRust,
    Nextjs,
    Vite,
    Static,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SiteRuntimeConfig {
    #[serde(default)]
    pub php_version: Option<String>,
    #[serde(default)]
    pub php_extensions: Vec<String>,
    #[serde(default)]
    pub node_version: Option<String>,
    #[serde(default)]
    pub package_manager: Option<String>,
    #[serde(default)]
    pub public_dir: Option<String>,
    #[serde(default)]
    pub build_command: Option<String>,
    #[serde(default)]
    pub output_dir: Option<String>,
    #[serde(default)]
    pub spa_fallback: bool,
    #[serde(default)]
    pub rust_binary: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SiteServiceKind {
    Postgresql,
    Mysql,
    Mariadb,
    Sqlite,
    Redis,
    Rabbitmq,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SiteServiceSpec {
    pub kind: SiteServiceKind,
    pub version: String,
    #[serde(default)]
    pub database_name: Option<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub extra_env: Vec<EnvEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SiteWorkerSpec {
    pub name: String,
    pub command: Vec<String>,
    #[serde(default = "default_worker_replicas")]
    pub replicas: u32,
    #[serde(default)]
    pub expose_port: Option<u16>,
}

fn default_worker_replicas() -> u32 {
    1
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SiteWorkerOp {
    Start,
    Stop,
    Restart,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DeploySiteSpec {
    pub deployment_id: String,
    pub stream_id: String,
    pub site_id: String,
    pub site_slug: String,
    pub framework: SiteFramework,
    #[serde(default)]
    pub runtime: SiteRuntimeConfig,
    pub repo_url: String,
    pub branch: String,
    #[serde(default = "default_root_dir")]
    pub root_directory: String,
    #[serde(default)]
    pub dockerfile_path: Option<String>,
    #[serde(default)]
    pub auth_token: Option<String>,
    pub internal_port: u16,
    #[serde(default)]
    pub healthcheck_path: Option<String>,
    #[serde(default)]
    pub deploy_hooks: Vec<String>,
    #[serde(default)]
    pub services: Vec<SiteServiceSpec>,
    #[serde(default)]
    pub workers: Vec<SiteWorkerSpec>,
    #[serde(default)]
    pub env: Vec<EnvEntry>,
    #[serde(default)]
    pub domains: Vec<DomainRoute>,
    #[serde(default)]
    pub networks: Vec<NetworkAttachment>,
    #[serde(default)]
    pub registries: Vec<RegistryAuth>,
    #[serde(default)]
    pub push_target: Option<RegistryPushTarget>,
}

fn default_root_dir() -> String {
    ".".into()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RollbackSiteSpec {
    pub deployment_id: String,
    pub stream_id: String,
    pub site_id: String,
    pub site_slug: String,
    pub image_ref: String,
    pub internal_port: u16,
    #[serde(default)]
    pub healthcheck_path: Option<String>,
    #[serde(default)]
    pub services: Vec<SiteServiceSpec>,
    #[serde(default)]
    pub workers: Vec<SiteWorkerSpec>,
    #[serde(default)]
    pub env: Vec<EnvEntry>,
    #[serde(default)]
    pub domains: Vec<DomainRoute>,
    #[serde(default)]
    pub networks: Vec<NetworkAttachment>,
    #[serde(default)]
    pub registries: Vec<RegistryAuth>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NetworkAttachment {
    pub name: String,
    pub driver: Option<String>,
    pub subnet: Option<String>,
    pub gateway: Option<String>,
    pub internal: bool,
    /// Empty attaches all services in the stack (or the Site's web/worker containers).
    #[serde(default)]
    pub target_services: Vec<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EnvEntry {
    pub key: String,
    pub value: String,
    pub is_build_arg: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DomainRoute {
    pub fqdn: String,
    pub target_service: Option<String>,
    pub target_port: u16,
    pub routing_mode: RoutingMode,
    pub tls_enabled: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RoutingMode {
    LocalTraefik,
    CloudflareTunnel,
}
