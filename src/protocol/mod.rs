// Mirrors the full Labstead wire protocol contract (docs/agent-protocol.md);
// some variants are only produced or consumed by labstead-panel.
#![allow(dead_code)]

pub mod docker;
pub mod host;
pub mod paas;
pub mod telemetry;

use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u32 = 1;

pub const ERROR_CODE_SERVER_OFFLINE: &str = "server_offline";
pub const ERROR_CODE_SERVER_DISCONNECTED: &str = "server_disconnected";
pub const ERROR_CODE_RPC_TIMEOUT: &str = "rpc_timeout";
pub const ERROR_CODE_PROTOCOL_MISMATCH: &str = "protocol_mismatch";
pub const ERROR_CODE_DOCKER_UNAVAILABLE: &str = "docker_unavailable";
pub const ERROR_CODE_NOT_FOUND: &str = "not_found";
pub const ERROR_CODE_CONFLICT: &str = "conflict";
pub const ERROR_CODE_INVALID_INPUT: &str = "invalid_input";
pub const ERROR_CODE_EXECUTION_FAILED: &str = "execution_failed";
pub const ERROR_CODE_INTERNAL_ERROR: &str = "internal_error";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentMessage {
    Hello {
        protocol_version: u32,
        agent_version: String,
        host: telemetry::HostInfo,
    },
    Heartbeat {
        metrics: telemetry::HostMetrics,
    },
    RpcResponse {
        request_id: String,
        result: RpcResult,
    },
    StreamChunk {
        stream_id: String,
        channel: StreamChannel,
        data: String,
    },
    StreamClosed {
        stream_id: String,
        exit_code: Option<i32>,
        error: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlMessage {
    Welcome {
        server_id: String,
        heartbeat_interval_secs: u64,
    },
    RpcRequest {
        request_id: String,
        command: Box<RpcCommand>,
    },
    StreamInput {
        stream_id: String,
        data: String,
    },
    StreamResize {
        stream_id: String,
        resize: host::TerminalResize,
    },
    StreamClose {
        stream_id: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "domain", content = "payload", rename_all = "snake_case")]
pub enum RpcCommand {
    Host(host::HostCommand),
    Docker(docker::DockerCommand),
    Paas(paas::PaasCommand),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RpcResult {
    Ok { payload: serde_json::Value },
    Err { code: String, message: String },
}

impl RpcResult {
    pub fn ok(payload: impl Serialize) -> Self {
        match serde_json::to_value(payload) {
            Ok(payload) => Self::Ok { payload },
            Err(error) => Self::err(
                ERROR_CODE_INTERNAL_ERROR,
                format!("failed to serialize rpc payload: {error}"),
            ),
        }
    }

    pub fn err(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Err {
            code: code.into(),
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StreamChannel {
    Stdout,
    Stderr,
    Pty,
    System,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_hello_roundtrip() {
        let msg = AgentMessage::Hello {
            protocol_version: PROTOCOL_VERSION,
            agent_version: "0.1.0".into(),
            host: telemetry::HostInfo {
                hostname: "homelab-01".into(),
                os_name: "Ubuntu 24.04".into(),
                kernel_version: "6.8.0".into(),
                arch: "x86_64".into(),
                cpu_cores: 8,
                total_memory_bytes: 32 * 1024 * 1024 * 1024,
                docker_version: Some("27.4.1".into()),
            },
        };

        let json = serde_json::to_string(&msg).expect("serialize hello");
        let decoded: AgentMessage = serde_json::from_str(&json).expect("deserialize hello");
        assert_eq!(msg, decoded);
    }

    #[test]
    fn control_rpc_roundtrip() {
        let msg = ControlMessage::RpcRequest {
            request_id: "req-1".into(),
            command: Box::new(RpcCommand::Docker(docker::DockerCommand::ListContainers { all: true })),
        };

        let json = serde_json::to_string(&msg).expect("serialize rpc");
        let decoded: ControlMessage = serde_json::from_str(&json).expect("deserialize rpc");
        assert_eq!(msg, decoded);
    }

    #[test]
    fn custom_network_and_app_attachment_roundtrip() {
        let mut labels = std::collections::BTreeMap::new();
        labels.insert("labstead.network.managed".into(), "true".into());

        let create_net = ControlMessage::RpcRequest {
            request_id: "req-net-1".into(),
            command: Box::new(RpcCommand::Docker(docker::DockerCommand::CreateNetwork {
                name: "homelab-internal".into(),
                driver: Some("bridge".into()),
                subnet: Some("172.30.0.0/24".into()),
                gateway: Some("172.30.0.1".into()),
                internal: true,
                attachable: true,
                labels,
            })),
        };
        let encoded_net = serde_json::to_string(&create_net).expect("serialize create network");
        let decoded_net: ControlMessage = serde_json::from_str(&encoded_net).expect("deserialize create network");
        assert_eq!(create_net, decoded_net);

        let deploy_compose = ControlMessage::RpcRequest {
            request_id: "req-deploy-1".into(),
            command: Box::new(RpcCommand::Paas(paas::PaasCommand::DeployComposeStack(Box::new(
                paas::DeployComposeSpec {
                    deployment_id: "dep-1".into(),
                    stream_id: "stream-1".into(),
                    stack_id: "app-1".into(),
                    project_name: "observability-stack".into(),
                    compose_yaml: "services:\n  prometheus:\n    image: prom/prometheus\n".into(),
                    env: vec![],
                    domains: vec![],
                    networks: vec![paas::NetworkAttachment {
                        name: "homelab-internal".into(),
                        driver: Some("bridge".into()),
                        subnet: Some("172.30.0.0/24".into()),
                        gateway: Some("172.30.0.1".into()),
                        internal: true,
                        target_services: vec!["prometheus".into()],
                        aliases: vec!["metrics.internal".into()],
                    }],
                    registries: vec![docker::RegistryAuth {
                        server_address: "registry.serglab.io".into(),
                        username: "labstead-agent".into(),
                        password: "ephemeral-secret".into(),
                    }],
                },
            )))),
        };
        let encoded_deploy = serde_json::to_string(&deploy_compose).expect("serialize deploy");
        let decoded_deploy: ControlMessage = serde_json::from_str(&encoded_deploy).expect("deserialize deploy");
        assert_eq!(deploy_compose, decoded_deploy);
    }

    #[test]
    fn isolated_site_deploy_workers_and_pause_roundtrip() {
        let deploy_site = ControlMessage::RpcRequest {
            request_id: "req-site-deploy-1".into(),
            command: Box::new(RpcCommand::Paas(paas::PaasCommand::DeploySite(Box::new(
                paas::DeploySiteSpec {
                    deployment_id: "sdep-1".into(),
                    stream_id: "stream-site-1".into(),
                    site_id: "site-1".into(),
                    site_slug: "acme-store".into(),
                    framework: paas::SiteFramework::LaravelPhp,
                    runtime: paas::SiteRuntimeConfig {
                        php_version: Some("8.4".into()),
                        php_extensions: vec!["pdo_pgsql".into(), "redis".into()],
                        node_version: Some("22".into()),
                        package_manager: Some("npm".into()),
                        public_dir: Some("public".into()),
                        build_command: Some("npm ci && npm run build".into()),
                        output_dir: None,
                        spa_fallback: false,
                        rust_binary: None,
                    },
                    repo_url: "https://github.com/serg/acme-store.git".into(),
                    branch: "main".into(),
                    root_directory: ".".into(),
                    dockerfile_path: None,
                    auth_token: Some("ghs_ephemeral".into()),
                    internal_port: 8080,
                    healthcheck_path: Some("/up".into()),
                    deploy_hooks: vec!["php artisan migrate --force".into(), "php artisan optimize".into()],
                    services: vec![
                        paas::SiteServiceSpec {
                            kind: paas::SiteServiceKind::Postgresql,
                            version: "17-alpine".into(),
                            database_name: Some("acme_store".into()),
                            username: Some("acme".into()),
                            password: Some("ephemeral-db-pass".into()),
                            extra_env: vec![],
                        },
                        paas::SiteServiceSpec {
                            kind: paas::SiteServiceKind::Redis,
                            version: "7-alpine".into(),
                            database_name: None,
                            username: None,
                            password: Some("ephemeral-redis-pass".into()),
                            extra_env: vec![],
                        },
                        paas::SiteServiceSpec {
                            kind: paas::SiteServiceKind::Rabbitmq,
                            version: "4-management-alpine".into(),
                            database_name: None,
                            username: Some("acme".into()),
                            password: Some("ephemeral-amqp-pass".into()),
                            extra_env: vec![],
                        },
                    ],
                    workers: vec![
                        paas::SiteWorkerSpec {
                            name: "queue".into(),
                            command: vec!["php".into(), "artisan".into(), "queue:work".into(), "--tries=3".into()],
                            replicas: 1,
                            expose_port: None,
                        },
                        paas::SiteWorkerSpec {
                            name: "schedule".into(),
                            command: vec!["php".into(), "artisan".into(), "schedule:work".into()],
                            replicas: 1,
                            expose_port: None,
                        },
                    ],
                    env: vec![paas::EnvEntry {
                        key: "APP_ENV".into(),
                        value: "production".into(),
                        is_build_arg: false,
                    }],
                    domains: vec![paas::DomainRoute {
                        fqdn: "shop.homelab.dev".into(),
                        target_service: Some("web".into()),
                        target_port: 8080,
                        routing_mode: paas::RoutingMode::CloudflareTunnel,
                        tls_enabled: true,
                    }],
                    networks: vec![],
                    registries: vec![],
                    push_target: Some(paas::RegistryPushTarget {
                        image_ref: "registry.serglab.io/sites/acme-store:sdep-1".into(),
                        auth: docker::RegistryAuth {
                            server_address: "registry.serglab.io".into(),
                            username: "labstead-agent".into(),
                            password: "ephemeral-zot-secret".into(),
                        },
                    }),
                },
            )))),
        };
        let encoded_site = serde_json::to_string(&deploy_site).expect("serialize deploy site");
        let decoded_site: ControlMessage = serde_json::from_str(&encoded_site).expect("deserialize deploy site");
        assert_eq!(deploy_site, decoded_site);

        let worker_cmd = ControlMessage::RpcRequest {
            request_id: "req-site-worker-1".into(),
            command: Box::new(RpcCommand::Paas(paas::PaasCommand::SiteWorkerAction {
                site_id: "site-1".into(),
                site_slug: "acme-store".into(),
                worker_name: "queue".into(),
                op: paas::SiteWorkerOp::Restart,
            })),
        };
        let encoded_worker = serde_json::to_string(&worker_cmd).expect("serialize worker action");
        let decoded_worker: ControlMessage = serde_json::from_str(&encoded_worker).expect("deserialize worker action");
        assert_eq!(worker_cmd, decoded_worker);

        let pause_cmd = ControlMessage::RpcRequest {
            request_id: "req-site-pause-1".into(),
            command: Box::new(RpcCommand::Paas(paas::PaasCommand::SetSitePaused {
                site_id: "site-1".into(),
                site_slug: "acme-store".into(),
                paused: true,
            })),
        };
        let encoded_pause = serde_json::to_string(&pause_cmd).expect("serialize pause site");
        let decoded_pause: ControlMessage = serde_json::from_str(&encoded_pause).expect("deserialize pause site");
        assert_eq!(pause_cmd, decoded_pause);
    }

    #[test]
    fn registry_pull_and_push_auth_roundtrip() {
        let pull = ControlMessage::RpcRequest {
            request_id: "req-pull-1".into(),
            command: Box::new(RpcCommand::Docker(docker::DockerCommand::PullImage {
                stream_id: "stream-pull-1".into(),
                image: "registry.serglab.io/apps/homelab-api:01jh92k".into(),
                auth: Some(docker::RegistryAuth {
                    server_address: "registry.serglab.io".into(),
                    username: "labstead-agent".into(),
                    password: "ephemeral-secret".into(),
                }),
            })),
        };

        let encoded = serde_json::to_string(&pull).expect("serialize pull with auth");
        let decoded: ControlMessage = serde_json::from_str(&encoded).expect("deserialize pull with auth");
        assert_eq!(pull, decoded);
    }

    #[test]
    fn portainer_create_recreate_and_update_container_roundtrip() {
        let create = ControlMessage::RpcRequest {
            request_id: "req-create-1".into(),
            command: Box::new(RpcCommand::Docker(docker::DockerCommand::CreateAndStartContainer(
                Box::new(docker::ContainerCreateSpec {
                    name: "jellyfin".into(),
                    image: "ghcr.io/jellyfin/jellyfin:10.10".into(),
                    pull_image: true,
                    auth: None,
                    cmd: None,
                    entrypoint: None,
                    env: vec!["TZ=America/Chicago".into()],
                    ports: vec![docker::PortBinding {
                        host_ip: Some("0.0.0.0".into()),
                        host_port: 8096,
                        container_port: 8096,
                        protocol: "tcp".into(),
                    }],
                    mounts: vec![docker::VolumeMount {
                        source: "jellyfin_config".into(),
                        target: "/config".into(),
                        read_only: false,
                    }],
                    networks: vec!["media-shared".into()],
                    devices: vec!["/dev/dri:/dev/dri".into()],
                    restart_policy: docker::RestartPolicy::UnlessStopped,
                    memory_limit_bytes: Some(4 * 1024 * 1024 * 1024),
                    nano_cpus: None,
                    privileged: false,
                    labels: std::collections::BTreeMap::new(),
                }),
            ))),
        };
        let encoded_create = serde_json::to_string(&create).expect("serialize create container");
        let decoded_create: ControlMessage =
            serde_json::from_str(&encoded_create).expect("deserialize create container");
        assert_eq!(create, decoded_create);

        let recreate = ControlMessage::RpcRequest {
            request_id: "req-recreate-1".into(),
            command: Box::new(RpcCommand::Docker(docker::DockerCommand::RecreateContainer {
                container_id: "e7712b10cc55".into(),
                spec: None,
                pull_image: true,
                auth: None,
            })),
        };
        let encoded_recreate = serde_json::to_string(&recreate).expect("serialize recreate container");
        let decoded_recreate: ControlMessage =
            serde_json::from_str(&encoded_recreate).expect("deserialize recreate container");
        assert_eq!(recreate, decoded_recreate);

        let update = ControlMessage::RpcRequest {
            request_id: "req-update-1".into(),
            command: Box::new(RpcCommand::Docker(docker::DockerCommand::UpdateContainer {
                container_id: "e7712b10cc55".into(),
                restart_policy: Some(docker::RestartPolicy::Always),
                memory_limit_bytes: Some(2 * 1024 * 1024 * 1024),
                nano_cpus: None,
            })),
        };
        let encoded_update = serde_json::to_string(&update).expect("serialize update container");
        let decoded_update: ControlMessage =
            serde_json::from_str(&encoded_update).expect("deserialize update container");
        assert_eq!(update, decoded_update);
    }

    #[test]
    fn host_commands_and_systemd_units_roundtrip() {
        let cmd = ControlMessage::RpcRequest {
            request_id: "req-systemd-1".into(),
            command: Box::new(RpcCommand::Host(host::HostCommand::SystemdAction {
                unit: "labstead-agent.service".into(),
                op: host::SystemdAction::Restart,
            })),
        };
        let encoded = serde_json::to_string(&cmd).expect("serialize systemd action");
        let decoded: ControlMessage = serde_json::from_str(&encoded).expect("deserialize systemd action");
        assert_eq!(cmd, decoded);

        let shell = ControlMessage::RpcRequest {
            request_id: "req-shell-1".into(),
            command: Box::new(RpcCommand::Host(host::HostCommand::OpenHostShell {
                stream_id: "term-1".into(),
                shell: Some("/bin/bash".into()),
                cols: 120,
                rows: 40,
            })),
        };
        let encoded_shell = serde_json::to_string(&shell).expect("serialize open shell");
        let decoded_shell: ControlMessage = serde_json::from_str(&encoded_shell).expect("deserialize open shell");
        assert_eq!(shell, decoded_shell);

        let units = vec![host::SystemdUnit {
            name: "docker.service".into(),
            load_state: "loaded".into(),
            active_state: "active".into(),
            sub_state: "running".into(),
            description: "Docker Application Container Engine".into(),
        }];
        let resp = AgentMessage::RpcResponse {
            request_id: "req-units-1".into(),
            result: RpcResult::ok(&units),
        };
        let encoded_resp = serde_json::to_string(&resp).expect("serialize systemd units");
        let decoded_resp: AgentMessage = serde_json::from_str(&encoded_resp).expect("deserialize systemd units");
        assert_eq!(resp, decoded_resp);
    }

    #[test]
    fn heartbeat_metrics_and_stream_frames_roundtrip() {
        let heartbeat = AgentMessage::Heartbeat {
            metrics: telemetry::HostMetrics {
                cpu_usage_percent: 23.5,
                load_avg_1m: 0.42,
                load_avg_5m: 0.35,
                load_avg_15m: 0.28,
                memory_used_bytes: 8 * 1024 * 1024 * 1024,
                memory_total_bytes: 32 * 1024 * 1024 * 1024,
                swap_used_bytes: 0,
                swap_total_bytes: 4 * 1024 * 1024 * 1024,
                uptime_secs: 86_400,
                disks: vec![telemetry::DiskMetrics {
                    mount_point: "/".into(),
                    filesystem: "ext4".into(),
                    used_bytes: 120 * 1024 * 1024 * 1024,
                    total_bytes: 500 * 1024 * 1024 * 1024,
                }],
                network: telemetry::NetworkMetrics {
                    rx_bytes: 1_048_576,
                    tx_bytes: 2_097_152,
                },
                containers: telemetry::ContainerSummary {
                    total: 12,
                    running: 10,
                    paused: 0,
                    stopped: 2,
                },
            },
        };
        let encoded_hb = serde_json::to_string(&heartbeat).expect("serialize heartbeat");
        let decoded_hb: AgentMessage = serde_json::from_str(&encoded_hb).expect("deserialize heartbeat");
        assert_eq!(heartbeat, decoded_hb);

        let chunk = AgentMessage::StreamChunk {
            stream_id: "stream-pty-1".into(),
            channel: StreamChannel::Pty,
            data: "root@pve-01:~# ".into(),
        };
        let encoded_chunk = serde_json::to_string(&chunk).expect("serialize stream chunk");
        let decoded_chunk: AgentMessage = serde_json::from_str(&encoded_chunk).expect("deserialize stream chunk");
        assert_eq!(chunk, decoded_chunk);

        let resize = ControlMessage::StreamResize {
            stream_id: "stream-pty-1".into(),
            resize: host::TerminalResize { cols: 140, rows: 42 },
        };
        let encoded_resize = serde_json::to_string(&resize).expect("serialize stream resize");
        let decoded_resize: ControlMessage = serde_json::from_str(&encoded_resize).expect("deserialize stream resize");
        assert_eq!(resize, decoded_resize);
    }

    #[test]
    fn systemd_unit_validator_rejects_shell_metacharacters() {
        assert!(host::is_valid_systemd_unit("docker.service"));
        assert!(host::is_valid_systemd_unit("labstead-agent.service"));
        assert!(host::is_valid_systemd_unit("wg-quick@wg0.service"));
        assert!(host::is_valid_systemd_unit("user@1000.service"));

        assert!(!host::is_valid_systemd_unit(""));
        assert!(!host::is_valid_systemd_unit("-rf"));
        assert!(!host::is_valid_systemd_unit("docker.service; rm -rf /"));
        assert!(!host::is_valid_systemd_unit("docker.service | cat"));
        assert!(!host::is_valid_systemd_unit("$(whoami).service"));
        assert!(!host::is_valid_systemd_unit("foo bar.service"));
        assert!(!host::is_valid_systemd_unit("../etc/passwd"));
    }

    #[test]
    fn docker_df_prune_and_inspect_detail_roundtrip() {
        let df = docker::SystemDfInfo {
            containers_count: 8,
            containers_size_bytes: 512_000_000,
            containers_reclaimable_bytes: 64_000_000,
            images_count: 14,
            images_size_bytes: 4_200_000_000,
            images_reclaimable_bytes: 900_000_000,
            volumes_count: 6,
            volumes_size_bytes: 1_800_000_000,
            volumes_reclaimable_bytes: 200_000_000,
            build_cache_size_bytes: 350_000_000,
            build_cache_reclaimable_bytes: 350_000_000,
        };
        let encoded_df = serde_json::to_string(&df).expect("serialize df");
        let decoded_df: docker::SystemDfInfo = serde_json::from_str(&encoded_df).expect("deserialize df");
        assert_eq!(df, decoded_df);

        let prune = docker::PruneResult {
            containers_deleted: 2,
            images_deleted: 3,
            volumes_deleted: 1,
            networks_deleted: 1,
            space_reclaimed_bytes: 1_234_567_890,
        };
        let encoded_prune = serde_json::to_string(&prune).expect("serialize prune");
        let decoded_prune: docker::PruneResult = serde_json::from_str(&encoded_prune).expect("deserialize prune");
        assert_eq!(prune, decoded_prune);

        assert!(docker::is_protected_control_plane(Some("control_plane")));
        assert!(!docker::is_protected_control_plane(Some("app")));
        assert!(!docker::is_protected_control_plane(None));
        assert!(docker::is_protected_network_name("paas-proxy"));
        assert!(docker::is_protected_network_name("bridge"));
        assert!(!docker::is_protected_network_name("homelab-internal"));
        assert!(docker::is_valid_docker_name("homelab-internal_01.net"));
        assert!(!docker::is_valid_docker_name("-bad"));
        assert!(!docker::is_valid_docker_name("has space"));
    }
}
