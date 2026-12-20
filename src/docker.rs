use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::protocol::docker::{
    ContainerAction, ContainerCreateSpec, ContainerInfo, ContainerInspectDetail, ContainerNetworkEndpoint,
    ContainerStatsSample, ContainerTopResult, DockerCommand, ImageInfo, NetworkContainerRef, NetworkInfo, PortBinding,
    PruneResult, RegistryAuth, RestartPolicy, SystemDfInfo, VolumeInfo, VolumeMount, is_protected_control_plane,
    is_protected_network_name, is_valid_docker_name,
};
use crate::protocol::host::TerminalResize;
use crate::protocol::{
    AgentMessage, ERROR_CODE_CONFLICT, ERROR_CODE_DOCKER_UNAVAILABLE, ERROR_CODE_EXECUTION_FAILED,
    ERROR_CODE_INTERNAL_ERROR, ERROR_CODE_INVALID_INPUT, ERROR_CODE_NOT_FOUND, RpcResult, StreamChannel,
};
use bollard::Docker;
use bollard::auth::DockerCredentials;
use bollard::container::{
    Config, CreateContainerOptions, InspectContainerOptions, KillContainerOptions, ListContainersOptions, LogOutput,
    LogsOptions, PruneContainersOptions, RemoveContainerOptions, RenameContainerOptions, RestartContainerOptions,
    StartContainerOptions, Stats, StatsOptions, StopContainerOptions, TopOptions, UpdateContainerOptions,
};
use bollard::exec::{CreateExecOptions, ResizeExecOptions, StartExecOptions, StartExecResults};
use bollard::image::{CreateImageOptions, ListImagesOptions, PruneImagesOptions, RemoveImageOptions};
use bollard::network::{
    ConnectNetworkOptions, CreateNetworkOptions, DisconnectNetworkOptions, InspectNetworkOptions, ListNetworksOptions,
    PruneNetworksOptions,
};
use bollard::service::{
    ContainerInspectResponse, DeviceMapping, EndpointSettings, HostConfig, Ipam, IpamConfig, Mount, MountTypeEnum,
    PortBinding as BollardPortBinding, RestartPolicy as BollardRestartPolicy, RestartPolicyNameEnum,
};
use bollard::volume::{CreateVolumeOptions, ListVolumesOptions, PruneVolumesOptions, RemoveVolumeOptions};
use futures_util::StreamExt;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, oneshot};

const STREAM_INPUT_CAPACITY: usize = 128;

enum ActiveDockerStream {
    Unidirectional {
        cancel_tx: Option<oneshot::Sender<()>>,
    },
    Exec {
        exec_id: String,
        docker: Docker,
        input_tx: mpsc::Sender<Vec<u8>>,
        cancel_tx: Option<oneshot::Sender<()>>,
    },
}

#[derive(Clone)]
pub struct DockerManager {
    docker_socket: String,
    streams: Arc<Mutex<HashMap<String, ActiveDockerStream>>>,
}

impl DockerManager {
    pub fn new(docker_socket: String) -> Self {
        Self {
            docker_socket,
            streams: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn write_input(&self, stream_id: &str, data: &str) -> bool {
        let tx = {
            let guard = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            match guard.get(stream_id) {
                Some(ActiveDockerStream::Exec { input_tx, .. }) => Some(input_tx.clone()),
                _ => None,
            }
        };

        if let Some(tx) = tx {
            let _ = tx.try_send(data.as_bytes().to_vec());
            true
        } else {
            false
        }
    }

    pub fn resize(&self, stream_id: &str, resize: TerminalResize) -> bool {
        let target = {
            let guard = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            match guard.get(stream_id) {
                Some(ActiveDockerStream::Exec { exec_id, docker, .. }) => Some((exec_id.clone(), docker.clone())),
                _ => None,
            }
        };

        if let Some((exec_id, docker)) = target {
            tokio::spawn(async move {
                let _ = docker
                    .resize_exec(
                        &exec_id,
                        ResizeExecOptions {
                            width: resize.cols.clamp(20, 400),
                            height: resize.rows.clamp(5, 200),
                        },
                    )
                    .await;
            });
            true
        } else {
            false
        }
    }

    pub fn close(&self, stream_id: &str) -> bool {
        let removed = {
            let mut guard = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(stream_id)
        };

        match removed {
            Some(ActiveDockerStream::Unidirectional { mut cancel_tx }) => {
                if let Some(tx) = cancel_tx.take() {
                    let _ = tx.send(());
                }
                true
            }
            Some(ActiveDockerStream::Exec { mut cancel_tx, .. }) => {
                if let Some(tx) = cancel_tx.take() {
                    let _ = tx.send(());
                }
                true
            }
            None => false,
        }
    }

    pub fn close_all(&self) {
        let drained: Vec<ActiveDockerStream> = {
            let mut guard = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            guard.drain().map(|(_, v)| v).collect()
        };

        for stream in drained {
            match stream {
                ActiveDockerStream::Unidirectional { mut cancel_tx }
                | ActiveDockerStream::Exec { mut cancel_tx, .. } => {
                    if let Some(tx) = cancel_tx.take() {
                        let _ = tx.send(());
                    }
                }
            }
        }
    }

    fn connect(&self) -> Result<Docker, RpcResult> {
        let docker = if self.docker_socket.starts_with("unix://") || self.docker_socket.starts_with('/') {
            let path = self
                .docker_socket
                .strip_prefix("unix://")
                .unwrap_or(&self.docker_socket);
            Docker::connect_with_unix(path, 120, bollard::API_DEFAULT_VERSION)
        } else {
            Docker::connect_with_local_defaults()
        };

        docker.map_err(|error| {
            RpcResult::err(
                ERROR_CODE_DOCKER_UNAVAILABLE,
                format!("Unable to connect to Docker daemon: {error}"),
            )
        })
    }

    pub async fn execute(&self, command: DockerCommand, out_tx: mpsc::Sender<AgentMessage>) -> RpcResult {
        let docker = match self.connect() {
            Ok(d) => d,
            Err(err) => return err,
        };

        match command {
            DockerCommand::ListContainers { all } => list_containers(&docker, all).await,
            DockerCommand::InspectContainer { container_id } => inspect_container(&docker, &container_id).await,
            DockerCommand::ContainerAction { container_id, op } => container_action(&docker, &container_id, op).await,
            DockerCommand::CreateAndStartContainer(spec) => create_and_start_container(&docker, &spec).await,
            DockerCommand::RecreateContainer {
                container_id,
                spec,
                pull_image,
                auth,
            } => recreate_container(&docker, &container_id, spec.as_deref(), pull_image, auth.as_ref()).await,
            DockerCommand::UpdateContainer {
                container_id,
                restart_policy,
                memory_limit_bytes,
                nano_cpus,
            } => update_container(&docker, &container_id, restart_policy, memory_limit_bytes, nano_cpus).await,
            DockerCommand::ContainerTop { container_id } => container_top(&docker, &container_id).await,
            DockerCommand::StreamContainerStats {
                stream_id,
                container_id,
            } => self.start_stats_stream(docker, stream_id, container_id, out_tx),
            DockerCommand::StreamContainerLogs {
                stream_id,
                container_id,
                tail,
                follow,
            } => self.start_logs_stream(docker, stream_id, container_id, tail, follow, out_tx),
            DockerCommand::OpenContainerExec {
                stream_id,
                container_id,
                user,
                cmd,
                cols,
                rows,
            } => {
                self.open_container_exec(docker, stream_id, container_id, user, cmd, cols, rows, out_tx)
                    .await
            }
            DockerCommand::ListImages => list_images(&docker).await,
            DockerCommand::PullImage { stream_id, image, auth } => {
                self.pull_image_streamed(docker, stream_id, image, auth, out_tx).await
            }
            DockerCommand::RemoveImage { image_id, force } => remove_image(&docker, &image_id, force).await,
            DockerCommand::ListVolumes => list_volumes(&docker).await,
            DockerCommand::CreateVolume { name } => create_volume(&docker, &name).await,
            DockerCommand::RemoveVolume { name, force } => remove_volume(&docker, &name, force).await,
            DockerCommand::ListNetworks => list_networks(&docker).await,
            DockerCommand::InspectNetwork { network_id } => inspect_network(&docker, &network_id).await,
            DockerCommand::CreateNetwork {
                name,
                driver,
                subnet,
                gateway,
                internal,
                attachable,
                labels,
            } => create_network(&docker, &name, driver, subnet, gateway, internal, attachable, labels).await,
            DockerCommand::ConnectContainerToNetwork {
                network_id,
                container_id,
                aliases,
            } => connect_container_to_network(&docker, &network_id, &container_id, aliases).await,
            DockerCommand::DisconnectContainerFromNetwork {
                network_id,
                container_id,
                force,
            } => disconnect_container_from_network(&docker, &network_id, &container_id, force).await,
            DockerCommand::RemoveNetwork { network_id } => remove_network(&docker, &network_id).await,
            DockerCommand::SystemDf => system_df(&docker).await,
            DockerCommand::Prune {
                containers,
                images,
                volumes,
                networks,
            } => prune_docker(&docker, containers, images, volumes, networks).await,
        }
    }

    fn start_logs_stream(
        &self,
        docker: Docker,
        stream_id: String,
        container_id: String,
        tail: Option<u32>,
        follow: bool,
        out_tx: mpsc::Sender<AgentMessage>,
    ) -> RpcResult {
        let (cancel_tx, mut cancel_rx) = oneshot::channel();
        {
            let mut guard = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(
                stream_id.clone(),
                ActiveDockerStream::Unidirectional {
                    cancel_tx: Some(cancel_tx),
                },
            );
        }

        let streams_ref = self.streams.clone();
        let tail_str = tail.map(|n| n.to_string()).unwrap_or_else(|| "200".to_owned());

        tokio::spawn(async move {
            let opts = LogsOptions::<String> {
                follow,
                stdout: true,
                stderr: true,
                timestamps: true,
                tail: tail_str,
                ..Default::default()
            };

            let mut log_stream = docker.logs(&container_id, Some(opts));
            let mut stream_err: Option<String> = None;

            loop {
                tokio::select! {
                    _ = &mut cancel_rx => {
                        break;
                    }
                    maybe_item = log_stream.next() => {
                        match maybe_item {
                            Some(Ok(output)) => {
                                let (channel, bytes) = match output {
                                    LogOutput::StdErr { message } => (StreamChannel::Stderr, message),
                                    LogOutput::StdOut { message }
                                    | LogOutput::Console { message }
                                    | LogOutput::StdIn { message } => (StreamChannel::Stdout, message),
                                };
                                let data = String::from_utf8_lossy(&bytes).into_owned();
                                if out_tx
                                    .send(AgentMessage::StreamChunk {
                                        stream_id: stream_id.clone(),
                                        channel,
                                        data,
                                    })
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Some(Err(error)) => {
                                stream_err = Some(error.to_string());
                                break;
                            }
                            None => break,
                        }
                    }
                }
            }

            {
                let mut guard = streams_ref.lock().unwrap_or_else(|e| e.into_inner());
                guard.remove(&stream_id);
            }

            let _ = out_tx
                .send(AgentMessage::StreamClosed {
                    stream_id,
                    exit_code: None,
                    error: stream_err,
                })
                .await;
        });

        RpcResult::ok(serde_json::json!({ "started": true }))
    }

    fn start_stats_stream(
        &self,
        docker: Docker,
        stream_id: String,
        container_id: String,
        out_tx: mpsc::Sender<AgentMessage>,
    ) -> RpcResult {
        let (cancel_tx, mut cancel_rx) = oneshot::channel();
        {
            let mut guard = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(
                stream_id.clone(),
                ActiveDockerStream::Unidirectional {
                    cancel_tx: Some(cancel_tx),
                },
            );
        }

        let streams_ref = self.streams.clone();

        tokio::spawn(async move {
            let opts = StatsOptions {
                stream: true,
                one_shot: false,
            };
            let mut stats_stream = docker.stats(&container_id, Some(opts));
            let mut stream_err: Option<String> = None;

            loop {
                tokio::select! {
                    _ = &mut cancel_rx => break,
                    maybe_item = stats_stream.next() => {
                        match maybe_item {
                            Some(Ok(stats)) => {
                                let sample = build_stats_sample(&container_id, &stats);
                                if let Ok(data) = serde_json::to_string(&sample)
                                    && out_tx
                                        .send(AgentMessage::StreamChunk {
                                            stream_id: stream_id.clone(),
                                            channel: StreamChannel::System,
                                            data,
                                        })
                                        .await
                                        .is_err()
                                {
                                    break;
                                }
                            }
                            Some(Err(error)) => {
                                stream_err = Some(error.to_string());
                                break;
                            }
                            None => break,
                        }
                    }
                }
            }

            {
                let mut guard = streams_ref.lock().unwrap_or_else(|e| e.into_inner());
                guard.remove(&stream_id);
            }

            let _ = out_tx
                .send(AgentMessage::StreamClosed {
                    stream_id,
                    exit_code: None,
                    error: stream_err,
                })
                .await;
        });

        RpcResult::ok(serde_json::json!({ "started": true }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_container_exec(
        &self,
        docker: Docker,
        stream_id: String,
        container_id: String,
        user: Option<String>,
        cmd: Vec<String>,
        cols: u16,
        rows: u16,
        out_tx: mpsc::Sender<AgentMessage>,
    ) -> RpcResult {
        if cmd.is_empty() {
            return RpcResult::err(ERROR_CODE_INVALID_INPUT, "Exec command cannot be empty.");
        }

        let exec_opts = CreateExecOptions {
            attach_stdin: Some(true),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            tty: Some(true),
            user: user.filter(|u| !u.trim().is_empty()),
            cmd: Some(cmd),
            ..Default::default()
        };

        let created = match docker.create_exec(&container_id, exec_opts).await {
            Ok(res) => res,
            Err(error) => return map_bollard_error(error),
        };
        let exec_id = created.id;

        let started = match docker
            .start_exec(
                &exec_id,
                Some(StartExecOptions {
                    detach: false,
                    tty: true,
                    output_capacity: None,
                }),
            )
            .await
        {
            Ok(res) => res,
            Err(error) => return map_bollard_error(error),
        };

        let _ = docker
            .resize_exec(
                &exec_id,
                ResizeExecOptions {
                    width: cols.clamp(20, 400),
                    height: rows.clamp(5, 200),
                },
            )
            .await;

        let StartExecResults::Attached { mut output, mut input } = started else {
            return RpcResult::err(ERROR_CODE_INTERNAL_ERROR, "Docker exec started in detached mode.");
        };

        let (input_tx, mut input_rx) = mpsc::channel::<Vec<u8>>(STREAM_INPUT_CAPACITY);
        let (cancel_tx, mut cancel_rx) = oneshot::channel();

        {
            let mut guard = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(
                stream_id.clone(),
                ActiveDockerStream::Exec {
                    exec_id: exec_id.clone(),
                    docker: docker.clone(),
                    input_tx,
                    cancel_tx: Some(cancel_tx),
                },
            );
        }

        let streams_ref = self.streams.clone();
        tokio::spawn(async move {
            let mut stream_err: Option<String> = None;

            loop {
                tokio::select! {
                    _ = &mut cancel_rx => break,
                    maybe_in = input_rx.recv() => {
                        match maybe_in {
                            Some(bytes) => {
                                if input.write_all(&bytes).await.is_err() || input.flush().await.is_err() {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                    maybe_out = output.next() => {
                        match maybe_out {
                            Some(Ok(chunk)) => {
                                let data = match chunk {
                                    LogOutput::StdOut { message }
                                    | LogOutput::StdErr { message }
                                    | LogOutput::Console { message }
                                    | LogOutput::StdIn { message } => {
                                        String::from_utf8_lossy(&message).into_owned()
                                    }
                                };
                                if out_tx
                                    .send(AgentMessage::StreamChunk {
                                        stream_id: stream_id.clone(),
                                        channel: StreamChannel::Pty,
                                        data,
                                    })
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Some(Err(error)) => {
                                stream_err = Some(error.to_string());
                                break;
                            }
                            None => break,
                        }
                    }
                }
            }

            {
                let mut guard = streams_ref.lock().unwrap_or_else(|e| e.into_inner());
                guard.remove(&stream_id);
            }

            let exit_code = docker
                .inspect_exec(&exec_id)
                .await
                .ok()
                .and_then(|info| info.exit_code)
                .map(|c| c as i32);

            let _ = out_tx
                .send(AgentMessage::StreamClosed {
                    stream_id,
                    exit_code,
                    error: stream_err,
                })
                .await;
        });

        RpcResult::ok(serde_json::json!({ "opened": true }))
    }

    async fn pull_image_streamed(
        &self,
        docker: Docker,
        stream_id: String,
        image: String,
        auth: Option<RegistryAuth>,
        out_tx: mpsc::Sender<AgentMessage>,
    ) -> RpcResult {
        if image.trim().is_empty() {
            return RpcResult::err(ERROR_CODE_INVALID_INPUT, "Image reference cannot be empty.");
        }

        let (cancel_tx, mut cancel_rx) = oneshot::channel();
        {
            let mut guard = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(
                stream_id.clone(),
                ActiveDockerStream::Unidirectional {
                    cancel_tx: Some(cancel_tx),
                },
            );
        }

        let creds = auth.as_ref().map(to_bollard_credentials);
        let opts = CreateImageOptions {
            from_image: image.clone(),
            ..Default::default()
        };

        let mut pull_stream = docker.create_image(Some(opts), None, creds);
        let mut pull_error: Option<String> = None;

        loop {
            tokio::select! {
                _ = &mut cancel_rx => {
                    pull_error = Some("Image pull cancelled.".to_owned());
                    break;
                }
                maybe_item = pull_stream.next() => {
                    match maybe_item {
                        Some(Ok(info)) => {
                            let mut parts = Vec::new();
                            if let Some(id) = info.id {
                                parts.push(id);
                            }
                            if let Some(status) = info.status {
                                parts.push(status);
                            }
                            if let Some(progress) = info.progress {
                                parts.push(progress);
                            }
                            if !parts.is_empty() {
                                let line = format!("{}\n", parts.join(": "));
                                let _ = out_tx
                                    .send(AgentMessage::StreamChunk {
                                        stream_id: stream_id.clone(),
                                        channel: StreamChannel::System,
                                        data: line,
                                    })
                                    .await;
                            }
                        }
                        Some(Err(error)) => {
                            pull_error = Some(error.to_string());
                            break;
                        }
                        None => break,
                    }
                }
            }
        }

        {
            let mut guard = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&stream_id);
        }

        let _ = out_tx
            .send(AgentMessage::StreamClosed {
                stream_id,
                exit_code: Some(if pull_error.is_some() { 1 } else { 0 }),
                error: pull_error.clone(),
            })
            .await;

        if let Some(error) = pull_error {
            RpcResult::err(ERROR_CODE_EXECUTION_FAILED, format!("Failed to pull {image}: {error}"))
        } else {
            RpcResult::ok(serde_json::json!({ "pulled": image }))
        }
    }
}

pub fn classify_container_labels(
    labels: &BTreeMap<String, String>,
) -> (bool, Option<String>, Option<String>, Option<String>) {
    let managed_by_paas = labels.get("labstead.managed").is_some_and(|v| v == "true");
    let resource_type = labels.get("labstead.resource.type").cloned();
    let compose_project = labels.get("com.docker.compose.project").cloned();
    let compose_service = labels.get("com.docker.compose.service").cloned();
    (managed_by_paas, resource_type, compose_project, compose_service)
}

pub fn rollback_container_name(base_name: &str, timestamp_secs: u64) -> String {
    let trimmed = base_name.trim_start_matches('/');
    format!("{trimmed}-labstead-rollback-{timestamp_secs}")
}

fn to_bollard_credentials(auth: &RegistryAuth) -> DockerCredentials {
    DockerCredentials {
        username: Some(auth.username.clone()),
        password: Some(auth.password.clone()),
        serveraddress: Some(auth.server_address.clone()),
        ..Default::default()
    }
}

fn to_bollard_restart_policy(policy: RestartPolicy) -> BollardRestartPolicy {
    match policy {
        RestartPolicy::No => BollardRestartPolicy {
            name: Some(RestartPolicyNameEnum::NO),
            maximum_retry_count: None,
        },
        RestartPolicy::Always => BollardRestartPolicy {
            name: Some(RestartPolicyNameEnum::ALWAYS),
            maximum_retry_count: None,
        },
        RestartPolicy::UnlessStopped => BollardRestartPolicy {
            name: Some(RestartPolicyNameEnum::UNLESS_STOPPED),
            maximum_retry_count: None,
        },
        RestartPolicy::OnFailure => BollardRestartPolicy {
            name: Some(RestartPolicyNameEnum::ON_FAILURE),
            maximum_retry_count: Some(5),
        },
    }
}

fn from_bollard_restart_policy(policy: Option<&BollardRestartPolicy>) -> RestartPolicy {
    match policy.and_then(|p| p.name) {
        Some(RestartPolicyNameEnum::ALWAYS) => RestartPolicy::Always,
        Some(RestartPolicyNameEnum::UNLESS_STOPPED) => RestartPolicy::UnlessStopped,
        Some(RestartPolicyNameEnum::ON_FAILURE) => RestartPolicy::OnFailure,
        _ => RestartPolicy::No,
    }
}

pub fn inspect_to_create_spec(inspect: &ContainerInspectResponse) -> ContainerCreateSpec {
    let name = inspect
        .name
        .as_deref()
        .unwrap_or_default()
        .trim_start_matches('/')
        .to_owned();

    let cfg = inspect.config.as_ref();
    let host_cfg = inspect.host_config.as_ref();

    let image = cfg
        .and_then(|c| c.image.clone())
        .or_else(|| inspect.image.clone())
        .unwrap_or_default();

    let env = cfg.and_then(|c| c.env.clone()).unwrap_or_default();
    let cmd = cfg.and_then(|c| c.cmd.clone());
    let entrypoint = cfg.and_then(|c| c.entrypoint.clone());
    let labels: BTreeMap<String, String> = cfg
        .and_then(|c| c.labels.as_ref())
        .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default();

    let mut ports = Vec::new();
    if let Some(bindings) = host_cfg.and_then(|h| h.port_bindings.as_ref()) {
        for (container_port_proto, entries) in bindings {
            let (port_str, proto) = container_port_proto
                .split_once('/')
                .unwrap_or((container_port_proto.as_str(), "tcp"));
            let Ok(container_port) = port_str.parse::<u16>() else {
                continue;
            };
            if let Some(list) = entries {
                for binding in list {
                    if let Some(host_port) = binding.host_port.as_deref().and_then(|p| p.parse::<u16>().ok()) {
                        ports.push(PortBinding {
                            host_ip: binding.host_ip.clone().filter(|ip| !ip.is_empty()),
                            host_port,
                            container_port,
                            protocol: proto.to_owned(),
                        });
                    }
                }
            }
        }
    }

    let mut mounts = Vec::new();
    if let Some(mount_points) = inspect.mounts.as_ref() {
        for m in mount_points {
            let source = m.name.clone().or_else(|| m.source.clone()).unwrap_or_default();
            let target = m.destination.clone().unwrap_or_default();
            if !source.is_empty() && !target.is_empty() {
                mounts.push(VolumeMount {
                    source,
                    target,
                    read_only: !m.rw.unwrap_or(true),
                });
            }
        }
    }

    let networks: Vec<String> = inspect
        .network_settings
        .as_ref()
        .and_then(|ns| ns.networks.as_ref())
        .map(|nets| nets.keys().cloned().collect())
        .unwrap_or_default();

    let devices: Vec<String> = host_cfg
        .and_then(|h| h.devices.as_ref())
        .map(|devs| {
            devs.iter()
                .filter_map(|d| {
                    let host = d.path_on_host.as_deref()?;
                    let container = d.path_in_container.as_deref().unwrap_or(host);
                    Some(format!("{host}:{container}"))
                })
                .collect()
        })
        .unwrap_or_default();

    let restart_policy = from_bollard_restart_policy(host_cfg.and_then(|h| h.restart_policy.as_ref()));
    let memory_limit_bytes = host_cfg.and_then(|h| h.memory).filter(|&m| m > 0);
    let nano_cpus = host_cfg.and_then(|h| h.nano_cpus).filter(|&c| c > 0);
    let privileged = host_cfg.and_then(|h| h.privileged).unwrap_or(false);

    ContainerCreateSpec {
        name,
        image,
        pull_image: false,
        auth: None,
        cmd,
        entrypoint,
        env,
        ports,
        mounts,
        networks,
        devices,
        restart_policy,
        memory_limit_bytes,
        nano_cpus,
        privileged,
        labels,
    }
}

fn build_stats_sample(container_id: &str, stats: &Stats) -> ContainerStatsSample {
    let cpu_delta = stats
        .cpu_stats
        .cpu_usage
        .total_usage
        .saturating_sub(stats.precpu_stats.cpu_usage.total_usage);
    let system_delta = stats
        .cpu_stats
        .system_cpu_usage
        .unwrap_or(0)
        .saturating_sub(stats.precpu_stats.system_cpu_usage.unwrap_or(0));
    let online_cpus = stats
        .cpu_stats
        .online_cpus
        .or_else(|| stats.cpu_stats.cpu_usage.percpu_usage.as_ref().map(|v| v.len() as u64))
        .unwrap_or(1)
        .max(1);

    let cpu_percent = if system_delta > 0 && cpu_delta > 0 {
        ((cpu_delta as f64 / system_delta as f64) * online_cpus as f64 * 100.0) as f32
    } else {
        0.0
    };

    let memory_used_bytes = stats.memory_stats.usage.unwrap_or(0);
    let memory_limit_bytes = stats.memory_stats.limit.unwrap_or(0);

    let mut net_rx_bytes = 0u64;
    let mut net_tx_bytes = 0u64;
    if let Some(networks) = stats.networks.as_ref() {
        for net in networks.values() {
            net_rx_bytes = net_rx_bytes.saturating_add(net.rx_bytes);
            net_tx_bytes = net_tx_bytes.saturating_add(net.tx_bytes);
        }
    }

    let mut block_read_bytes = 0u64;
    let mut block_write_bytes = 0u64;
    if let Some(entries) = stats.blkio_stats.io_service_bytes_recursive.as_ref() {
        for entry in entries {
            match entry.op.as_str() {
                "read" | "Read" => block_read_bytes = block_read_bytes.saturating_add(entry.value),
                "write" | "Write" => block_write_bytes = block_write_bytes.saturating_add(entry.value),
                _ => {}
            }
        }
    }

    ContainerStatsSample {
        container_id: container_id.to_owned(),
        cpu_percent: (cpu_percent * 10.0).round() / 10.0,
        memory_used_bytes,
        memory_limit_bytes,
        net_rx_bytes,
        net_tx_bytes,
        block_read_bytes,
        block_write_bytes,
    }
}

async fn list_containers(docker: &Docker, all: bool) -> RpcResult {
    let opts = ListContainersOptions::<String> {
        all,
        ..Default::default()
    };

    let containers = match docker.list_containers(Some(opts)).await {
        Ok(list) => list,
        Err(error) => return map_bollard_error(error),
    };

    let mut items = Vec::with_capacity(containers.len());
    for c in containers {
        let labels: BTreeMap<String, String> = c.labels.unwrap_or_default().into_iter().collect();
        let (managed_by_paas, resource_type, compose_project, compose_service) = classify_container_labels(&labels);

        let ports = c
            .ports
            .unwrap_or_default()
            .into_iter()
            .map(|p| {
                let proto = p.typ.map(|t| t.to_string()).unwrap_or_else(|| "tcp".to_owned());
                match p.public_port {
                    Some(pub_port) => format!("{pub_port}:{}/{proto}", p.private_port),
                    None => format!("{}/{proto}", p.private_port),
                }
            })
            .collect();

        let names = c
            .names
            .unwrap_or_default()
            .into_iter()
            .map(|n| n.trim_start_matches('/').to_owned())
            .collect();

        items.push(ContainerInfo {
            id: c.id.unwrap_or_default(),
            names,
            image: c.image.unwrap_or_default(),
            state: c.state.unwrap_or_else(|| "unknown".to_owned()),
            status: c.status.unwrap_or_default(),
            created: c.created.unwrap_or(0),
            ports,
            labels,
            managed_by_paas,
            resource_type,
            compose_project,
            compose_service,
        });
    }

    RpcResult::ok(items)
}

async fn inspect_container(docker: &Docker, container_id: &str) -> RpcResult {
    let inspect = match docker
        .inspect_container(container_id, Some(InspectContainerOptions { size: false }))
        .await
    {
        Ok(info) => info,
        Err(error) => return map_bollard_error(error),
    };

    let spec = inspect_to_create_spec(&inspect);
    let (managed_by_paas, resource_type, compose_project, compose_service) = classify_container_labels(&spec.labels);

    let networks = inspect
        .network_settings
        .as_ref()
        .and_then(|ns| ns.networks.as_ref())
        .map(|nets| {
            nets.iter()
                .map(|(name, endpoint)| ContainerNetworkEndpoint {
                    name: name.clone(),
                    network_id: endpoint.network_id.clone().unwrap_or_default(),
                    ipv4_address: endpoint.ip_address.clone().filter(|ip| !ip.is_empty()),
                    aliases: endpoint.aliases.clone().unwrap_or_default(),
                })
                .collect()
        })
        .unwrap_or_default();

    let state = inspect
        .state
        .as_ref()
        .and_then(|s| s.status)
        .map(|s| s.to_string())
        .unwrap_or_else(|| "unknown".to_owned());

    let status = inspect
        .state
        .as_ref()
        .and_then(|s| {
            if s.running.unwrap_or(false) {
                Some("running".to_owned())
            } else if s.paused.unwrap_or(false) {
                Some("paused".to_owned())
            } else {
                s.exit_code.map(|code| format!("exited ({code})"))
            }
        })
        .unwrap_or_else(|| state.clone());

    let raw = serde_json::to_value(&inspect).unwrap_or(serde_json::Value::Null);

    let detail = ContainerInspectDetail {
        id: inspect.id.clone().unwrap_or_else(|| container_id.to_owned()),
        name: spec.name.clone(),
        image: spec.image.clone(),
        state,
        status,
        created: inspect.created.clone().unwrap_or_default(),
        managed_by_paas,
        resource_type,
        compose_project,
        compose_service,
        spec,
        networks,
        raw,
    };

    RpcResult::ok(detail)
}

async fn ensure_not_protected_control_plane(
    docker: &Docker,
    container_id: &str,
) -> Result<ContainerInspectResponse, RpcResult> {
    let inspect = docker
        .inspect_container(container_id, Some(InspectContainerOptions { size: false }))
        .await
        .map_err(map_bollard_error)?;

    let resource_type = inspect
        .config
        .as_ref()
        .and_then(|c| c.labels.as_ref())
        .and_then(|l| l.get("labstead.resource.type"))
        .map(String::as_str);

    if is_protected_control_plane(resource_type) {
        return Err(RpcResult::err(
            ERROR_CODE_CONFLICT,
            "Control Plane containers are protected from Stop, Kill, Recreate, and Remove (ADR-0007).",
        ));
    }

    Ok(inspect)
}

async fn container_action(docker: &Docker, container_id: &str, op: ContainerAction) -> RpcResult {
    if matches!(
        op,
        ContainerAction::Stop | ContainerAction::Pause | ContainerAction::Kill | ContainerAction::Remove { .. }
    ) && let Err(err) = ensure_not_protected_control_plane(docker, container_id).await
    {
        return err;
    }

    let res = match op {
        ContainerAction::Start => {
            docker
                .start_container(container_id, None::<StartContainerOptions<String>>)
                .await
        }
        ContainerAction::Stop => {
            docker
                .stop_container(container_id, Some(StopContainerOptions { t: 15 }))
                .await
        }
        ContainerAction::Restart => {
            docker
                .restart_container(container_id, Some(RestartContainerOptions { t: 15 }))
                .await
        }
        ContainerAction::Pause => docker.pause_container(container_id).await,
        ContainerAction::Unpause => docker.unpause_container(container_id).await,
        ContainerAction::Kill => {
            docker
                .kill_container(container_id, Some(KillContainerOptions { signal: "SIGKILL" }))
                .await
        }
        ContainerAction::Remove { force, remove_volumes } => {
            docker
                .remove_container(
                    container_id,
                    Some(RemoveContainerOptions {
                        force,
                        v: remove_volumes,
                        link: false,
                    }),
                )
                .await
        }
    };

    match res {
        Ok(()) => RpcResult::ok(serde_json::json!({ "container_id": container_id, "ok": true })),
        Err(error) => map_bollard_error(error),
    }
}

async fn pull_image_quiet(docker: &Docker, image: &str, auth: Option<&RegistryAuth>) -> Result<(), RpcResult> {
    let creds = auth.map(to_bollard_credentials);
    let mut stream = docker.create_image(
        Some(CreateImageOptions {
            from_image: image.to_owned(),
            ..Default::default()
        }),
        None,
        creds,
    );

    while let Some(item) = stream.next().await {
        if let Err(error) = item {
            return Err(map_bollard_error(error));
        }
    }
    Ok(())
}

async fn create_and_start_container(docker: &Docker, spec: &ContainerCreateSpec) -> RpcResult {
    if !is_valid_docker_name(&spec.name) {
        return RpcResult::err(ERROR_CODE_INVALID_INPUT, "Invalid container name.");
    }
    if spec.image.trim().is_empty() {
        return RpcResult::err(ERROR_CODE_INVALID_INPUT, "Container image cannot be empty.");
    }

    if spec.pull_image
        && let Err(err) = pull_image_quiet(docker, &spec.image, spec.auth.as_ref()).await
    {
        return err;
    }

    match create_container_internal(docker, spec).await {
        Ok(id) => RpcResult::ok(serde_json::json!({ "id": id, "name": spec.name })),
        Err(err) => err,
    }
}

async fn create_container_internal(docker: &Docker, spec: &ContainerCreateSpec) -> Result<String, RpcResult> {
    let mut exposed_ports: HashMap<String, HashMap<(), ()>> = HashMap::new();
    let mut port_bindings: HashMap<String, Option<Vec<BollardPortBinding>>> = HashMap::new();

    for port in &spec.ports {
        let proto = if port.protocol.eq_ignore_ascii_case("udp") {
            "udp"
        } else {
            "tcp"
        };
        let key = format!("{}/{proto}", port.container_port);
        exposed_ports.insert(key.clone(), HashMap::new());
        port_bindings
            .entry(key)
            .or_insert_with(|| Some(Vec::new()))
            .as_mut()
            .expect("initialized")
            .push(BollardPortBinding {
                host_ip: port.host_ip.clone(),
                host_port: Some(port.host_port.to_string()),
            });
    }

    let mounts: Vec<Mount> = spec
        .mounts
        .iter()
        .map(|m| {
            let typ = if m.source.starts_with('/') {
                MountTypeEnum::BIND
            } else {
                MountTypeEnum::VOLUME
            };
            Mount {
                target: Some(m.target.clone()),
                source: Some(m.source.clone()),
                typ: Some(typ),
                read_only: Some(m.read_only),
                ..Default::default()
            }
        })
        .collect();

    let devices: Vec<DeviceMapping> = spec
        .devices
        .iter()
        .filter_map(|entry| {
            let trimmed = entry.trim();
            if trimmed.is_empty() {
                return None;
            }
            let (host, container) = trimmed.split_once(':').unwrap_or((trimmed, trimmed));
            Some(DeviceMapping {
                path_on_host: Some(host.to_owned()),
                path_in_container: Some(container.to_owned()),
                cgroup_permissions: Some("rwm".to_owned()),
            })
        })
        .collect();

    let primary_network = spec.networks.first().cloned();
    let host_config = HostConfig {
        port_bindings: (!port_bindings.is_empty()).then_some(port_bindings),
        mounts: (!mounts.is_empty()).then_some(mounts),
        devices: (!devices.is_empty()).then_some(devices),
        restart_policy: Some(to_bollard_restart_policy(spec.restart_policy)),
        memory: spec.memory_limit_bytes,
        nano_cpus: spec.nano_cpus,
        privileged: Some(spec.privileged),
        network_mode: primary_network.clone(),
        ..Default::default()
    };

    let labels: HashMap<String, String> = spec.labels.iter().map(|(k, v)| (k.clone(), v.clone())).collect();

    let config = Config {
        image: Some(spec.image.clone()),
        cmd: spec.cmd.clone(),
        entrypoint: spec.entrypoint.clone(),
        env: (!spec.env.is_empty()).then_some(spec.env.clone()),
        exposed_ports: (!exposed_ports.is_empty()).then_some(exposed_ports),
        labels: (!labels.is_empty()).then_some(labels),
        host_config: Some(host_config),
        ..Default::default()
    };

    let created = docker
        .create_container(
            Some(CreateContainerOptions {
                name: spec.name.as_str(),
                platform: None,
            }),
            config,
        )
        .await
        .map_err(map_bollard_error)?;

    // Connect any additional networks beyond the primary network_mode.
    for extra_net in spec.networks.iter().skip(1) {
        if Some(extra_net) == primary_network.as_ref() {
            continue;
        }
        let _ = docker
            .connect_network(
                extra_net,
                ConnectNetworkOptions {
                    container: created.id.as_str(),
                    endpoint_config: EndpointSettings::default(),
                },
            )
            .await;
    }

    if let Err(error) = docker
        .start_container(&created.id, None::<StartContainerOptions<String>>)
        .await
    {
        let _ = docker
            .remove_container(
                &created.id,
                Some(RemoveContainerOptions {
                    force: true,
                    v: false,
                    link: false,
                }),
            )
            .await;
        return Err(map_bollard_error(error));
    }

    Ok(created.id)
}

async fn recreate_container(
    docker: &Docker,
    container_id: &str,
    override_spec: Option<&ContainerCreateSpec>,
    pull_image: bool,
    auth: Option<&RegistryAuth>,
) -> RpcResult {
    let existing = match ensure_not_protected_control_plane(docker, container_id).await {
        Ok(info) => info,
        Err(err) => return err,
    };

    let was_running = existing.state.as_ref().and_then(|s| s.running).unwrap_or(false);
    let original_name = existing
        .name
        .as_deref()
        .unwrap_or(container_id)
        .trim_start_matches('/')
        .to_owned();

    let mut target_spec = override_spec
        .cloned()
        .unwrap_or_else(|| inspect_to_create_spec(&existing));
    if target_spec.name.trim().is_empty() {
        target_spec.name = original_name.clone();
    }

    if (pull_image || target_spec.pull_image)
        && let Err(err) = pull_image_quiet(docker, &target_spec.image, auth.or(target_spec.auth.as_ref())).await
    {
        return err;
    }

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let rollback_name = rollback_container_name(&original_name, now_secs);

    if was_running {
        let _ = docker
            .stop_container(container_id, Some(StopContainerOptions { t: 15 }))
            .await;
    }

    if let Err(error) = docker
        .rename_container(container_id, RenameContainerOptions { name: &rollback_name })
        .await
    {
        if was_running {
            let _ = docker
                .start_container(container_id, None::<StartContainerOptions<String>>)
                .await;
        }
        return map_bollard_error(error);
    }

    match create_container_internal(docker, &target_spec).await {
        Ok(new_id) => {
            let _ = docker
                .remove_container(
                    container_id,
                    Some(RemoveContainerOptions {
                        force: true,
                        v: false,
                        link: false,
                    }),
                )
                .await;
            RpcResult::ok(serde_json::json!({
                "id": new_id,
                "name": target_spec.name,
                "recreated": true,
            }))
        }
        Err(create_err) => {
            // Rollback: restore previous container name and restart it if it was running.
            let _ = docker
                .rename_container(container_id, RenameContainerOptions { name: &original_name })
                .await;
            if was_running {
                let _ = docker
                    .start_container(container_id, None::<StartContainerOptions<String>>)
                    .await;
            }
            create_err
        }
    }
}

async fn update_container(
    docker: &Docker,
    container_id: &str,
    restart_policy: Option<RestartPolicy>,
    memory_limit_bytes: Option<i64>,
    nano_cpus: Option<i64>,
) -> RpcResult {
    let config = UpdateContainerOptions::<String> {
        restart_policy: restart_policy.map(to_bollard_restart_policy),
        memory: memory_limit_bytes,
        nano_cpus,
        ..Default::default()
    };

    match docker.update_container(container_id, config).await {
        Ok(()) => RpcResult::ok(serde_json::json!({
            "container_id": container_id,
            "updated": true,
        })),
        Err(error) => map_bollard_error(error),
    }
}

async fn container_top(docker: &Docker, container_id: &str) -> RpcResult {
    match docker
        .top_processes(container_id, Some(TopOptions { ps_args: "aux" }))
        .await
    {
        Ok(top) => RpcResult::ok(ContainerTopResult {
            titles: top.titles.unwrap_or_default(),
            processes: top.processes.unwrap_or_default(),
        }),
        Err(error) => map_bollard_error(error),
    }
}

async fn list_images(docker: &Docker) -> RpcResult {
    let used_images: HashSet<String> = docker
        .list_containers(Some(ListContainersOptions::<String> {
            all: true,
            ..Default::default()
        }))
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|c| c.image_id)
        .collect();

    let images = match docker
        .list_images(Some(ListImagesOptions::<String> {
            all: false,
            ..Default::default()
        }))
        .await
    {
        Ok(list) => list,
        Err(error) => return map_bollard_error(error),
    };

    let items: Vec<ImageInfo> = images
        .into_iter()
        .map(|img| {
            let in_use = used_images.contains(&img.id);
            ImageInfo {
                id: img.id,
                repo_tags: img.repo_tags,
                size_bytes: img.size,
                created: img.created,
                in_use,
            }
        })
        .collect();

    RpcResult::ok(items)
}

async fn remove_image(docker: &Docker, image_id: &str, force: bool) -> RpcResult {
    match docker
        .remove_image(image_id, Some(RemoveImageOptions { force, noprune: false }), None)
        .await
    {
        Ok(items) => RpcResult::ok(serde_json::json!({ "deleted": items.len() })),
        Err(error) => map_bollard_error(error),
    }
}

async fn list_volumes(docker: &Docker) -> RpcResult {
    let containers = docker
        .list_containers(Some(ListContainersOptions::<String> {
            all: true,
            ..Default::default()
        }))
        .await
        .unwrap_or_default();

    let mut volume_usage: HashMap<String, Vec<String>> = HashMap::new();
    for c in containers {
        let cname = c
            .names
            .as_ref()
            .and_then(|n| n.first())
            .map(|n| n.trim_start_matches('/').to_owned())
            .unwrap_or_default();
        if let Some(mounts) = c.mounts {
            for m in mounts {
                if let Some(vname) = m.name {
                    volume_usage.entry(vname).or_default().push(cname.clone());
                }
            }
        }
    }

    let response = match docker.list_volumes(Some(ListVolumesOptions::<String>::default())).await {
        Ok(res) => res,
        Err(error) => return map_bollard_error(error),
    };

    let items: Vec<VolumeInfo> = response
        .volumes
        .unwrap_or_default()
        .into_iter()
        .map(|v| {
            let attached = volume_usage.remove(&v.name).unwrap_or_default();
            VolumeInfo {
                in_use: !attached.is_empty(),
                attached_containers: attached,
                name: v.name,
                driver: v.driver,
                mountpoint: v.mountpoint,
            }
        })
        .collect();

    RpcResult::ok(items)
}

async fn create_volume(docker: &Docker, name: &str) -> RpcResult {
    if !is_valid_docker_name(name) {
        return RpcResult::err(ERROR_CODE_INVALID_INPUT, "Invalid volume name.");
    }

    match docker
        .create_volume(CreateVolumeOptions {
            name: name.to_owned(),
            ..Default::default()
        })
        .await
    {
        Ok(v) => RpcResult::ok(VolumeInfo {
            name: v.name,
            driver: v.driver,
            mountpoint: v.mountpoint,
            in_use: false,
            attached_containers: Vec::new(),
        }),
        Err(error) => map_bollard_error(error),
    }
}

async fn remove_volume(docker: &Docker, name: &str, force: bool) -> RpcResult {
    match docker.remove_volume(name, Some(RemoveVolumeOptions { force })).await {
        Ok(()) => RpcResult::ok(serde_json::json!({ "name": name, "removed": true })),
        Err(error) => map_bollard_error(error),
    }
}

fn network_to_info(net: bollard::service::Network) -> NetworkInfo {
    let name = net.name.unwrap_or_default();
    let ipam_cfg = net
        .ipam
        .as_ref()
        .and_then(|i| i.config.as_ref())
        .and_then(|c| c.first());
    let subnet = ipam_cfg.and_then(|c| c.subnet.clone());
    let gateway = ipam_cfg.and_then(|c| c.gateway.clone());
    let labels = net.labels.unwrap_or_default();
    let managed_by_paas = labels.get("labstead.network.managed").is_some_and(|v| v == "true") || name == "paas-proxy";
    let system_network = is_protected_network_name(&name);

    let containers = net
        .containers
        .unwrap_or_default()
        .into_iter()
        .map(|(id, ep)| NetworkContainerRef {
            id,
            name: ep.name.unwrap_or_default(),
            ipv4_address: ep.ipv4_address.filter(|ip| !ip.is_empty()),
        })
        .collect();

    NetworkInfo {
        id: net.id.unwrap_or_default(),
        name,
        driver: net.driver.unwrap_or_else(|| "bridge".to_owned()),
        scope: net.scope.unwrap_or_else(|| "local".to_owned()),
        subnet,
        gateway,
        internal: net.internal.unwrap_or(false),
        attachable: net.attachable.unwrap_or(false),
        managed_by_paas,
        system_network,
        containers,
    }
}

async fn list_networks(docker: &Docker) -> RpcResult {
    let networks = match docker
        .list_networks(Some(ListNetworksOptions::<String>::default()))
        .await
    {
        Ok(list) => list,
        Err(error) => return map_bollard_error(error),
    };

    let mut items = Vec::with_capacity(networks.len());
    for net in networks {
        // Inspect each network to populate connected container endpoints cleanly.
        if let Some(id) = net.id.as_deref()
            && let Ok(detailed) = docker
                .inspect_network(
                    id,
                    Some(InspectNetworkOptions::<String> {
                        verbose: true,
                        ..Default::default()
                    }),
                )
                .await
        {
            items.push(network_to_info(detailed));
            continue;
        }
        items.push(network_to_info(net));
    }

    RpcResult::ok(items)
}

async fn inspect_network(docker: &Docker, network_id: &str) -> RpcResult {
    match docker
        .inspect_network(
            network_id,
            Some(InspectNetworkOptions::<String> {
                verbose: true,
                ..Default::default()
            }),
        )
        .await
    {
        Ok(net) => RpcResult::ok(network_to_info(net)),
        Err(error) => map_bollard_error(error),
    }
}

#[allow(clippy::too_many_arguments)]
async fn create_network(
    docker: &Docker,
    name: &str,
    driver: Option<String>,
    subnet: Option<String>,
    gateway: Option<String>,
    internal: bool,
    attachable: bool,
    labels: BTreeMap<String, String>,
) -> RpcResult {
    if !is_valid_docker_name(name) {
        return RpcResult::err(ERROR_CODE_INVALID_INPUT, "Invalid Docker network name.");
    }

    let ipam = if subnet.is_some() || gateway.is_some() {
        Ipam {
            driver: Some("default".to_owned()),
            config: Some(vec![IpamConfig {
                subnet,
                gateway,
                ..Default::default()
            }]),
            options: None,
        }
    } else {
        Ipam::default()
    };

    let mut label_map: HashMap<String, String> = labels.into_iter().collect();
    label_map
        .entry("labstead.network.managed".to_owned())
        .or_insert_with(|| "true".to_owned());

    let opts = CreateNetworkOptions {
        name: name.to_owned(),
        check_duplicate: true,
        driver: driver.unwrap_or_else(|| "bridge".to_owned()),
        internal,
        attachable,
        ipam,
        labels: label_map,
        ..Default::default()
    };

    match docker.create_network(opts).await {
        Ok(created) => {
            if !created.id.is_empty()
                && let Ok(net) = docker
                    .inspect_network(
                        &created.id,
                        Some(InspectNetworkOptions::<String> {
                            verbose: true,
                            ..Default::default()
                        }),
                    )
                    .await
            {
                return RpcResult::ok(network_to_info(net));
            }
            RpcResult::ok(serde_json::json!({ "id": created.id, "name": name }))
        }
        Err(error) => map_bollard_error(error),
    }
}

async fn connect_container_to_network(
    docker: &Docker,
    network_id: &str,
    container_id: &str,
    aliases: Vec<String>,
) -> RpcResult {
    let endpoint_config = EndpointSettings {
        aliases: (!aliases.is_empty()).then_some(aliases),
        ..Default::default()
    };

    match docker
        .connect_network(
            network_id,
            ConnectNetworkOptions {
                container: container_id,
                endpoint_config,
            },
        )
        .await
    {
        Ok(()) => RpcResult::ok(serde_json::json!({ "connected": true })),
        Err(error) => map_bollard_error(error),
    }
}

async fn disconnect_container_from_network(
    docker: &Docker,
    network_id: &str,
    container_id: &str,
    force: bool,
) -> RpcResult {
    match docker
        .disconnect_network(
            network_id,
            DisconnectNetworkOptions {
                container: container_id,
                force,
            },
        )
        .await
    {
        Ok(()) => RpcResult::ok(serde_json::json!({ "disconnected": true })),
        Err(error) => map_bollard_error(error),
    }
}

async fn remove_network(docker: &Docker, network_id: &str) -> RpcResult {
    if is_protected_network_name(network_id) {
        return RpcResult::err(
            ERROR_CODE_CONFLICT,
            "Built-in Docker networks and paas-proxy cannot be removed.",
        );
    }

    if let Ok(net) = docker
        .inspect_network(network_id, None::<InspectNetworkOptions<String>>)
        .await
    {
        let name = net.name.as_deref().unwrap_or_default();
        if is_protected_network_name(name) {
            return RpcResult::err(
                ERROR_CODE_CONFLICT,
                "Built-in Docker networks and paas-proxy cannot be removed.",
            );
        }
        if net.containers.as_ref().is_some_and(|c| !c.is_empty()) {
            return RpcResult::err(
                ERROR_CODE_CONFLICT,
                "Disconnect all containers before removing this network.",
            );
        }
    }

    match docker.remove_network(network_id).await {
        Ok(()) => RpcResult::ok(serde_json::json!({ "network_id": network_id, "removed": true })),
        Err(error) => map_bollard_error(error),
    }
}

async fn system_df(docker: &Docker) -> RpcResult {
    let df = match docker.df().await {
        Ok(res) => res,
        Err(error) => return map_bollard_error(error),
    };

    let mut info = SystemDfInfo::default();

    if let Some(containers) = df.containers {
        info.containers_count = containers.len() as u64;
        for c in containers {
            let size = c.size_rw.unwrap_or(0).max(0) as u64;
            info.containers_size_bytes = info.containers_size_bytes.saturating_add(size);
            if c.state.as_deref() != Some("running") {
                info.containers_reclaimable_bytes = info.containers_reclaimable_bytes.saturating_add(size);
            }
        }
    }

    if let Some(images) = df.images {
        info.images_count = images.len() as u64;
        for img in images {
            let size = img.size.max(0) as u64;
            info.images_size_bytes = info.images_size_bytes.saturating_add(size);
            if img.containers <= 0 {
                info.images_reclaimable_bytes = info.images_reclaimable_bytes.saturating_add(size);
            }
        }
    }

    if let Some(volumes) = df.volumes {
        info.volumes_count = volumes.len() as u64;
        for vol in volumes {
            if let Some(usage) = vol.usage_data {
                let size = usage.size.max(0) as u64;
                info.volumes_size_bytes = info.volumes_size_bytes.saturating_add(size);
                if usage.ref_count <= 0 {
                    info.volumes_reclaimable_bytes = info.volumes_reclaimable_bytes.saturating_add(size);
                }
            }
        }
    }

    if let Some(cache) = df.build_cache {
        for item in cache {
            let size = item.size.unwrap_or(0).max(0) as u64;
            info.build_cache_size_bytes = info.build_cache_size_bytes.saturating_add(size);
            if !item.in_use.unwrap_or(false) {
                info.build_cache_reclaimable_bytes = info.build_cache_reclaimable_bytes.saturating_add(size);
            }
        }
    }

    RpcResult::ok(info)
}

async fn prune_docker(docker: &Docker, containers: bool, images: bool, volumes: bool, networks: bool) -> RpcResult {
    let mut result = PruneResult::default();

    if containers {
        match docker
            .prune_containers(Some(PruneContainersOptions::<String>::default()))
            .await
        {
            Ok(res) => {
                result.containers_deleted = res.containers_deleted.map(|v| v.len() as u64).unwrap_or(0);
                result.space_reclaimed_bytes = result
                    .space_reclaimed_bytes
                    .saturating_add(res.space_reclaimed.unwrap_or(0).max(0) as u64);
            }
            Err(error) => return map_bollard_error(error),
        }
    }

    if images {
        match docker.prune_images(Some(PruneImagesOptions::<String>::default())).await {
            Ok(res) => {
                result.images_deleted = res.images_deleted.map(|v| v.len() as u64).unwrap_or(0);
                result.space_reclaimed_bytes = result
                    .space_reclaimed_bytes
                    .saturating_add(res.space_reclaimed.unwrap_or(0).max(0) as u64);
            }
            Err(error) => return map_bollard_error(error),
        }
    }

    if volumes {
        match docker
            .prune_volumes(Some(PruneVolumesOptions::<String>::default()))
            .await
        {
            Ok(res) => {
                result.volumes_deleted = res.volumes_deleted.map(|v| v.len() as u64).unwrap_or(0);
                result.space_reclaimed_bytes = result
                    .space_reclaimed_bytes
                    .saturating_add(res.space_reclaimed.unwrap_or(0).max(0) as u64);
            }
            Err(error) => return map_bollard_error(error),
        }
    }

    if networks {
        match docker
            .prune_networks(Some(PruneNetworksOptions::<String>::default()))
            .await
        {
            Ok(res) => {
                result.networks_deleted = res.networks_deleted.map(|v| v.len() as u64).unwrap_or(0);
            }
            Err(error) => return map_bollard_error(error),
        }
    }

    RpcResult::ok(result)
}

fn map_bollard_error(error: bollard::errors::Error) -> RpcResult {
    match &error {
        bollard::errors::Error::DockerResponseServerError {
            status_code: 404,
            message,
        } => RpcResult::err(ERROR_CODE_NOT_FOUND, message.clone()),
        bollard::errors::Error::DockerResponseServerError {
            status_code: 409,
            message,
        } => RpcResult::err(ERROR_CODE_CONFLICT, message.clone()),
        bollard::errors::Error::DockerResponseServerError {
            status_code: 400,
            message,
        } => RpcResult::err(ERROR_CODE_INVALID_INPUT, message.clone()),
        bollard::errors::Error::DockerResponseServerError { message, .. } => {
            RpcResult::err(ERROR_CODE_EXECUTION_FAILED, message.clone())
        }
        bollard::errors::Error::IOError { .. }
        | bollard::errors::Error::HyperResponseError { .. }
        | bollard::errors::Error::SocketNotFoundError(_) => RpcResult::err(
            ERROR_CODE_DOCKER_UNAVAILABLE,
            format!("Docker daemon unavailable: {error}"),
        ),
        _ => RpcResult::err(ERROR_CODE_INTERNAL_ERROR, error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use bollard::service::{ContainerConfig, EndpointSettings, MountPoint, NetworkSettings};

    use super::*;

    #[test]
    fn classifies_paas_control_plane_and_external_compose_labels() {
        let mut cp_labels = BTreeMap::new();
        cp_labels.insert("labstead.managed".into(), "true".into());
        cp_labels.insert("labstead.resource.type".into(), "control_plane".into());
        let (managed, rtype, proj, svc) = classify_container_labels(&cp_labels);
        assert!(managed);
        assert_eq!(rtype.as_deref(), Some("control_plane"));
        assert!(is_protected_control_plane(rtype.as_deref()));
        assert!(proj.is_none());
        assert!(svc.is_none());

        let mut ext_labels = BTreeMap::new();
        ext_labels.insert("com.docker.compose.project".into(), "media".into());
        ext_labels.insert("com.docker.compose.service".into(), "jellyfin".into());
        let (managed, rtype, proj, svc) = classify_container_labels(&ext_labels);
        assert!(!managed);
        assert!(rtype.is_none());
        assert_eq!(proj.as_deref(), Some("media"));
        assert_eq!(svc.as_deref(), Some("jellyfin"));
    }

    #[test]
    fn maps_container_inspect_to_create_spec_preserving_all_fields() {
        let mut labels = HashMap::new();
        labels.insert("env".into(), "homelab".into());

        let mut port_bindings = HashMap::new();
        port_bindings.insert(
            "8096/tcp".to_owned(),
            Some(vec![BollardPortBinding {
                host_ip: Some("0.0.0.0".into()),
                host_port: Some("8096".into()),
            }]),
        );

        let mut networks = HashMap::new();
        networks.insert("media-shared".to_owned(), EndpointSettings::default());
        networks.insert("paas-proxy".to_owned(), EndpointSettings::default());

        let inspect = ContainerInspectResponse {
            name: Some("/jellyfin".into()),
            config: Some(ContainerConfig {
                image: Some("ghcr.io/jellyfin/jellyfin:10.10".into()),
                env: Some(vec!["TZ=America/Chicago".into()]),
                cmd: Some(vec!["--datadir".into(), "/config".into()]),
                labels: Some(labels),
                ..Default::default()
            }),
            host_config: Some(HostConfig {
                port_bindings: Some(port_bindings),
                restart_policy: Some(BollardRestartPolicy {
                    name: Some(RestartPolicyNameEnum::UNLESS_STOPPED),
                    maximum_retry_count: None,
                }),
                memory: Some(2 * 1024 * 1024 * 1024),
                devices: Some(vec![DeviceMapping {
                    path_on_host: Some("/dev/dri".into()),
                    path_in_container: Some("/dev/dri".into()),
                    cgroup_permissions: Some("rwm".into()),
                }]),
                ..Default::default()
            }),
            mounts: Some(vec![MountPoint {
                name: Some("jellyfin_config".into()),
                destination: Some("/config".into()),
                rw: Some(true),
                ..Default::default()
            }]),
            network_settings: Some(NetworkSettings {
                networks: Some(networks),
                ..Default::default()
            }),
            ..Default::default()
        };

        let spec = inspect_to_create_spec(&inspect);
        assert_eq!(spec.name, "jellyfin");
        assert_eq!(spec.image, "ghcr.io/jellyfin/jellyfin:10.10");
        assert_eq!(spec.env, vec!["TZ=America/Chicago"]);
        assert_eq!(spec.ports.len(), 1);
        assert_eq!(spec.ports[0].host_port, 8096);
        assert_eq!(spec.mounts.len(), 1);
        assert_eq!(spec.mounts[0].source, "jellyfin_config");
        assert_eq!(spec.mounts[0].target, "/config");
        assert!(!spec.mounts[0].read_only);
        assert_eq!(spec.devices, vec!["/dev/dri:/dev/dri"]);
        assert_eq!(spec.restart_policy, RestartPolicy::UnlessStopped);
        assert_eq!(spec.memory_limit_bytes, Some(2 * 1024 * 1024 * 1024));
        assert_eq!(spec.networks.len(), 2);
        assert_eq!(spec.labels.get("env").map(String::as_str), Some("homelab"));
    }

    #[test]
    fn rollback_container_name_strips_leading_slash() {
        assert_eq!(
            rollback_container_name("/jellyfin", 1_700_000_000),
            "jellyfin-labstead-rollback-1700000000"
        );
    }
}
