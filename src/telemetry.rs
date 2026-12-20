use std::collections::HashSet;

use crate::protocol::telemetry::{ContainerSummary, DiskMetrics, HostInfo, HostMetrics, NetworkMetrics};
use bollard::Docker;
use bollard::container::ListContainersOptions;
use sysinfo::{Disks, Networks, System};

pub struct TelemetryCollector {
    system: System,
    disks: Disks,
    networks: Networks,
    docker_socket: String,
    hostname_override: Option<String>,
}

impl TelemetryCollector {
    pub fn new(docker_socket: String, hostname_override: Option<String>) -> Self {
        let mut system = System::new_all();
        system.refresh_cpu_usage();
        let disks = Disks::new_with_refreshed_list();
        let networks = Networks::new_with_refreshed_list();

        Self {
            system,
            disks,
            networks,
            docker_socket,
            hostname_override,
        }
    }

    pub async fn collect_host_info(&mut self) -> HostInfo {
        self.system.refresh_memory();

        let hostname = self
            .hostname_override
            .clone()
            .or_else(System::host_name)
            .unwrap_or_else(|| "unknown-host".to_owned());

        let os_name = System::long_os_version()
            .or_else(System::name)
            .unwrap_or_else(|| std::env::consts::OS.to_owned());

        let kernel_version = System::kernel_version().unwrap_or_else(|| "unknown".to_owned());
        let arch = std::env::consts::ARCH.to_owned();
        let cpu_cores = self.system.cpus().len().max(1) as u32;
        let total_memory_bytes = self.system.total_memory();
        let docker_version = self.probe_docker_version().await;

        HostInfo {
            hostname,
            os_name,
            kernel_version,
            arch,
            cpu_cores,
            total_memory_bytes,
            docker_version,
        }
    }

    pub async fn collect_metrics(&mut self) -> HostMetrics {
        self.system.refresh_cpu_usage();
        self.system.refresh_memory();
        self.disks.refresh(true);
        self.networks.refresh(true);

        let cpu_usage_percent = (self.system.global_cpu_usage() * 10.0).round() / 10.0;
        let load_avg = System::load_average();

        let mut seen_mounts = HashSet::new();
        let mut disks = Vec::new();
        for disk in self.disks.list() {
            let mount_point = disk.mount_point().to_string_lossy().into_owned();
            if !seen_mounts.insert(mount_point.clone()) {
                continue;
            }
            let total_bytes = disk.total_space();
            if total_bytes == 0 {
                continue;
            }
            let used_bytes = total_bytes.saturating_sub(disk.available_space());
            let filesystem = disk.file_system().to_string_lossy().into_owned();

            disks.push(DiskMetrics {
                mount_point,
                filesystem,
                used_bytes,
                total_bytes,
            });
        }

        let mut rx_bytes = 0u64;
        let mut tx_bytes = 0u64;
        for (name, data) in self.networks.list() {
            if name == "lo" || name.starts_with("lo0") {
                continue;
            }
            rx_bytes = rx_bytes.saturating_add(data.total_received());
            tx_bytes = tx_bytes.saturating_add(data.total_transmitted());
        }

        let containers = self.probe_container_summary().await;

        HostMetrics {
            cpu_usage_percent,
            load_avg_1m: load_avg.one,
            load_avg_5m: load_avg.five,
            load_avg_15m: load_avg.fifteen,
            memory_used_bytes: self.system.used_memory(),
            memory_total_bytes: self.system.total_memory(),
            swap_used_bytes: self.system.used_swap(),
            swap_total_bytes: self.system.total_swap(),
            uptime_secs: System::uptime(),
            disks,
            network: NetworkMetrics { rx_bytes, tx_bytes },
            containers,
        }
    }

    fn connect_docker(&self) -> Option<Docker> {
        if self.docker_socket.starts_with("unix://") || self.docker_socket.starts_with('/') {
            let path = self
                .docker_socket
                .strip_prefix("unix://")
                .unwrap_or(&self.docker_socket);
            Docker::connect_with_unix(path, 5, bollard::API_DEFAULT_VERSION).ok()
        } else {
            Docker::connect_with_local_defaults().ok()
        }
    }

    async fn probe_docker_version(&self) -> Option<String> {
        let docker = self.connect_docker()?;
        let version = docker.version().await.ok()?;
        version.version
    }

    async fn probe_container_summary(&self) -> ContainerSummary {
        let Some(docker) = self.connect_docker() else {
            return ContainerSummary::default();
        };

        let opts = ListContainersOptions::<String> {
            all: true,
            ..Default::default()
        };

        let Ok(containers) = docker.list_containers(Some(opts)).await else {
            return ContainerSummary::default();
        };

        let mut summary = ContainerSummary {
            total: containers.len() as u32,
            ..Default::default()
        };

        for container in containers {
            match container.state.as_deref() {
                Some("running") => summary.running += 1,
                Some("paused") => summary.paused += 1,
                _ => summary.stopped += 1,
            }
        }

        summary
    }
}
