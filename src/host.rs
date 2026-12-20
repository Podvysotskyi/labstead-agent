use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::protocol::host::{SystemdAction, SystemdUnit, TerminalResize, is_valid_systemd_unit};
use crate::protocol::{
    AgentMessage, ERROR_CODE_EXECUTION_FAILED, ERROR_CODE_INTERNAL_ERROR, ERROR_CODE_INVALID_INPUT, RpcResult,
    StreamChannel,
};
use portable_pty::{Child, CommandBuilder, MasterPty, PtySize, native_pty_system};
use serde_json::json;
use tokio::process::Command;
use tokio::sync::mpsc;

pub async fn list_systemd_units() -> RpcResult {
    let output = match Command::new("systemctl")
        .args([
            "list-units",
            "--type=service",
            "--all",
            "--no-pager",
            "--no-legend",
            "--plain",
        ])
        .output()
        .await
    {
        Ok(output) => output,
        Err(error) => {
            return RpcResult::err(
                ERROR_CODE_EXECUTION_FAILED,
                format!("Failed to execute systemctl: {error}"),
            );
        }
    };

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        return RpcResult::err(
            ERROR_CODE_EXECUTION_FAILED,
            if stderr.is_empty() {
                format!("systemctl exited with status {:?}", output.status.code())
            } else {
                stderr
            },
        );
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let units = parse_systemd_units_output(&stdout);

    RpcResult::ok(units)
}

pub async fn run_systemd_action(unit: &str, op: SystemdAction) -> RpcResult {
    if !is_valid_systemd_unit(unit) {
        return RpcResult::err(ERROR_CODE_INVALID_INPUT, format!("Invalid systemd unit name: {unit}"));
    }

    let verb = match op {
        SystemdAction::Start => "start",
        SystemdAction::Stop => "stop",
        SystemdAction::Restart => "restart",
        SystemdAction::Reload => "reload",
    };

    let output = match Command::new("systemctl").args([verb, unit]).output().await {
        Ok(output) => output,
        Err(error) => {
            return RpcResult::err(
                ERROR_CODE_EXECUTION_FAILED,
                format!("Failed to execute systemctl {verb}: {error}"),
            );
        }
    };

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        return RpcResult::err(
            ERROR_CODE_EXECUTION_FAILED,
            if stderr.is_empty() {
                format!("systemctl {verb} {unit} failed")
            } else {
                stderr
            },
        );
    }

    RpcResult::ok(json!({ "unit": unit, "action": verb }))
}

pub async fn trigger_reboot() -> RpcResult {
    tokio::spawn(async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let status = Command::new("systemctl").arg("reboot").status().await;
        if let Err(error) = status {
            tracing::error!(%error, "failed to invoke systemctl reboot");
        }
    });

    RpcResult::ok(json!({ "scheduled": true }))
}

pub fn parse_systemd_units_output(stdout: &str) -> Vec<SystemdUnit> {
    stdout
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                return None;
            }
            let mut parts = trimmed.split_whitespace();
            let name = parts.next()?.to_owned();
            let load_state = parts.next()?.to_owned();
            let active_state = parts.next()?.to_owned();
            let sub_state = parts.next()?.to_owned();
            let description = parts.collect::<Vec<_>>().join(" ");

            Some(SystemdUnit {
                name,
                load_state,
                active_state,
                sub_state,
                description,
            })
        })
        .collect()
}

struct PtySession {
    master: Box<dyn MasterPty + Send>,
    writer: Box<dyn Write + Send>,
    child: Box<dyn Child + Send + Sync>,
}

#[derive(Clone, Default)]
pub struct PtySessionManager {
    sessions: Arc<Mutex<HashMap<String, PtySession>>>,
}

impl PtySessionManager {
    pub fn open_shell(
        &self,
        stream_id: String,
        requested_shell: Option<String>,
        cols: u16,
        rows: u16,
        out_tx: mpsc::Sender<AgentMessage>,
    ) -> RpcResult {
        let shell_bin = resolve_shell(requested_shell.as_deref());
        let pty_system = native_pty_system();
        let size = PtySize {
            rows: rows.clamp(5, 200),
            cols: cols.clamp(20, 400),
            pixel_width: 0,
            pixel_height: 0,
        };

        let pair = match pty_system.openpty(size) {
            Ok(pair) => pair,
            Err(error) => {
                return RpcResult::err(ERROR_CODE_INTERNAL_ERROR, format!("Failed to open PTY: {error}"));
            }
        };

        let mut cmd = CommandBuilder::new(&shell_bin);
        cmd.env("TERM", "xterm-256color");
        if let Ok(home) = std::env::var("HOME") {
            cmd.cwd(home);
        }

        let child = match pair.slave.spawn_command(cmd) {
            Ok(child) => child,
            Err(error) => {
                return RpcResult::err(
                    ERROR_CODE_EXECUTION_FAILED,
                    format!("Failed to spawn shell {shell_bin}: {error}"),
                );
            }
        };
        drop(pair.slave);

        let mut reader = match pair.master.try_clone_reader() {
            Ok(reader) => reader,
            Err(error) => {
                return RpcResult::err(
                    ERROR_CODE_INTERNAL_ERROR,
                    format!("Failed to clone PTY reader: {error}"),
                );
            }
        };

        let writer = match pair.master.take_writer() {
            Ok(writer) => writer,
            Err(error) => {
                return RpcResult::err(
                    ERROR_CODE_INTERNAL_ERROR,
                    format!("Failed to acquire PTY writer: {error}"),
                );
            }
        };

        {
            let mut guard = self.sessions.lock().expect("pty sessions lock poisoned");
            guard.insert(
                stream_id.clone(),
                PtySession {
                    master: pair.master,
                    writer,
                    child,
                },
            );
        }

        let sessions_ref = Arc::clone(&self.sessions);
        let reader_stream_id = stream_id.clone();

        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        let data = String::from_utf8_lossy(&buf[..n]).into_owned();
                        if out_tx
                            .blocking_send(AgentMessage::StreamChunk {
                                stream_id: reader_stream_id.clone(),
                                channel: StreamChannel::Pty,
                                data,
                            })
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }

            let exit_code = {
                let mut guard = sessions_ref.lock().expect("pty sessions lock poisoned");
                guard.remove(&reader_stream_id).and_then(|mut session| {
                    session
                        .child
                        .try_wait()
                        .ok()
                        .flatten()
                        .map(|status| status.exit_code() as i32)
                })
            };

            let _ = out_tx.blocking_send(AgentMessage::StreamClosed {
                stream_id: reader_stream_id,
                exit_code,
                error: None,
            });
        });

        RpcResult::ok(json!({ "stream_id": stream_id, "shell": shell_bin }))
    }

    pub fn write_input(&self, stream_id: &str, data: &str) {
        let mut guard = self.sessions.lock().expect("pty sessions lock poisoned");
        if let Some(session) = guard.get_mut(stream_id) {
            let _ = session.writer.write_all(data.as_bytes());
            let _ = session.writer.flush();
        }
    }

    pub fn resize(&self, stream_id: &str, resize: TerminalResize) {
        let guard = self.sessions.lock().expect("pty sessions lock poisoned");
        if let Some(session) = guard.get(stream_id) {
            let _ = session.master.resize(PtySize {
                rows: resize.rows.clamp(5, 200),
                cols: resize.cols.clamp(20, 400),
                pixel_width: 0,
                pixel_height: 0,
            });
        }
    }

    pub fn close(&self, stream_id: &str) {
        let mut guard = self.sessions.lock().expect("pty sessions lock poisoned");
        if let Some(mut session) = guard.remove(stream_id) {
            let _ = session.child.kill();
        }
    }

    pub fn close_all(&self) {
        let mut guard = self.sessions.lock().expect("pty sessions lock poisoned");
        for (_, mut session) in guard.drain() {
            let _ = session.child.kill();
        }
    }
}

fn resolve_shell(requested: Option<&str>) -> String {
    const ALLOWED_SHELLS: [&str; 6] = [
        "/bin/bash",
        "/bin/zsh",
        "/bin/sh",
        "/usr/bin/bash",
        "/usr/bin/zsh",
        "/usr/bin/fish",
    ];

    if let Some(shell) = requested
        && ALLOWED_SHELLS.contains(&shell)
        && std::path::Path::new(shell).exists()
    {
        return shell.to_owned();
    }

    if let Ok(env_shell) = std::env::var("SHELL")
        && std::path::Path::new(&env_shell).exists()
    {
        return env_shell;
    }

    if std::path::Path::new("/bin/bash").exists() {
        "/bin/bash".to_owned()
    } else {
        "/bin/sh".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_systemctl_units() {
        let raw = "\
docker.service loaded active running Docker Application Container Engine
labstead-agent.service loaded active running Labstead Homelab Agent
nginx.service loaded inactive dead A high performance web server
";
        let units = parse_systemd_units_output(raw);
        assert_eq!(units.len(), 3);
        assert_eq!(units[0].name, "docker.service");
        assert_eq!(units[0].active_state, "active");
        assert_eq!(units[0].sub_state, "running");
        assert_eq!(units[0].description, "Docker Application Container Engine");
        assert_eq!(units[2].name, "nginx.service");
        assert_eq!(units[2].active_state, "inactive");
    }

    #[tokio::test]
    async fn systemd_action_rejects_shell_metacharacters() {
        let res = run_systemd_action("docker.service; rm -rf /", SystemdAction::Restart).await;
        match res {
            RpcResult::Err { code, .. } => assert_eq!(code, ERROR_CODE_INVALID_INPUT),
            RpcResult::Ok { .. } => panic!("expected invalid_input error"),
        }
    }
}
