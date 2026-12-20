use std::time::{Duration, Instant};

use crate::protocol::host::HostCommand;
use crate::protocol::{
    AgentMessage, ControlMessage, ERROR_CODE_INTERNAL_ERROR, PROTOCOL_VERSION, RpcCommand, RpcResult,
};
use futures_util::{SinkExt, StreamExt};
use rand::RngExt;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

use crate::config::AgentConfig;
use crate::docker::DockerManager;
use crate::host::{self, PtySessionManager};
use crate::telemetry::TelemetryCollector;

const PING_INTERVAL: Duration = Duration::from_secs(20);
const PONG_TIMEOUT: Duration = Duration::from_secs(15);
const INITIAL_BACKOFF_SECS: u64 = 1;
const MAX_BACKOFF_SECS: u64 = 30;
const OUTBOUND_CHANNEL_CAPACITY: usize = 256;

pub async fn run(cfg: AgentConfig) {
    let mut backoff_secs = INITIAL_BACKOFF_SECS;

    loop {
        let connected_at = Instant::now();
        let outcome = run_single_session(&cfg).await;

        match outcome {
            SessionOutcome::Shutdown => {
                tracing::info!("received shutdown signal, exiting agent loop");
                break;
            }
            SessionOutcome::ProtocolMismatch => {
                tracing::error!(
                    protocol_version = PROTOCOL_VERSION,
                    "control plane rejected agent due to protocol version mismatch; retrying after max backoff"
                );
                backoff_secs = MAX_BACKOFF_SECS;
            }
            SessionOutcome::Disconnected(reason) => {
                if connected_at.elapsed() > Duration::from_secs(30) {
                    backoff_secs = INITIAL_BACKOFF_SECS;
                }
                tracing::warn!(%reason, next_retry_secs = backoff_secs, "agent connection closed");
            }
        }

        let jitter_ms: u64 = rand::rng().random_range(0..=(backoff_secs * 1000));
        let delay = Duration::from_millis(jitter_ms.max(250));

        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("received Ctrl-C during reconnect backoff, exiting");
                break;
            }
            _ = tokio::time::sleep(delay) => {}
        }

        backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
    }
}

enum SessionOutcome {
    Shutdown,
    ProtocolMismatch,
    Disconnected(String),
}

async fn run_single_session(cfg: &AgentConfig) -> SessionOutcome {
    let mut request = match cfg.control_plane_url.as_str().into_client_request() {
        Ok(req) => req,
        Err(error) => {
            return SessionOutcome::Disconnected(format!("invalid control-plane URL: {error}"));
        }
    };

    let auth_header = match HeaderValue::from_str(&format!("Bearer {}", cfg.token)) {
        Ok(val) => val,
        Err(error) => {
            return SessionOutcome::Disconnected(format!("invalid bearer token: {error}"));
        }
    };
    request
        .headers_mut()
        .insert(tokio_tungstenite::tungstenite::http::header::AUTHORIZATION, auth_header);

    tracing::info!(url = %cfg.control_plane_url, "connecting to control plane");

    let (ws_stream, _) = match connect_async(request).await {
        Ok(pair) => pair,
        Err(error) => {
            return SessionOutcome::Disconnected(format!("websocket connect failed: {error}"));
        }
    };

    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    let mut telemetry = TelemetryCollector::new(cfg.docker_socket.clone(), cfg.server_name.clone());
    let host_info = telemetry.collect_host_info().await;

    let hello = AgentMessage::Hello {
        protocol_version: PROTOCOL_VERSION,
        agent_version: env!("CARGO_PKG_VERSION").to_owned(),
        host: host_info,
    };

    let hello_json = match serde_json::to_string(&hello) {
        Ok(json) => json,
        Err(error) => {
            return SessionOutcome::Disconnected(format!("failed to serialize Hello: {error}"));
        }
    };

    if let Err(error) = ws_tx.send(Message::Text(hello_json.into())).await {
        return SessionOutcome::Disconnected(format!("failed to send Hello: {error}"));
    }

    let welcome = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(frame) = ws_rx.next().await {
            match frame {
                Ok(Message::Text(text)) => {
                    if let Ok(ControlMessage::Welcome {
                        server_id,
                        heartbeat_interval_secs,
                    }) = serde_json::from_str::<ControlMessage>(&text)
                    {
                        return Ok((server_id, heartbeat_interval_secs));
                    }
                }
                Ok(Message::Close(Some(frame))) if u16::from(frame.code) == 4002 => {
                    return Err(SessionOutcome::ProtocolMismatch);
                }
                Ok(Message::Close(frame)) => {
                    return Err(SessionOutcome::Disconnected(format!(
                        "closed before Welcome: {frame:?}"
                    )));
                }
                Err(error) => {
                    return Err(SessionOutcome::Disconnected(format!(
                        "read error before Welcome: {error}"
                    )));
                }
                _ => {}
            }
        }
        Err(SessionOutcome::Disconnected("stream ended before Welcome".to_owned()))
    })
    .await;

    let (server_id, heartbeat_secs) = match welcome {
        Ok(Ok(pair)) => pair,
        Ok(Err(outcome)) => return outcome,
        Err(_) => {
            return SessionOutcome::Disconnected("timed out waiting for Welcome".to_owned());
        }
    };

    let heartbeat_interval = Duration::from_secs(heartbeat_secs.max(2));
    tracing::info!(%server_id, heartbeat_secs, "handshake complete; streaming telemetry");

    let (out_tx, mut out_rx) = mpsc::channel::<AgentMessage>(OUTBOUND_CHANNEL_CAPACITY);
    let pty_manager = PtySessionManager::default();
    let docker_manager = DockerManager::new(cfg.docker_socket.clone());

    // Send an immediate first heartbeat so UI metrics populate right away.
    let initial_metrics = telemetry.collect_metrics().await;
    let _ = out_tx
        .send(AgentMessage::Heartbeat {
            metrics: initial_metrics,
        })
        .await;

    let mut heartbeat_tick = tokio::time::interval(heartbeat_interval);
    heartbeat_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat_tick.tick().await;

    let mut ping_tick = tokio::time::interval(PING_INTERVAL);
    ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping_tick.tick().await;

    let mut awaiting_pong_since: Option<Instant> = None;

    let outcome = loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                let _ = ws_tx.send(Message::Close(None)).await;
                break SessionOutcome::Shutdown;
            }
            _ = heartbeat_tick.tick() => {
                let metrics = telemetry.collect_metrics().await;
                if out_tx.try_send(AgentMessage::Heartbeat { metrics }).is_err() {
                    tracing::debug!("outbound queue full; dropping heartbeat tick");
                }
            }
            _ = ping_tick.tick() => {
                if let Some(sent_at) = awaiting_pong_since
                    && sent_at.elapsed() >= PONG_TIMEOUT
                {
                    break SessionOutcome::Disconnected("keepalive pong timeout".to_owned());
                }
                if ws_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break SessionOutcome::Disconnected("failed to send keepalive ping".to_owned());
                }
                awaiting_pong_since.get_or_insert_with(Instant::now);
            }
            Some(msg) = out_rx.recv() => {
                match serde_json::to_string(&msg) {
                    Ok(json) => {
                        if ws_tx.send(Message::Text(json.into())).await.is_err() {
                            break SessionOutcome::Disconnected("websocket write failed".to_owned());
                        }
                    }
                    Err(error) => {
                        tracing::error!(%error, "failed to serialize AgentMessage");
                    }
                }
            }
            incoming = ws_rx.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        dispatch_control_message(
                            &text,
                            &out_tx,
                            &pty_manager,
                            &docker_manager,
                            &cfg.docker_socket,
                            cfg.server_name.clone(),
                        );
                    }
                    Some(Ok(Message::Pong(_))) => {
                        awaiting_pong_since = None;
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if ws_tx.send(Message::Pong(payload)).await.is_err() {
                            break SessionOutcome::Disconnected("failed to reply pong".to_owned());
                        }
                    }
                    Some(Ok(Message::Close(Some(frame)))) if u16::from(frame.code) == 4002 => {
                        break SessionOutcome::ProtocolMismatch;
                    }
                    Some(Ok(Message::Close(frame))) => {
                        break SessionOutcome::Disconnected(format!("server closed socket: {frame:?}"));
                    }
                    None => {
                        break SessionOutcome::Disconnected("websocket stream ended".to_owned());
                    }
                    Some(Ok(_)) => {}
                    Some(Err(error)) => {
                        break SessionOutcome::Disconnected(format!("websocket read error: {error}"));
                    }
                }
            }
        }
    };

    pty_manager.close_all();
    docker_manager.close_all();
    outcome
}

fn dispatch_control_message(
    raw: &str,
    out_tx: &mpsc::Sender<AgentMessage>,
    pty_manager: &PtySessionManager,
    docker_manager: &DockerManager,
    docker_socket: &str,
    server_name: Option<String>,
) {
    let msg: ControlMessage = match serde_json::from_str(raw) {
        Ok(msg) => msg,
        Err(error) => {
            tracing::warn!(%error, "ignoring malformed ControlMessage");
            return;
        }
    };

    match msg {
        ControlMessage::Welcome { .. } => {}
        ControlMessage::StreamInput { stream_id, data } => {
            if !docker_manager.write_input(&stream_id, &data) {
                pty_manager.write_input(&stream_id, &data);
            }
        }
        ControlMessage::StreamResize { stream_id, resize } => {
            if !docker_manager.resize(&stream_id, resize) {
                pty_manager.resize(&stream_id, resize);
            }
        }
        ControlMessage::StreamClose { stream_id } => {
            docker_manager.close(&stream_id);
            pty_manager.close(&stream_id);
        }
        ControlMessage::RpcRequest { request_id, command } => {
            let out_tx = out_tx.clone();
            let pty_manager = pty_manager.clone();
            let docker_manager = docker_manager.clone();
            let docker_socket = docker_socket.to_owned();

            tokio::spawn(async move {
                let result = execute_rpc(
                    *command,
                    &out_tx,
                    &pty_manager,
                    &docker_manager,
                    docker_socket,
                    server_name,
                )
                .await;

                let _ = out_tx.send(AgentMessage::RpcResponse { request_id, result }).await;
            });
        }
    }
}

async fn execute_rpc(
    command: RpcCommand,
    out_tx: &mpsc::Sender<AgentMessage>,
    pty_manager: &PtySessionManager,
    docker_manager: &DockerManager,
    docker_socket: String,
    server_name: Option<String>,
) -> RpcResult {
    match command {
        RpcCommand::Host(host_cmd) => match host_cmd {
            HostCommand::GetHostInfo => {
                let mut collector = TelemetryCollector::new(docker_socket, server_name);
                RpcResult::ok(collector.collect_host_info().await)
            }
            HostCommand::ListSystemdUnits => host::list_systemd_units().await,
            HostCommand::SystemdAction { unit, op } => host::run_systemd_action(&unit, op).await,
            HostCommand::OpenHostShell {
                stream_id,
                shell,
                cols,
                rows,
            } => pty_manager.open_shell(stream_id, shell, cols, rows, out_tx.clone()),
            HostCommand::Reboot => host::trigger_reboot().await,
        },
        RpcCommand::Docker(docker_cmd) => docker_manager.execute(docker_cmd, out_tx.clone()).await,
        RpcCommand::Paas(_) => RpcResult::err(
            ERROR_CODE_INTERNAL_ERROR,
            "PaaS deployment commands are not yet implemented in this agent version.",
        ),
    }
}
