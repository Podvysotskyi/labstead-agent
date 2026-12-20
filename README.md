# Labstead Agent (`labstead-agent`)

Lightweight, outbound-only Rust server agent binary (`labstead-agent`) deployed natively via `systemd` on each managed homelab Linux server.

Connects outbound over WebSocket (`/ws/agent`) to `labstead-panel` to stream host telemetry (`sysinfo`), manage `systemd` units, open interactive PTY host shells (`portable-pty`), and execute Portainer-grade Docker operations (`bollard`).

## Development

```bash
# Show CLI flags & environment variables
cargo run -- --help

# Connect to a local labstead-panel instance
cargo run -- --control-plane-url "ws://127.0.0.1:8000/ws/agent" --token "<server-token>"

# Verification
cargo fmt --all --check && cargo clippy --all-targets -- -D warnings && cargo test
```

See the root Labstead repository (`docs/agent-protocol.md`) for the canonical Control Plane ↔ Agent wire protocol contract.
