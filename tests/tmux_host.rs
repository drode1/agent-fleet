//! `agent-fleet host` picks its pane backend from the machine's `fleet.toml`: the default asks
//! for herdr's socket, `[pane] backend = "tmux"` starts without one.
use std::process::Command;

fn host(args: &[&str], data: &std::path::Path, config: &std::path::Path) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_agent-fleet"))
        .arg("host")
        .args(args)
        .env("AGENT_FLEET_HOME", data)
        .env("AGENT_FLEET_CONFIG_DIR", config)
        .env_remove("HERDR_SOCKET_PATH")
        .env_remove("HERDR_SESSION")
        .output()
        .unwrap();
    assert!(!out.status.success());
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn herdr_is_the_default_backend_and_wants_a_socket() {
    let data = tempfile::tempdir().unwrap();
    let config = tempfile::tempdir().unwrap();
    let err = host(&["--session", "t"], data.path(), config.path());
    assert!(err.contains("--herdr-socket"), "{err}");
}

#[test]
fn a_tmux_backend_starts_the_host_without_a_herdr_socket() {
    let data = tempfile::tempdir().unwrap();
    let config = tempfile::tempdir().unwrap();
    std::fs::write(
        config.path().join("fleet.toml"),
        "[pane]\nbackend = \"tmux\"\n",
    )
    .unwrap();
    let err = host(&["--session", "t"], data.path(), config.path());
    // Past backend selection: the next thing it wants is the hub token, not a socket.
    assert!(!err.contains("--herdr-socket"), "{err}");
    assert!(err.contains("token"), "{err}");
}
