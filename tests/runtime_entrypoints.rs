//! Subprocess coverage for the runtime entry points: server, MCP service,
//! and the MCP supervisor (build/swap/watchdog paths).

use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use obolargus_server::config::AppConfig;
use obolargus_server::connect_database;
use obolargus_server::mcp::config::TEST_LOCAL_TOKEN;
use obolargus_server::tasks::warn_when_scheduled_tasks_disabled;
use serde_json::Value;

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.local_addr().expect("addr").port()
}

fn wait_for_port(port: u16, timeout: Duration) -> bool {
    let addr = format!("127.0.0.1:{port}");
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if TcpStream::connect_timeout(
            &addr.parse().expect("socket addr"),
            Duration::from_millis(100),
        )
        .is_ok()
        {
            return true;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    false
}

fn wait_child(child: &mut Child, timeout: Duration) -> Option<ExitStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return Some(status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn signal(pid: u32, signal_number: &str) {
    let status = Command::new("kill")
        .args([signal_number, &pid.to_string()])
        .status()
        .expect("kill");
    assert!(status.success(), "kill {signal_number} {pid} failed");
}

fn temp_root(label: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "obo-runtime-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).expect("temp root");
    root
}

fn valid_mcp_env(command: &mut Command, port: u16) {
    command
        .env("AUTH_ENABLED", "true")
        .env("JWT_SECRET", "test-jwt-secret-that-is-at-least-32-bytes")
        .env("GOOGLE_CLIENT_ID", "test-client")
        .env("PRIMARY_OWNER_EMAIL", "alice@example.com")
        .env("GOOGLE_ALLOWED_EMAILS", "")
        .env("DATABASE_URL", "postgres://user:pass@127.0.0.1:1/obolargus")
        .env("MCP_LOCAL_TOKEN", TEST_LOCAL_TOKEN)
        .env("MCP_LOCAL_ACTOR_EMAIL", "alice@example.com")
        .env("MCP_HOST", "127.0.0.1")
        .env("MCP_PORT", port.to_string())
        .env("MCP_ALLOW_PUBLIC_BIND", "false")
        .env("CHARLES_SCHWAB_CLIENT_ID", "")
        .env("CHARLES_SCHWAB_CLIENT_SECRET", "")
        .env("MARKET_DATA_SOURCES", "[]")
        .env("RUST_LOG", "error");
}

#[test]
fn mcp_service_binary_serves_health_and_exits_on_sigterm() {
    let port = free_port();
    let mut command = Command::new(env!("CARGO_BIN_EXE_obolargus-mcp"));
    valid_mcp_env(&mut command, port);
    let mut child = command
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn obolargus-mcp");
    let pid = child.id();
    assert!(wait_for_port(port, Duration::from_secs(10)), "mcp listener");
    std::thread::sleep(Duration::from_millis(100));
    signal(pid, "-TERM");
    let status = wait_child(&mut child, Duration::from_secs(10)).expect("mcp exits");
    assert!(status.success(), "mcp exit status {status:?}");
}

#[test]
fn mcp_service_binary_fails_fast_on_invalid_database_and_sources() {
    let mut bad_db = Command::new(env!("CARGO_BIN_EXE_obolargus-mcp"));
    valid_mcp_env(&mut bad_db, free_port());
    bad_db.env("DATABASE_URL", "not-a-valid-url");
    let output = bad_db
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("run invalid db");
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("DATABASE_URL"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let mut bad_sources = Command::new(env!("CARGO_BIN_EXE_obolargus-mcp"));
    valid_mcp_env(&mut bad_sources, free_port());
    bad_sources.env("MARKET_DATA_SOURCES", "not json");
    let output = bad_sources
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("run invalid sources");
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("market data config"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn server_binary_serves_health_scheduler_and_exits_on_sigint() {
    let port = free_port();
    let mut child = Command::new(env!("CARGO_BIN_EXE_obolargus-server"))
        .env("APP_HOST", "127.0.0.1")
        .env("APP_PORT", port.to_string())
        .env("AUTH_ENABLED", "false")
        .env("ALLOW_UNAUTHENTICATED", "true")
        .env("JWT_SECRET", "")
        .env("GOOGLE_CLIENT_ID", "")
        .env("PRIMARY_OWNER_EMAIL", "")
        .env("DATABASE_URL", "")
        .env("RUN_SCHEDULED_TASKS", "true")
        .env("AUTOMATION_ENABLED", "true")
        .env("MORPHEUS_ENABLED", "false")
        .env("CHARLES_SCHWAB_CLIENT_ID", "")
        .env("CHARLES_SCHWAB_CLIENT_SECRET", "")
        .env("MARKET_DATA_SOURCES", "[]")
        .env("DATA_LOAD_STALE_AFTER_SECONDS", "60")
        .env("RUST_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn obolargus-server");
    let pid = child.id();
    assert!(
        wait_for_port(port, Duration::from_secs(15)),
        "server listener"
    );
    std::thread::sleep(Duration::from_millis(200));
    signal(pid, "-INT");
    let status = wait_child(&mut child, Duration::from_secs(10)).expect("server exits");
    assert!(
        status.success() || status.code().is_none(),
        "server should shut down cleanly or on signal: {status:?}"
    );

    let disabled = AppConfig {
        run_scheduled_tasks: false,
        ..AppConfig::default()
    };
    warn_when_scheduled_tasks_disabled(&disabled);
}

#[test]
fn connect_database_handles_missing_and_unreachable_urls() {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    runtime.block_on(async {
        assert!(connect_database(None).await.is_none());
        assert!(
            connect_database(Some("postgres://user:pass@127.0.0.1:1/obolargus"))
                .await
                .is_none()
        );
    });
}

fn write_fake_cargo(root: &Path) -> PathBuf {
    let bin_dir = root.join("fake-bin");
    std::fs::create_dir_all(&bin_dir).expect("fake bin");
    let script = r#"#!/bin/sh
set -e
mkdir -p target/debug
cat > target/debug/obolargus-mcp <<'PY'
#!/usr/bin/env python3
import os, signal, socket, sys
if "--check-config" in sys.argv:
    print("configuration ok")
    sys.exit(0)
host = os.environ.get("MCP_HOST", "127.0.0.1")
port = int(os.environ.get("MCP_PORT", "8090"))
server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind((host, port))
server.listen(8)
server.settimeout(0.05)
running = True
def stop(*_args):
    global running
    running = False
signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)
while running:
    try:
        conn, _ = server.accept()
    except socket.timeout:
        continue
    except OSError:
        break
    try:
        conn.recv(4096)
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
    finally:
        conn.close()
server.close()
PY
chmod +x target/debug/obolargus-mcp
exit 0
"#;
    let cargo = bin_dir.join("cargo");
    std::fs::write(&cargo, script).expect("write fake cargo");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cargo, std::fs::Permissions::from_mode(0o755))
            .expect("chmod cargo");
    }
    bin_dir
}

#[test]
fn supervisor_binary_builds_starts_health_checks_and_stops_fake_service() {
    let root = temp_root("supervisor");
    let fake_bin = write_fake_cargo(&root);
    let port = free_port();
    let path = format!(
        "{}:{}",
        fake_bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let mut child = Command::new(env!("CARGO_BIN_EXE_obolargus-mcp-supervisor"))
        .env("OBO_REPO_ROOT", &root)
        .env("MCP_HOST", "127.0.0.1")
        .env("MCP_PORT", port.to_string())
        .env("MCP_HOT_RELOAD", "false")
        .env("PATH", path)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn supervisor");
    let pid = child.id();
    let status_path = root.join("logs/mcp-service/status.json");
    let deadline = Instant::now() + Duration::from_secs(15);
    let ready = loop {
        if let Ok(text) = std::fs::read_to_string(&status_path)
            && let Ok(status) = serde_json::from_str::<Value>(&text)
            && status["state"] == "ready"
        {
            break true;
        }
        if let Some(status) = child.try_wait().expect("try_wait") {
            panic!("supervisor exited early: {status:?}");
        }
        if Instant::now() >= deadline {
            break false;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    if !ready {
        let _ = child.kill();
        let output = child.wait_with_output().expect("wait supervisor");
        panic!(
            "supervisor never became ready: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let ready_status: Value =
        serde_json::from_str(&std::fs::read_to_string(&status_path).expect("status"))
            .expect("status json");
    assert!(ready_status["active_version"].as_str().is_some());
    assert!(ready_status["service_pid"].as_u64().is_some());
    assert_eq!(ready_status["last_build_ok"], true);
    assert!(root.join("logs/mcp-service/service.pid").is_file());

    signal(pid, "-TERM");
    let status = wait_child(&mut child, Duration::from_secs(20)).expect("supervisor exits");
    assert!(status.success(), "supervisor exit status {status:?}");
    let stopped: Value =
        serde_json::from_str(&std::fs::read_to_string(&status_path).expect("final status"))
            .expect("final status json");
    assert_eq!(stopped["state"], "stopped");
    assert!(!root.join("logs/mcp-service/supervisor.pid").exists());
    std::fs::remove_dir_all(&root).ok();
}
