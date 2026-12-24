//! `obolargus-mcp-supervisor` binary: detached dev supervisor for the
//! standalone MCP service (spec 048).
//!
//! Watches the MCP and shared core sources, coalesces rapid edits, builds a
//! candidate `obolargus-mcp` binary, swaps it in gracefully, and restores
//! the last-good version when a candidate fails to start. Runtime state lives
//! under gitignored `logs/mcp-service/` (pids, status.json) with the service
//! log in `logs/mcp.log`.
//!
//! Modes: default watch + build + swap; `--no-reload` builds/starts once and
//! only watchdog-restarts the active version (FR-015, no source watcher).

#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use obolargus_server::mcp::config::hot_reload_enabled_from_env;
use obolargus_server::mcp::service::BUILD_ID_ENV;
use obolargus_server::mcp::supervisor::{
    ServiceOps, Supervisor, SupervisorStatus, sanitize_error, supervise, watch_hash, write_status,
};

/// Poll cadence for source snapshots (~500 ms per contract).
const POLL: Duration = Duration::from_millis(500);
/// Debounce window coalescing rapid edits (~750 ms per contract).
const DEBOUNCE: Duration = Duration::from_millis(750);
/// Bound for a candidate to become healthy after start.
const START_TIMEOUT: Duration = Duration::from_secs(10);
/// Bound for a graceful stop before escalating.
const STOP_TIMEOUT: Duration = Duration::from_secs(5);

/// Source paths watched for changes: MCP code, shared domain code, and the
/// manifests that alter the build graph. Tests and `target/` are excluded.
fn watched_paths() -> Vec<PathBuf> {
    [
        "obolargus_server/src",
        "obolargus_core/src",
        "obolargus_server/Cargo.toml",
        "obolargus_core/Cargo.toml",
        "Cargo.toml",
        "Cargo.lock",
    ]
    .iter()
    .map(PathBuf::from)
    .collect()
}

/// True when the loopback `/health` endpoint answers 200.
async fn health_ok(host: &str, port: u16) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Ok(mut stream) = tokio::net::TcpStream::connect((host, port)).await else {
        return false;
    };
    let request =
        format!("GET /health HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n");
    if stream.write_all(request.as_bytes()).await.is_err() {
        return false;
    }
    let mut buffer = [0u8; 128];
    match stream.read(&mut buffer).await {
        Ok(n) => String::from_utf8_lossy(&buffer[..n]).starts_with("HTTP/1.1 200"),
        Err(_) => false,
    }
}

/// Production process/build operations driven by the reload state machine.
struct RealOps {
    root: PathBuf,
    runtime_dir: PathBuf,
    active_dir: PathBuf,
    host: String,
    port: u16,
}

impl RealOps {
    fn new(root: PathBuf, host: String, port: u16) -> Self {
        let runtime_dir = root.join("logs/mcp-service");
        let active_dir = root.join("target/mcp-active");
        Self {
            root,
            runtime_dir,
            active_dir,
            host,
            port,
        }
    }

    fn pid_file(&self) -> PathBuf {
        self.runtime_dir.join("service.pid")
    }

    fn read_service_pid(&self) -> Option<u32> {
        std::fs::read_to_string(self.pid_file())
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    /// Keeps only the newest two candidate binaries (active + last-good).
    fn prune_active(&self) {
        let Ok(entries) = std::fs::read_dir(&self.active_dir) else {
            return;
        };
        let mut candidates: Vec<(std::time::SystemTime, PathBuf)> = entries
            .filter_map(|entry| entry.ok())
            .map(|entry| {
                let time = entry
                    .metadata()
                    .and_then(|meta| meta.modified())
                    .unwrap_or(std::time::UNIX_EPOCH);
                (time, entry.path())
            })
            .collect();
        candidates.sort_by_key(|(time, _)| std::cmp::Reverse(*time));
        for (_, path) in candidates.into_iter().skip(2) {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[async_trait::async_trait]
impl ServiceOps for RealOps {
    async fn build(&self) -> Result<String, String> {
        let status = tokio::process::Command::new("cargo")
            .args(["build", "-p", "obolargus-server", "--bin", "obolargus-mcp"])
            .current_dir(&self.root)
            .status()
            .await
            .map_err(|error| format!("cargo build failed to start: {error}"))?;
        if !status.success() {
            return Err(format!("cargo build failed ({status})"));
        }
        let source = self.root.join("target/debug/obolargus-mcp");
        let metadata =
            std::fs::metadata(&source).map_err(|error| format!("built binary missing: {error}"))?;
        let mtime = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let build_id = format!("b{mtime}-{stamp}");
        std::fs::create_dir_all(&self.active_dir)
            .map_err(|error| format!("active dir: {error}"))?;
        let target = self.active_dir.join(format!("obolargus-mcp-{build_id}"));
        // Unique build ids guarantee this never overwrites the executable
        // currently running (which would fail with ETXTBSY).
        std::fs::copy(&source, &target).map_err(|error| format!("candidate copy: {error}"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755));
        }
        Ok(build_id)
    }

    async fn preflight(&self, build_id: &str) -> Result<(), String> {
        let binary = self.active_dir.join(format!("obolargus-mcp-{build_id}"));
        if !binary.is_file() {
            return Err(format!("candidate binary missing: {}", binary.display()));
        }
        let output = tokio::process::Command::new(&binary)
            .arg("--check-config")
            .current_dir(&self.root)
            .output()
            .await
            .map_err(|error| format!("candidate preflight failed to start: {error}"))?;
        if output.status.success() {
            Ok(())
        } else {
            Err(format!("candidate preflight failed ({})", output.status))
        }
    }

    async fn start(&self, build_id: &str) -> Result<(), String> {
        // Never leave an old listener behind: graceful stop first.
        self.stop().await?;
        let binary = self.active_dir.join(format!("obolargus-mcp-{build_id}"));
        if !binary.is_file() {
            return Err(format!("candidate binary missing: {}", binary.display()));
        }
        let mut child = tokio::process::Command::new(&binary)
            .env(BUILD_ID_ENV, build_id)
            .current_dir(&self.root)
            .spawn()
            .map_err(|error| format!("spawn candidate: {error}"))?;
        if let Some(pid) = child.id() {
            let _ = std::fs::create_dir_all(&self.runtime_dir);
            std::fs::write(self.pid_file(), pid.to_string())
                .map_err(|error| format!("service pid write: {error}"))?;
        }
        let deadline = tokio::time::Instant::now() + START_TIMEOUT;
        loop {
            if let Ok(Some(exit)) = child.try_wait() {
                let _ = std::fs::remove_file(self.pid_file());
                return Err(format!("candidate exited during startup ({exit})"));
            }
            if health_ok(&self.host, self.port).await {
                self.prune_active();
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                let _ = std::fs::remove_file(self.pid_file());
                return Err(format!(
                    "candidate not healthy within {}s",
                    START_TIMEOUT.as_secs()
                ));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn stop(&self) -> Result<(), String> {
        let Some(pid) = self.read_service_pid() else {
            return Ok(());
        };
        let _ = tokio::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .await;
        let deadline = tokio::time::Instant::now() + STOP_TIMEOUT;
        loop {
            let alive = tokio::process::Command::new("kill")
                .args(["-0", &pid.to_string()])
                .status()
                .await
                .map(|status| status.success())
                .unwrap_or(false);
            if !alive {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = tokio::process::Command::new("kill")
                    .args(["-KILL", &pid.to_string()])
                    .status()
                    .await;
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let _ = std::fs::remove_file(self.pid_file());
        Ok(())
    }
}

/// Builds the status payload from the state machine plus runtime files.
fn current_status(
    supervisor_pid: u32,
    runtime_dir: &Path,
    state: &str,
    supervisor: &Supervisor<RealOps>,
    hash: &str,
) -> SupervisorStatus {
    let service_pid = std::fs::read_to_string(runtime_dir.join("service.pid"))
        .ok()
        .and_then(|value| value.trim().parse().ok());
    let now = chrono::Utc::now().to_rfc3339();
    SupervisorStatus {
        supervisor_pid,
        service_pid,
        state: state.to_string(),
        active_version: supervisor.active().map(str::to_string),
        previous_version: supervisor.previous().map(str::to_string),
        watched_hash: Some(hash.to_string()),
        last_change_at: Some(now.clone()),
        last_reload_at: Some(now),
        last_build_ok: supervisor.last_build_ok(),
        last_error: supervisor.last_error().map(str::to_string),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let no_reload = args.iter().any(|arg| arg == "--no-reload") || !hot_reload_enabled_from_env();
    if let Err(error) = run(no_reload) {
        eprintln!("[obolargus-mcp-supervisor] {error}");
        std::process::exit(1);
    }
}

fn run(no_reload: bool) -> Result<(), String> {
    dotenvy::dotenv().ok();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    runtime.block_on(supervise_async(no_reload))
}

async fn supervise_async(no_reload: bool) -> Result<(), String> {
    let root = std::env::var("OBO_REPO_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::current_dir().expect("cwd"));
    let host = std::env::var("MCP_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port: u16 = std::env::var("MCP_PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(8090);
    let runtime_dir = root.join("logs/mcp-service");
    std::fs::create_dir_all(&runtime_dir).map_err(|error| format!("runtime dir: {error}"))?;
    std::fs::create_dir_all(root.join("logs")).map_err(|error| format!("logs dir: {error}"))?;
    let status_path = runtime_dir.join("status.json");
    let supervisor_pid = std::process::id();
    let _ = std::fs::write(
        runtime_dir.join("supervisor.pid"),
        supervisor_pid.to_string(),
    );

    let hash = watch_hash(&root, &watched_paths());
    let mut supervisor = Supervisor::new(RealOps::new(root.clone(), host.clone(), port));
    write_status(
        &status_path,
        &current_status(supervisor_pid, &runtime_dir, "starting", &supervisor, &hash),
    )
    .map_err(|error| format!("status write: {error}"))?;

    let watch_root = root.clone();
    let watch = move || watch_hash(&watch_root, &watched_paths());
    let status_for_callback = status_path.clone();
    let runtime_for_callback = runtime_dir.clone();
    let mut on_status = move |sup: &Supervisor<RealOps>, hash: &str| {
        let state = if sup.active().is_some() {
            "ready"
        } else {
            "starting"
        };
        let status = current_status(supervisor_pid, &runtime_for_callback, state, sup, hash);
        if let Err(error) = write_status(&status_for_callback, &status) {
            eprintln!("[obolargus-mcp-supervisor] status write failed: {error}");
        }
    };

    let shutdown = async {
        #[cfg(unix)]
        {
            let mut terminate =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .map_err(|error| format!("sigterm handler: {error}"))?;
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        Ok::<(), String>(())
    };
    let shutdown = async move {
        let _ = shutdown.await;
    };

    if no_reload {
        // One-shot mode: build/start once, then watchdog only (FR-015).
        let hash = watch();
        supervisor.run_if_changed(&hash).await;
        on_status(&supervisor, &hash);
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                () = tokio::time::sleep(Duration::from_secs(5)) => {
                    if supervisor.active().is_some() && !health_ok(&host, port).await {
                        if let Err(error) = supervisor.restart_active().await {
                            let safe = sanitize_error(&error);
                            eprintln!("[obolargus-mcp-supervisor] watchdog restart failed: {safe}");
                        }
                        on_status(&supervisor, &hash);
                    }
                }
            }
        }
    } else {
        supervisor = supervise(supervisor, watch, POLL, DEBOUNCE, &mut on_status, shutdown).await;
    }

    // Graceful cleanup on shutdown: stop the child, persist final status.
    let _ = supervisor.stop_service().await;
    let hash = watch_hash(&root, &watched_paths());
    let final_status = current_status(supervisor_pid, &runtime_dir, "stopped", &supervisor, &hash);
    let _ = write_status(&status_path, &final_status);
    let _ = std::fs::remove_file(runtime_dir.join("supervisor.pid"));
    Ok(())
}
