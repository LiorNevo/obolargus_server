//! Development supervisor: watch, build, swap, last-good.
//!
//! The supervisor polls a snapshot hash of the watched sources, coalesces
//! rapid edits through a debounce window, builds a candidate binary, and
//! swaps it in gracefully. A failed build never stops the running service;
//! a failed candidate start restores the previous last-good binary
//! (`specs/048-extract-mcp-service/contracts/startup-supervision.md` and
//! `data-model.md` `Reload Event`).

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Status file payload written atomically to `logs/mcp-service/status.json`
/// (`data-model.md` supervisor status fields; never contains secrets).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupervisorStatus {
    /// Supervisor process id.
    pub supervisor_pid: u32,
    /// Active child service pid, when running.
    pub service_pid: Option<u32>,
    /// `starting|building|ready|reloading|recovering|stopped`.
    pub state: String,
    /// Version/build id of the active child.
    pub active_version: Option<String>,
    /// Last-good version retained for rollback.
    pub previous_version: Option<String>,
    /// Hash of the watched snapshot at the last build attempt.
    pub watched_hash: Option<String>,
    /// RFC3339 timestamp of the last detected source change.
    pub last_change_at: Option<String>,
    /// RFC3339 timestamp of the last completed reload.
    pub last_reload_at: Option<String>,
    /// Outcome of the most recent build attempt.
    pub last_build_ok: Option<bool>,
    /// Sanitized error from the most recent failure (never a secret).
    pub last_error: Option<String>,
}

impl SupervisorStatus {
    /// A fresh status for a starting supervisor.
    pub fn starting(supervisor_pid: u32) -> Self {
        Self {
            supervisor_pid,
            service_pid: None,
            state: "starting".to_string(),
            active_version: None,
            previous_version: None,
            watched_hash: None,
            last_change_at: None,
            last_reload_at: None,
            last_build_ok: None,
            last_error: None,
        }
    }
}

/// Writes the status file atomically (temp file + rename).
pub fn write_status(path: &Path, status: &SupervisorStatus) -> std::io::Result<()> {
    let payload = serde_json::to_vec_pretty(status).map_err(std::io::Error::other)?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, payload)?;
    std::fs::rename(&tmp, path)
}

/// Reads the status file if present.
pub fn read_status(path: &Path) -> Option<SupervisorStatus> {
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Sanitizes an error string for logs/status: control characters stripped
/// and length bounded, so no credential-shaped payload can leak wholesale.
pub fn sanitize_error(message: &str) -> String {
    let cleaned: String = message
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    cleaned.chars().take(300).collect()
}

/// Computes the watch snapshot hash over the given files/directories:
/// sorted relative path + mtime + length, hashed with SHA-256. Excludes
/// nothing itself — callers pass `target/`-free paths.
pub fn watch_hash(root: &Path, watched: &[PathBuf]) -> String {
    use sha2::{Digest, Sha256};
    let mut entries: Vec<String> = Vec::new();
    for path in watched {
        let absolute = root.join(path);
        collect_entries(&absolute, &mut entries);
    }
    entries.sort();
    let mut digest = Sha256::new();
    for entry in entries {
        digest.update(entry.as_bytes());
        digest.update(b"\n");
    }
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn collect_entries(path: &Path, out: &mut Vec<String>) {
    let Ok(metadata) = std::fs::metadata(path) else {
        return;
    };
    if metadata.is_dir() {
        let Ok(read_dir) = std::fs::read_dir(path) else {
            return;
        };
        let mut children: Vec<PathBuf> = read_dir
            .filter_map(|entry| entry.ok())
            .map(|e| e.path())
            .collect();
        children.sort();
        for child in children {
            collect_entries(&child, out);
        }
        return;
    }
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    out.push(format!("{}|{}|{}", path.display(), mtime, metadata.len()));
}

/// Outcome of one reload cycle (`data-model.md` `Reload Event` lifecycle).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadOutcome {
    /// Build failed; the running service was not touched.
    BuildFailed,
    /// Candidate failed preflight; the running service was not touched.
    PreflightFailed,
    /// Candidate built but failed to start; last-good was restored.
    RestoredLastGood,
    /// Candidate built but failed to start and there was no last-good.
    StartFailed,
    /// Candidate built and became the active version.
    Swapped,
}

/// The process/build operations a supervisor drives. Production uses
/// [`crate::mcp::supervisor::real`] style implementations in the binary; tests
/// inject fakes to exercise the state machine without cargo or processes.
#[async_trait::async_trait]
pub trait ServiceOps: Send + Sync {
    /// Builds the current sources and returns the new build id.
    async fn build(&self) -> Result<String, String>;
    /// Validates a candidate before the running service is stopped.
    async fn preflight(&self, _build_id: &str) -> Result<(), String> {
        Ok(())
    }
    /// Starts the service from the given build id and waits until healthy.
    async fn start(&self, build_id: &str) -> Result<(), String>;
    /// Gracefully stops the running service, if any.
    async fn stop(&self) -> Result<(), String>;
}

/// Watch/reload state machine (`data-model.md` `Reload Event` fields).
pub struct Supervisor<O: ServiceOps> {
    ops: O,
    /// Hash at the last completed build attempt; captured *before* the build
    /// so edits made during a build trigger an immediate follow-up reload.
    built_hash: Option<String>,
    /// Active build id (last-good while a candidate is being validated).
    active: Option<String>,
    /// Previous active version retained for rollback.
    previous: Option<String>,
    /// Sanitized last error for status reporting.
    last_error: Option<String>,
    /// Outcome of the most recent build attempt.
    last_build_ok: Option<bool>,
}

impl<O: ServiceOps> Supervisor<O> {
    /// Builds a supervisor around the given operations.
    pub fn new(ops: O) -> Self {
        Self {
            ops,
            built_hash: None,
            active: None,
            previous: None,
            last_error: None,
            last_build_ok: None,
        }
    }

    /// The active build id, if any.
    pub fn active(&self) -> Option<&str> {
        self.active.as_deref()
    }

    /// The last-good build id retained for rollback, if any.
    pub fn previous(&self) -> Option<&str> {
        self.previous.as_deref()
    }

    /// The sanitized last error, if any.
    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    /// Outcome of the most recent build attempt, if any.
    pub fn last_build_ok(&self) -> Option<bool> {
        self.last_build_ok
    }

    /// The operations handle (test/introspection access to counters).
    pub fn ops(&self) -> &O {
        &self.ops
    }

    /// The hash at the last build attempt (pre-build capture).
    pub fn built_hash(&self) -> Option<&str> {
        self.built_hash.as_deref()
    }

    /// Runs a reload when `hash` differs from the last built hash; returns
    /// whether a reload ran. Unchanged hashes are coalesced away, and the
    /// pre-build hash capture makes edits during a build dirty the next pass.
    pub async fn run_if_changed(&mut self, hash: &str) -> bool {
        if self.built_hash.as_deref() == Some(hash) {
            return false;
        }
        self.built_hash = Some(hash.to_string());
        self.reload().await;
        true
    }

    /// Restarts the active build id (watchdog recovery for a crashed child).
    pub async fn restart_active(&mut self) -> Result<(), String> {
        match self.active.clone() {
            Some(id) => self.ops.start(&id).await,
            None => Ok(()),
        }
    }

    /// Gracefully stops the running service through the ops handle.
    pub async fn stop_service(&mut self) -> Result<(), String> {
        self.ops.stop().await
    }

    /// One reload cycle: build; on failure keep the running service; on
    /// success stop the old child, start the candidate, and roll back to
    /// last-good when the candidate fails to start.
    pub async fn reload(&mut self) -> ReloadOutcome {
        let new_id = match self.ops.build().await {
            Ok(id) => {
                self.last_build_ok = Some(true);
                id
            }
            Err(error) => {
                self.last_build_ok = Some(false);
                self.last_error = Some(sanitize_error(&error));
                return ReloadOutcome::BuildFailed;
            }
        };
        if let Err(error) = self.ops.preflight(&new_id).await {
            self.last_error = Some(sanitize_error(&error));
            return ReloadOutcome::PreflightFailed;
        }
        let current = self.active.clone();
        let _ = self.ops.stop().await;
        match self.ops.start(&new_id).await {
            Ok(()) => {
                self.previous = current;
                self.active = Some(new_id);
                self.last_error = None;
                ReloadOutcome::Swapped
            }
            Err(error) => {
                self.last_error = Some(sanitize_error(&error));
                if let Some(previous) = current
                    && self.ops.start(&previous).await.is_ok()
                {
                    return ReloadOutcome::RestoredLastGood;
                }
                ReloadOutcome::StartFailed
            }
        }
    }
}

/// Runs the supervise loop: initial start, then poll → debounce-until-quiet →
/// one coalesced reload per change burst, until the shutdown future resolves.
/// The pre-build hash capture inside [`Supervisor::run_if_changed`] makes
/// edits that land during a build dirty the next pass automatically.
/// Returns the state machine so callers can report final status and stop the
/// service during cleanup.
pub async fn supervise<O, F, S>(
    mut supervisor: Supervisor<O>,
    mut watch: F,
    poll: Duration,
    debounce: Duration,
    mut on_status: S,
    shutdown: impl std::future::Future<Output = ()>,
) -> Supervisor<O>
where
    O: ServiceOps,
    F: FnMut() -> String,
    S: FnMut(&Supervisor<O>, &str),
{
    tokio::pin!(shutdown);
    // Initial start (build + activate) before entering the watch loop.
    let hash = watch();
    supervisor.run_if_changed(&hash).await;
    on_status(&supervisor, &hash);
    loop {
        tokio::select! {
            _ = &mut shutdown => return supervisor,
            () = tokio::time::sleep(poll) => {}
        }
        let current = watch();
        if supervisor.built_hash() == Some(current.as_str()) {
            continue;
        }
        // Debounce: keep absorbing edits until the snapshot is quiet for one
        // full window, then reload once against the latest state.
        let mut latest = current;
        loop {
            tokio::select! {
                _ = &mut shutdown => return supervisor,
                () = tokio::time::sleep(debounce) => {}
            }
            let next = watch();
            if next == latest {
                break;
            }
            latest = next;
        }
        supervisor.run_if_changed(&latest).await;
        on_status(&supervisor, &latest);
    }
}
