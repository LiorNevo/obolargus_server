//! Supervisor state-machine tests (spec 048 US3): debounce/coalesce, dirty
//! rebuilds, failed-build last-good protection, failed-start rollback, and
//! secret-free status reporting. Process orchestration is exercised by the
//! quickstart; these tests pin the decision logic with injected fakes.

#[path = "mcp_support/mod.rs"]
mod common;

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use obolargus_server::mcp::supervisor::{
    ReloadOutcome, ServiceOps, Supervisor, SupervisorStatus, read_status, sanitize_error,
    supervise, watch_hash, write_status,
};

/// Scriptable operations double: counts calls and can fail builds/starts.
#[derive(Default)]
struct FakeOps {
    builds: AtomicUsize,
    starts: Mutex<Vec<String>>,
    stops: AtomicUsize,
    fail_build: AtomicBool,
    /// Preflight fails only for this build id (models a bad config).
    fail_preflight_for: Mutex<Option<String>>,
    /// Start fails only for this build id (models a broken candidate).
    fail_start_for: Mutex<Option<String>>,
}

impl FakeOps {
    fn started(&self) -> Vec<String> {
        self.starts.lock().expect("starts").clone()
    }
}

#[async_trait]
impl ServiceOps for FakeOps {
    async fn build(&self) -> Result<String, String> {
        if self.fail_build.load(Ordering::SeqCst) {
            return Err("cargo build failed (syntax error)\n".to_string());
        }
        let n = self.builds.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(format!("b{n}"))
    }

    async fn preflight(&self, build_id: &str) -> Result<(), String> {
        if self
            .fail_preflight_for
            .lock()
            .expect("preflight map")
            .as_deref()
            == Some(build_id)
        {
            return Err(format!("candidate {build_id} preflight failed"));
        }
        Ok(())
    }

    async fn start(&self, build_id: &str) -> Result<(), String> {
        if self.fail_start_for.lock().expect("fail map").as_deref() == Some(build_id) {
            return Err(format!("candidate {build_id} not healthy"));
        }
        self.starts
            .lock()
            .expect("starts")
            .push(build_id.to_string());
        Ok(())
    }

    async fn stop(&self) -> Result<(), String> {
        self.stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn unchanged_hash_is_coalesced_away() {
    let ops = FakeOps::default();
    let mut supervisor = Supervisor::new(ops);
    assert!(supervisor.run_if_changed("hash-a").await);
    assert!(!supervisor.run_if_changed("hash-a").await);
    assert!(!supervisor.run_if_changed("hash-a").await);
    assert_eq!(supervisor.active(), Some("b1"));
    assert_eq!(supervisor.ops().builds.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rapid_edits_collapse_to_one_final_active_version() {
    let ops = FakeOps::default();
    let mut supervisor = Supervisor::new(ops);
    // The supervise loop debounces and feeds only the latest hash; here we
    // assert repeated identical passes never rebuild and the final hash wins.
    supervisor.run_if_changed("h1").await;
    assert!(!supervisor.run_if_changed("h1").await);
    supervisor.run_if_changed("h2").await;
    assert!(!supervisor.run_if_changed("h2").await);
    assert_eq!(supervisor.active(), Some("b2"));
    assert_eq!(supervisor.previous(), Some("b1"));
    assert_eq!(supervisor.ops().builds.load(Ordering::SeqCst), 2);
    assert_eq!(supervisor.ops().started(), vec!["b1", "b2"]);
    assert_eq!(supervisor.ops().stops.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn change_during_build_marks_the_next_pass_dirty() {
    let ops = FakeOps::default();
    let mut supervisor = Supervisor::new(ops);
    supervisor.run_if_changed("pre-build").await;
    // A source hash observed *after* the pre-build capture must trigger an
    // immediate follow-up reload (dirty flag semantics).
    assert!(supervisor.run_if_changed("changed-during-build").await);
    assert_eq!(supervisor.active(), Some("b2"));
    assert_eq!(supervisor.ops().builds.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn failed_build_keeps_the_last_good_version_serving() {
    let ops = FakeOps::default();
    let mut supervisor = Supervisor::new(ops);
    supervisor.run_if_changed("good").await;
    assert_eq!(supervisor.active(), Some("b1"));

    supervisor.ops().fail_build.store(true, Ordering::SeqCst);
    let outcome = supervisor.reload().await;
    assert_eq!(outcome, ReloadOutcome::BuildFailed);
    // The running child was never stopped or replaced.
    assert_eq!(supervisor.active(), Some("b1"));
    assert_eq!(supervisor.ops().started(), vec!["b1"]);
    assert_eq!(supervisor.ops().stops.load(Ordering::SeqCst), 1);
    assert_eq!(supervisor.last_build_ok(), Some(false));
    let error = supervisor.last_error().expect("error recorded");
    assert!(
        !error.contains('\n'),
        "control characters stripped: {error:?}"
    );
}

#[tokio::test]
async fn failed_preflight_keeps_the_last_good_version_serving() {
    let ops = FakeOps::default();
    let mut supervisor = Supervisor::new(ops);
    supervisor.run_if_changed("good").await;
    assert_eq!(supervisor.active(), Some("b1"));

    *supervisor.ops().fail_preflight_for.lock().expect("map") = Some("b2".to_string());
    let outcome = supervisor.reload().await;
    assert_eq!(outcome, ReloadOutcome::PreflightFailed);
    assert_eq!(supervisor.active(), Some("b1"));
    assert_eq!(supervisor.ops().started(), vec!["b1"]);
    // The running child was never stopped for a bad candidate.
    assert_eq!(supervisor.ops().stops.load(Ordering::SeqCst), 1);
    assert!(supervisor.last_error().is_some());
}

#[tokio::test]
async fn failed_candidate_start_restores_the_last_good_version() {
    let ops = FakeOps::default();
    let mut supervisor = Supervisor::new(ops);
    supervisor.run_if_changed("good").await;

    // Next build id is b2; make only b2 fail to start.
    *supervisor.ops().fail_start_for.lock().expect("map") = Some("b2".to_string());
    let outcome = supervisor.reload().await;
    assert_eq!(outcome, ReloadOutcome::RestoredLastGood);
    assert_eq!(supervisor.active(), Some("b1"), "last-good stays active");
    // The active version never left, so no rollback slot was consumed.
    assert_eq!(supervisor.previous(), None);
    // Started sequence: initial b1, failed candidate (not recorded), last-good b1.
    assert_eq!(supervisor.ops().started(), vec!["b1", "b1"]);
    assert!(supervisor.last_error().is_some());
}

#[tokio::test]
async fn candidate_failure_without_last_good_reports_start_failed() {
    let ops = FakeOps::default();
    *ops.fail_start_for.lock().expect("map") = Some("b1".to_string());
    let mut supervisor = Supervisor::new(ops);
    let outcome = supervisor.reload().await;
    assert_eq!(outcome, ReloadOutcome::StartFailed);
    assert_eq!(supervisor.active(), None);
    assert!(supervisor.last_error().is_some());
}

#[test]
fn sanitize_error_strips_control_characters_and_bounds_length() {
    let raw = "boom\n\twith\x00control\u{7}chars".repeat(50);
    let safe = sanitize_error(&raw);
    assert!(!safe.contains('\n'));
    assert!(!safe.contains('\t'));
    assert!(safe.chars().count() <= 300);
}

#[test]
fn status_file_round_trip_contains_no_secret() {
    let dir = std::env::temp_dir().join(format!("mcp-status-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let path = dir.join("status.json");
    let status = SupervisorStatus {
        supervisor_pid: 42,
        service_pid: Some(43),
        state: "ready".to_string(),
        active_version: Some("b1".to_string()),
        previous_version: None,
        watched_hash: Some("abc".to_string()),
        last_change_at: None,
        last_reload_at: None,
        last_build_ok: Some(true),
        last_error: None,
    };
    write_status(&path, &status).expect("write");
    let read = read_status(&path).expect("read");
    assert_eq!(read, status);
    let raw = std::fs::read_to_string(&path).expect("bytes");
    assert!(!raw.contains(common::mcp::TEST_LOCAL_TOKEN));
    let starting = SupervisorStatus::starting(7);
    assert_eq!(starting.supervisor_pid, 7);
    assert_eq!(starting.state, "starting");
    assert!(starting.active_version.is_none());
    assert!(read_status(&dir.join("missing.json")).is_none());
    std::fs::write(&path, "not json").expect("write invalid");
    assert!(read_status(&path).is_none());
    assert!(write_status(&dir.join("missing-parent/status.json"), &status).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn watch_hash_is_stable_and_detects_file_and_directory_changes() {
    let dir = std::env::temp_dir().join(format!("mcp-watch-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let nested = dir.join("src");
    std::fs::create_dir_all(&nested).expect("dir");
    let file = dir.join("Cargo.toml");
    std::fs::write(&file, "one").expect("write");
    let watched = [
        std::path::PathBuf::from("Cargo.toml"),
        std::path::PathBuf::from("missing"),
    ];
    let first = watch_hash(&dir, &watched);
    assert_eq!(first, watch_hash(&dir, &watched));
    std::fs::write(&file, "much longer contents").expect("write");
    let second = watch_hash(&dir, &watched);
    assert_ne!(first, second);

    std::fs::write(nested.join("lib.rs"), "a").expect("write nested");
    let tree_watched = [std::path::PathBuf::from("src")];
    let third = watch_hash(&dir, &tree_watched);
    std::fs::write(nested.join("lib.rs"), "different").expect("write nested");
    let fourth = watch_hash(&dir, &tree_watched);
    assert_ne!(third, fourth);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn restart_stop_and_built_hash_helpers_cover_idle_and_active_paths() {
    let ops = FakeOps::default();
    let mut supervisor = Supervisor::new(ops);
    assert!(supervisor.built_hash().is_none());
    assert!(supervisor.last_build_ok().is_none());
    assert!(supervisor.restart_active().await.is_ok());
    assert!(supervisor.stop_service().await.is_ok());
    assert!(supervisor.run_if_changed("h1").await);
    assert_eq!(supervisor.built_hash(), Some("h1"));
    assert_eq!(supervisor.last_build_ok(), Some(true));
    supervisor.restart_active().await.expect("restart");
    assert_eq!(supervisor.ops().started(), vec!["b1", "b1"]);
    let stops_before = supervisor.ops().stops.load(Ordering::SeqCst);
    supervisor.stop_service().await.expect("stop");
    assert_eq!(
        supervisor.ops().stops.load(Ordering::SeqCst),
        stops_before + 1
    );
}

#[tokio::test]
async fn supervise_starts_reloads_on_change_and_reports_status() {
    let ops = FakeOps::default();
    let mut supervisor = Supervisor::new(ops);
    let calls = AtomicUsize::new(0);
    let watch = || {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            "h1".to_string()
        } else {
            "h2".to_string()
        }
    };
    let statuses = Mutex::new(Vec::new());
    let mut on_status = |sup: &Supervisor<FakeOps>, hash: &str| {
        statuses
            .lock()
            .expect("statuses")
            .push((hash.to_string(), sup.active().map(str::to_string)));
    };
    let shutdown = async {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    supervisor = supervise(
        supervisor,
        watch,
        std::time::Duration::from_millis(10),
        std::time::Duration::from_millis(5),
        &mut on_status,
        shutdown,
    )
    .await;
    assert_eq!(supervisor.active(), Some("b2"));
    let recorded = statuses.lock().expect("statuses").clone();
    assert!(
        recorded
            .iter()
            .any(|(hash, active)| hash == "h1" && active.as_deref() == Some("b1"))
    );
    assert!(
        recorded
            .iter()
            .any(|(hash, active)| hash == "h2" && active.as_deref() == Some("b2"))
    );
}
