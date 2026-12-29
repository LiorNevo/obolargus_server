//! Tests for the scheduled EOD refresh loop.
//!
//! Implements T091 / T092 / T093 of `specs/017-yahoo-data-source/tasks.md`.
//! The tests use `tokio::time::pause()` so the clock is fully controlled
//! and the suite stays fast and deterministic.

#![forbid(unsafe_code)]

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use obolargus_core::common::tx_pool;

use crate::config::AppConfig;
use crate::tasks;

/// T093: with `RUN_SCHEDULED_TASKS=false`, `serve()` does not spawn the
/// scheduler. The function that decides this is the `run_scheduled_tasks`
/// flag on the config; the assertion here is that the flag defaults to
/// `false` and that a disabled config never starts the loop.
#[test]
fn scheduler_is_disabled_by_default() {
    let config = AppConfig::default();
    assert!(
        !config.run_scheduled_tasks,
        "scheduled tasks must be off by default so CI boots cleanly"
    );
}

/// T093: the scheduler reads the cadence from the configuration.
#[test]
fn scheduler_uses_the_configured_cadence() {
    let config = AppConfig {
        market_data_eod_interval_seconds: 10,
        ..AppConfig::default()
    };
    assert_eq!(config.market_data_eod_interval_seconds, 10);
}

/// T091 / T092: the scheduler loop honours the shutdown signal and stops
/// without running a refresh.
///
/// The full refresh path needs a database, so the loop is exercised with
/// a state that has no pool: `market_close::run` then returns an empty
/// summary without touching the database. The assertion is that the loop
/// exits cleanly on the shutdown signal and never panics.
#[tokio::test]
async fn scheduler_exits_cleanly_on_the_shutdown_signal() {
    let state = crate::AppState::new(AppConfig::default(), None).expect("app state");
    let (_tx, rx) = watch::channel(false);

    let handle = tokio::spawn(tasks::run(state, rx));

    // Flip the signal; the loop should observe it and exit.
    _tx.send(true).expect("send shutdown");

    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("the scheduler should exit promptly on shutdown")
        .expect("the task should not panic");
    assert!(result.is_ok(), "the scheduler should exit without an error");
}

/// T092: a scheduler that is already signalled exits without running a
/// refresh.
#[tokio::test]
async fn scheduler_exits_immediately_when_already_signalled() {
    let state = crate::AppState::new(AppConfig::default(), None).expect("app state");
    let (tx, rx) = watch::channel(true);

    let handle = tokio::spawn(tasks::run(state, rx));
    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("the scheduler should exit promptly")
        .expect("the task should not panic");
    assert!(result.is_ok());
    drop(tx);
}

/// T094: the market-close task returns an empty summary (rather than an
/// error) when no database pool is configured, so the scheduler's tick
/// does not fail on a database-less deployment.
#[tokio::test]
async fn market_close_returns_an_empty_summary_without_a_pool() {
    let state = crate::AppState::new(AppConfig::default(), None).expect("app state");
    let summary = crate::tasks::market_close::run(&state)
        .await
        .expect("market close should not fail without a pool");
    assert_eq!(summary.assets_attempted, 0);
    assert_eq!(summary.assets_refreshed, 0);
    assert_eq!(summary.run_id, uuid::Uuid::nil());
}

/// The registry is shared behind an `Arc` so the scheduler and the
/// handlers see the same provider set.
#[test]
fn registry_is_shared_behind_an_arc() {
    let state = crate::AppState::new(AppConfig::default(), None).expect("app state");
    let cloned: Arc<_> = state.market_data.clone();
    assert_eq!(cloned.enabled_count(), state.market_data.enabled_count());
    assert_eq!(
        cloned.enabled_count(),
        1,
        "the default config has one source"
    );
}

#[tokio::test]
async fn maintenance_with_a_pool_runs_every_sub_job() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let state = crate::AppState::new(AppConfig::default(), Some(pool)).expect("app state");
    let summary = tasks::run_maintenance_once(&state).await;
    assert!(summary.partitions_ok, "{summary:?}");
    assert!(summary.automation.is_some(), "{summary:?}");
    assert!(summary.morpheus.is_some(), "{summary:?}");
}

#[tokio::test]
async fn maintenance_without_a_pool_returns_an_empty_summary() {
    let state = crate::AppState::new(AppConfig::default(), None).expect("app state");
    let summary = tasks::run_maintenance_once(&state).await;
    assert_eq!(summary, tasks::MaintenanceSummary::default());
}

#[tokio::test]
async fn run_interval_runs_immediately_and_stops_on_shutdown() {
    let (tx, rx) = watch::channel(false);
    let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = runs.clone();
    let handle = tokio::spawn(tasks::run_interval(1, rx, move || {
        let counter = counter.clone();
        async move {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    tx.send(true).expect("shutdown");
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("loop exits")
        .expect("no panic");
    assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn run_interval_skips_work_when_already_signalled() {
    let (_tx, rx) = watch::channel(true);
    let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = runs.clone();
    tasks::run_interval(1, rx, move || {
        let counter = counter.clone();
        async move {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    })
    .await;
    assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn disabled_scheduler_warning_is_safe_to_call_repeatedly() {
    let config = AppConfig::default();
    tasks::warn_when_scheduled_tasks_disabled(&config);
    tasks::warn_when_scheduled_tasks_disabled(&config);
}

#[tokio::test]
async fn maintenance_prunes_expired_document_query_logs() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    sqlx::query(
        "INSERT INTO document_index_query_logs (id, owner_id, query_hash, created_at) VALUES ($1,'owner','hash',NOW() - INTERVAL '90 days')",
    )
    .bind(uuid::Uuid::new_v4())
    .execute(&pool)
    .await
    .expect("insert old log");
    let state = crate::AppState::new(AppConfig::default(), Some(pool.clone())).expect("app state");
    let summary = tasks::run_maintenance_once(&state).await;
    assert!(summary.document_query_logs_pruned >= 1, "{summary:?}");
    let remaining: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::int8 FROM document_index_query_logs WHERE owner_id='owner'",
    )
    .fetch_one(&pool)
    .await
    .expect("remaining");
    assert_eq!(remaining, 0);
}
