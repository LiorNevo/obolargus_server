//! Maintenance pass coverage: partitions, stale-load sweep, and retention.

#[path = "common/mod.rs"]
mod common;

use obolargus_server::tasks::run_maintenance_once;

#[tokio::test]
async fn maintenance_pass_completes_on_an_empty_database() {
    let Some(url) = std::env::var("TEST_DATABASE_URL")
        .ok()
        .or_else(|| std::env::var("DATABASE_URL").ok())
    else {
        return;
    };
    let pool = sqlx::PgPool::connect(&url).await.expect("pool");
    obolargus_core::bin_helpers::run_migrations(&pool)
        .await
        .expect("migrations");
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool);
    let summary = run_maintenance_once(&state).await;
    assert_eq!(summary.failures, 0);
    assert!(summary.automation.is_some());
    assert!(summary.morpheus.is_some());
}
