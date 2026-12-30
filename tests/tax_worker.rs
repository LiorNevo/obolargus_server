//! Tax worker lifecycle and configuration tests.

#[path = "common/mod.rs"]
mod common;
#[path = "tax_common/mod.rs"]
mod tax_common;

use axum::http::{Method, StatusCode};
use obolargus_server::config::AppConfig;
use obolargus_server::tasks::tax::{process_pending_once, runtime_from_config};

#[test]
fn runtime_builds_from_config_without_models() {
    let config = AppConfig {
        tax_ocr_models_dir: String::new(),
        ..AppConfig::default()
    };
    let runtime = runtime_from_config(&config);
    assert!(!runtime.ocr.is_available());
    assert_eq!(config.tax_ingest_workers, 2);
    assert_eq!(config.tax_archive_folder, "");
}

#[tokio::test]
async fn process_pending_once_without_pool_is_false() {
    let state = common::state_without_database();
    assert_eq!(process_pending_once(&state).await, Ok(false));
}

#[tokio::test]
async fn tax_archive_ingest_configuration_fallback_and_missing_folder() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool);
    let actor = common::auth::seed_actor(
        &harness.state.auth,
        common::auth::ALICE,
        Some("google-alice"),
    );
    let token = common::auth::access_token(&harness.state.auth, &actor);
    // Missing folder and no TAX_ARCHIVE_FOLDER returns 400.
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/archive/ingest",
        Some(serde_json::json!({"tax_years": [2025]})),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    let dir = tax_common::temp_archive(&[(
        "2025 Lior W2.txt",
        b"Form W-2 Wage and Tax Statement 2025\nEmployer: Example Employer\nWages, tips, other comp: 100,000.00\nFederal income tax withheld: 10,000.00\n" as &[u8],
    )]);
    let mut state = harness.state.clone();
    state.config.tax_archive_folder = dir.to_string_lossy().into_owned();
    let response = common::auth::send(
        &state,
        Method::POST,
        "/api/tax/archive/ingest",
        Some(serde_json::json!({"tax_years": [2025]})),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::ACCEPTED);
    let body = common::auth::json(response).await;
    assert_eq!(body["status"], "done");
    assert_eq!(body["files_discovered"], 1);
}
