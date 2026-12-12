//! Watched-folder settings and discovery tests.

#[path = "common/mod.rs"]
mod common;

use axum::http::StatusCode;
use obolargus_core::bx_wealth::migrations::package;
use obolargus_server::AppState;
use sqlx::PgPool;

async fn pool() -> Option<PgPool> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let pool = PgPool::connect(&url).await.ok()?;
    obolargus_core::bin_helpers::run_migrations(&pool)
        .await
        .ok()?;

    Some(pool)
}

fn harness(pool: PgPool) -> (AppState, String) {
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool);
    let (identity, recipient) = package::keygen();
    let identity_path = std::env::temp_dir().join(format!(
        "obolargus-import-settings-identity-{}.txt",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&identity_path, identity).unwrap();
    state.config.import_age_recipient = recipient;
    state.config.import_age_identity_file = identity_path.to_string_lossy().into_owned();
    state.config.import_allowed_mime_types = "text/csv".to_string();
    let actor = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&state.auth, &actor);
    (state, token)
}

#[tokio::test]
async fn watched_folder_can_be_updated_and_scanned() {
    let Some(pool) = pool().await else { return };
    let (state, token) = harness(pool.clone());
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let folder = std::env::temp_dir().join(format!("obolargus-import-scan-{stamp}"));
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join("td.csv"),
        "Date,Description,Debit,Credit,Balance\n2026-01-02,Example,10.00,,100.00\n",
    )
    .unwrap();
    let response = common::auth::send(
        &state,
        axum::http::Method::PATCH,
        "/api/imports/settings/source-location",
        Some(serde_json::json!({ "path": folder.to_string_lossy() })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["watched_folder"], folder.to_string_lossy().as_ref());

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/imports/scan",
        Some(serde_json::json!({})),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["sessions"].as_array().unwrap().len(), 1);

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/imports/scan",
        Some(serde_json::json!({})),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(
        body["sessions"].as_array().unwrap().len(),
        0,
        "a second scan must suppress already-stored content"
    );

    let bob = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let bob_token = common::auth::access_token(&state.auth, &bob);
    for (method, path, body) in [
        (
            axum::http::Method::PATCH,
            "/api/imports/settings/source-location",
            Some(serde_json::json!({ "path": folder.to_string_lossy() })),
        ),
        (axum::http::Method::POST, "/api/imports/scan", None),
    ] {
        let response = common::auth::send(&state, method, path, body, Some(&bob_token)).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    std::fs::remove_dir_all(folder).unwrap();
}
