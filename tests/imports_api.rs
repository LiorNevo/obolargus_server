//! Generic import-platform API tests.

#[path = "common/mod.rs"]
mod common;

use std::sync::atomic::{AtomicU64, Ordering};

use axum::http::StatusCode;
use obolargus_core::bx_wealth::migrations::package;
use obolargus_core::imports::adapter::AdapterRegistry;
use obolargus_core::imports::session::{create_session, process_session};
use obolargus_core::imports::storage::{StorageConfig, store_upload};
use obolargus_server::AppState;
use sqlx::PgPool;
use uuid::Uuid;

static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static SEQ: AtomicU64 = AtomicU64::new(0);

async fn pool() -> Option<PgPool> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let pool = PgPool::connect(&url).await.ok()?;
    obolargus_core::bin_helpers::run_migrations(&pool)
        .await
        .ok()?;

    Some(pool)
}

fn harness(pool: PgPool, storage: StorageConfig) -> (AppState, String, Uuid) {
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool);
    let identity_path = std::env::temp_dir().join(format!(
        "obolargus-import-identity-{}.txt",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&identity_path, &storage.identity).unwrap();
    state.config.import_age_recipient = storage.recipient.clone();
    state.config.import_age_identity_file = identity_path.to_string_lossy().into_owned();
    state.config.import_allowed_mime_types = "text/csv".to_string();
    let actor = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&state.auth, &actor);
    (state, token, actor.id)
}

#[tokio::test]
async fn preview_commit_and_report_round_trip() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let (identity, recipient) = package::keygen();
    let storage = StorageConfig {
        recipient,
        identity,
        allowed_mime_types: vec!["text/csv".to_string()],
        ..StorageConfig::default()
    };
    let (state, token, actor) = harness(pool.clone(), storage.clone());
    let owner = actor.to_string();
    let session = create_session(&pool, &owner, "upload", None).await.unwrap();
    let csv = b"Date,Action,Symbol,Description,Quantity,Price,Amount\n2026-01-02,Buy,ABC,Example,10,12.50,-125.00\n";
    let upload = store_upload(
        &pool,
        &storage,
        &owner,
        session.id,
        "schwab.csv",
        Some("text/csv"),
        csv,
    )
    .await
    .unwrap();
    process_session(
        &pool,
        &storage,
        &AdapterRegistry::built_in(),
        &owner,
        session.id,
    )
    .await
    .unwrap();

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/imports/{}/preview", session.id),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["records"].as_array().unwrap().len(), 1);
    assert_eq!(body["can_commit"], true);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!(
            "/api/imports/{}/files/{}/content",
            session.id, upload.file_id
        ),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
        .await
        .unwrap();
    assert_eq!(bytes.as_ref(), csv);

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/commit", session.id),
        Some(serde_json::json!({})),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["counts"]["records"]["transaction"], 1);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/imports/{}/report", session.id),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["status"], "committed");
}

#[tokio::test]
async fn non_owner_cannot_read_a_session() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let (identity, recipient) = package::keygen();
    let storage = StorageConfig {
        recipient,
        identity,
        allowed_mime_types: vec!["text/csv".to_string()],
        ..StorageConfig::default()
    };
    let (state, _token, actor) = harness(pool.clone(), storage);
    let session = create_session(&pool, &actor.to_string(), "upload", None)
        .await
        .unwrap();
    let bob = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let bob_token = common::auth::access_token(&state.auth, &bob);
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/imports/{}", session.id),
        None,
        Some(&bob_token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn upload_endpoint_accepts_multipart() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let (identity, recipient) = package::keygen();
    let storage = StorageConfig {
        recipient,
        identity,
        allowed_mime_types: vec!["text/csv".to_string()],
        ..StorageConfig::default()
    };
    let (state, token, actor) = harness(pool.clone(), storage);
    let owner = actor.to_string();
    let session = create_session(&pool, &owner, "upload", None).await.unwrap();
    let boundary = format!("----obolargus{}", SEQ.fetch_add(1, Ordering::Relaxed));
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"td.csv\"\r\nContent-Type: text/csv\r\n\r\nDate,Description,Debit,Credit,Balance\r\n2026-01-02,Example,10.00,,100.00\r\n--{boundary}--\r\n"
    );
    let response = common::auth::raw_send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/files", session.id),
        body.into_bytes(),
        Some(&format!("multipart/form-data; boundary={boundary}")),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn deferred_upload_returns_before_parsing_and_process_completes_it() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let (identity, recipient) = package::keygen();
    let storage = StorageConfig {
        recipient,
        identity,
        allowed_mime_types: vec!["text/csv".to_string()],
        ..StorageConfig::default()
    };
    let (state, token, actor) = harness(pool.clone(), storage);
    let owner = actor.to_string();
    let session = create_session(&pool, &owner, "upload", None).await.unwrap();
    let boundary = format!("----obolargus{}", SEQ.fetch_add(1, Ordering::Relaxed));
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"td.csv\"\r\nContent-Type: text/csv\r\n\r\nDate,Description,Debit,Credit,Balance\r\n2026-01-02,Example,10.00,,100.00\r\n--{boundary}--\r\n"
    );
    let response = common::auth::raw_send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/files?defer=true", session.id),
        body.into_bytes(),
        Some(&format!("multipart/form-data; boundary={boundary}")),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let uploaded = common::auth::json(response).await;
    assert_eq!(uploaded["session"]["status"], "created");

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/process", session.id),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let started = common::auth::json(response).await;
    assert_eq!(started["status"], "processing");

    let mut status = String::new();
    for _ in 0..100 {
        let response = common::auth::send(
            &state,
            axum::http::Method::GET,
            &format!("/api/imports/{}", session.id),
            None,
            Some(&token),
        )
        .await;
        let response = common::auth::assert_status(response, StatusCode::OK);
        let detail = common::auth::json(response).await;
        status = detail["session"]["status"].as_str().unwrap().to_string();
        if status != "parsing" && status != "created" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(status, "review");

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/discard", session.id),
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/process", session.id),
        None,
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn upload_endpoint_accepts_a_file_larger_than_axums_two_megabyte_default() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let (identity, recipient) = package::keygen();
    let storage = StorageConfig {
        recipient,
        identity,
        allowed_mime_types: vec!["text/csv".to_string()],
        ..StorageConfig::default()
    };
    let (state, token, actor) = harness(pool.clone(), storage);
    let owner = actor.to_string();
    let session = create_session(&pool, &owner, "upload", None).await.unwrap();
    let boundary = format!("----obolargus{}", SEQ.fetch_add(1, Ordering::Relaxed));
    let long_description = "x".repeat(3 * 1024 * 1024);
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"big.csv\"\r\nContent-Type: text/csv\r\n\r\nDate,Action,Symbol,Description,Quantity,Price,Amount\r\n2026-01-02,Buy,ABC,{long_description},10,12.50,-125.00\r\n--{boundary}--\r\n"
    );
    let response = common::auth::raw_send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/files", session.id),
        body.into_bytes(),
        Some(&format!("multipart/form-data; boundary={boundary}")),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn review_mapping_report_and_file_routes() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let (identity, recipient) = package::keygen();
    let storage = StorageConfig {
        recipient,
        identity,
        allowed_mime_types: vec!["text/csv".to_string()],
        ..StorageConfig::default()
    };
    let (state, token, actor) = harness(pool.clone(), storage.clone());
    let owner = actor.to_string();
    let session = create_session(&pool, &owner, "upload", None).await.unwrap();
    let stored = store_upload(
        &pool,
        &storage,
        &owner,
        session.id,
        "schwab.csv",
        Some("text/csv"),
        b"Date,Action,Symbol,Description,Quantity,Price,Amount\n2026-01-02,Buy,ABC,Example,10,12.50,-125.00\n",
    )
    .await
    .unwrap();
    process_session(
        &pool,
        &storage,
        &AdapterRegistry::built_in(),
        &owner,
        session.id,
    )
    .await
    .unwrap();

    for path in [
        format!("/api/imports/{}", session.id),
        format!("/api/imports/{}/preview", session.id),
        format!(
            "/api/imports/{}/files/{}/content",
            session.id, stored.file_id
        ),
    ] {
        let response =
            common::auth::send(&state, axum::http::Method::GET, &path, None, Some(&token)).await;
        common::auth::assert_status(response, StatusCode::OK);
    }

    let records: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM import_records WHERE session_id = $1")
            .bind(session.id)
            .fetch_all(&pool)
            .await
            .unwrap();
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/decisions", session.id),
        Some(serde_json::json!({
            "subject_type": "record",
            "subject_id": records[0],
            "decision": "approve",
            "reason": "ok"
        })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/decisions", session.id),
        Some(serde_json::json!({
            "subject_type": "record",
            "decision": "approve",
            "reason": "bulk ok",
            "all": true
        })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let approved: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM import_records
         WHERE session_id = $1 AND status = 'approved'",
    )
    .bind(session.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(approved, records.len() as i64);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/decisions", session.id),
        Some(serde_json::json!({
            "subject_type": "record",
            "decision": "exclude",
            "reason": "bulk exclude is not supported",
            "all": true
        })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/decisions", session.id),
        Some(serde_json::json!({
            "subject_type": "nonsense",
            "subject_id": records[0],
            "decision": "approve",
            "reason": "ok"
        })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let portfolio = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO portfolios (id, name, purpose, created_by)
         VALUES ($1, 'Import target', 'test', $2)",
    )
    .bind(portfolio)
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("portfolio");
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/mappings", session.id),
        Some(serde_json::json!({
            "source_type": "account",
            "source_key": "ABC",
            "target_entity_type": "portfolio",
            "target_entity_id": portfolio
        })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/detect", session.id),
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);

    let response = common::auth::send(
        &state,
        axum::http::Method::PATCH,
        "/api/imports/settings/source-location",
        Some(serde_json::json!({ "path": "/tmp/imports-coverage" })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);

    let response = common::auth::send(
        &state,
        axum::http::Method::DELETE,
        &format!("/api/imports/{}/files/{}", session.id, stored.file_id),
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!(
            "/api/imports/{}/files/{}/content",
            session.id, stored.file_id
        ),
        None,
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    for path in ["/api/imports", "/api/imports/adapters"] {
        let response =
            common::auth::send(&state, axum::http::Method::GET, path, None, Some(&token)).await;
        common::auth::assert_status(response, StatusCode::OK);
    }
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/imports",
        Some(serde_json::json!({ "kind": "nonsense" })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/imports",
        Some(serde_json::json!({})),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/imports?limit=1&offset=0",
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let mut unconfigured = state.clone();
    unconfigured.config.import_age_recipient.clear();
    unconfigured.config.import_age_identity_file.clear();
    let boundary = format!("----obolargus{}", SEQ.fetch_add(1, Ordering::Relaxed));
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"unconfigured.csv\"\r\nContent-Type: text/csv\r\n\r\nDate,Action\r\n2026-01-02,Buy\r\n--{boundary}--\r\n"
    );
    let response = common::auth::raw_send(
        &unconfigured,
        axum::http::Method::POST,
        &format!("/api/imports/{}/files", session.id),
        body.into_bytes(),
        Some(&format!("multipart/form-data; boundary={boundary}")),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

    let mut no_pool = state.clone();
    no_pool.pool = None;
    let response = common::auth::send(
        &no_pool,
        axum::http::Method::GET,
        "/api/imports",
        None,
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let tampered_session = create_session(&pool, &owner, "upload", None).await.unwrap();
    let tampered = store_upload(
        &pool,
        &storage,
        &owner,
        tampered_session.id,
        "tampered.csv",
        Some("text/csv"),
        b"Date,Action\n2026-01-02,Buy\n",
    )
    .await
    .unwrap();
    sqlx::query("UPDATE import_file_contents SET ciphertext = $2 WHERE file_id = $1")
        .bind(tampered.file_id)
        .bind(vec![0u8, 1, 2, 3])
        .execute(&pool)
        .await
        .unwrap();
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!(
            "/api/imports/{}/files/{}/content",
            tampered_session.id, tampered.file_id
        ),
        None,
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let mut broken_pool = state.clone();
    broken_pool.pool = Some(
        sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://postgres_user:postgres_db_password@127.0.0.1:1/missing")
            .unwrap(),
    );
    let response = common::auth::send(
        &broken_pool,
        axum::http::Method::GET,
        "/api/imports",
        None,
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/commit", session.id),
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/detect", session.id),
        None,
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let boundary = format!("----obolargus{}", SEQ.fetch_add(1, Ordering::Relaxed));
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"late2.csv\"\r\nContent-Type: text/csv\r\n\r\nDate,Action\r\n2026-01-02,Buy\r\n--{boundary}--\r\n"
    );
    let response = common::auth::raw_send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/files", session.id),
        body.into_bytes(),
        Some(&format!("multipart/form-data; boundary={boundary}")),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = common::auth::send(
        &state,
        axum::http::Method::PATCH,
        "/api/imports/settings/source-location",
        Some(serde_json::json!({ "path": null })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/imports/scan",
        None,
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let scan_dir = std::env::temp_dir().join(format!(
        "obolargus-imports-scan-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&scan_dir).unwrap();
    std::fs::write(scan_dir.join("schwab.csv"), "Date,Action,Symbol,Description,Quantity,Price,Amount\n2026-01-02,Buy,ABC,Example,10,12.50,-125.00\n").unwrap();
    let response = common::auth::send(
        &state,
        axum::http::Method::PATCH,
        "/api/imports/settings/source-location",
        Some(serde_json::json!({ "path": scan_dir })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/imports/scan",
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    std::fs::remove_dir_all(scan_dir).unwrap();

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/imports",
        Some(serde_json::json!({ "kind": "upload", "adapter_id": "missing" })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/imports/{}", Uuid::new_v4()),
        None,
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    sqlx::query("DELETE FROM portfolios WHERE id = $1")
        .bind(portfolio)
        .execute(&pool)
        .await
        .expect("cleanup portfolio");
}

#[tokio::test]
async fn validation_rejects_missing_subject_id_invalid_share_and_fileless_upload() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let (identity, recipient) = package::keygen();
    let storage = StorageConfig {
        recipient,
        identity,
        allowed_mime_types: vec!["text/csv".to_string()],
        ..StorageConfig::default()
    };
    let (state, token, actor) = harness(pool.clone(), storage);
    let owner = actor.to_string();
    let session = create_session(&pool, &owner, "upload", None).await.unwrap();

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/decisions", session.id),
        Some(serde_json::json!({
            "subject_type": "record",
            "decision": "approve",
            "reason": "missing subject id"
        })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "validation_error");

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/mappings", session.id),
        Some(serde_json::json!({
            "source_type": "position",
            "source_key": "ABC",
            "target_entity_type": "portfolio",
            "target_entity_id": Uuid::new_v4(),
            "share": "not-a-decimal"
        })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "validation_error");

    let boundary = format!("----obolargus-empty{}", SEQ.fetch_add(1, Ordering::Relaxed));
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\nno file here\r\n--{boundary}--\r\n"
    );
    let response = common::auth::raw_send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{}/files", session.id),
        body.into_bytes(),
        Some(&format!("multipart/form-data; boundary={boundary}")),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "validation_error");
}
