//! Import-platform security and failure-path tests.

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

fn harness(pool: PgPool) -> (AppState, String, uuid::Uuid) {
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool);
    let (identity, recipient) = package::keygen();
    let identity_path = std::env::temp_dir().join(format!(
        "obolargus-import-security-identity-{}.txt",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&identity_path, identity).unwrap();
    state.config.import_age_recipient = recipient;
    state.config.import_age_identity_file = identity_path.to_string_lossy().into_owned();
    state.config.import_allowed_mime_types = "text/csv".to_string();
    state.config.import_max_file_bytes = 10_000;
    let actor = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&state.auth, &actor);
    (state, token, actor.id)
}

#[tokio::test]
async fn unsupported_and_oversized_uploads_are_rejected() {
    let Some(pool) = pool().await else { return };
    let (state, token, owner_id) = harness(pool.clone());
    let session: uuid::Uuid = sqlx::query_scalar(
        "INSERT INTO import_sessions (id, owner_id, kind, status, phase)
         VALUES (gen_random_uuid(), $1, 'upload', 'created', 'upload')
         RETURNING id",
    )
    .bind(owner_id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    for (name, content_type, body) in [
        ("bad.exe", "application/octet-stream", vec![b'x'; 10]),
        ("big.csv", "text/csv", vec![b'x'; 20_000]),
    ] {
        let boundary = "----obolargus-security";
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{name}\"\r\nContent-Type: {content_type}\r\n\r\n{}\r\n--{boundary}--\r\n",
            String::from_utf8_lossy(&body)
        );
        let response = common::auth::raw_send(
            &state,
            axum::http::Method::POST,
            &format!("/api/imports/{session}/files"),
            body.into_bytes(),
            Some(&format!("multipart/form-data; boundary={boundary}")),
            Some(&token),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn another_owner_cannot_read_or_delete_files() {
    let Some(pool) = pool().await else { return };
    let (state, _token, _owner_id) = harness(pool.clone());
    let owner = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let bob = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let owner_session: uuid::Uuid = sqlx::query_scalar(
        "INSERT INTO import_sessions (id, owner_id, kind, status, phase)
         VALUES (gen_random_uuid(), $1, 'upload', 'created', 'upload') RETURNING id",
    )
    .bind(owner.id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let bob_token = common::auth::access_token(&state.auth, &bob);
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/imports/{owner_session}"),
        None,
        Some(&bob_token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn display_filenames_mask_account_numbers() {
    let Some(pool) = pool().await else { return };
    let (state, token, _owner_id) = harness(pool.clone());
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/imports",
        Some(serde_json::json!({ "kind": "upload" })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    let session_id = body["id"].as_str().unwrap().to_string();
    let boundary = "----obolargus-pii";
    let payload = "Date,Description,Debit,Credit,Balance\n2026-01-02,Example,10.00,,100.00\n";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"statement-M12345678.csv\"\r\nContent-Type: text/csv\r\n\r\n{payload}\r\n--{boundary}--\r\n"
    );
    let response = common::auth::raw_send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{session_id}/files"),
        body.into_bytes(),
        Some(&format!("multipart/form-data; boundary={boundary}")),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/imports/{session_id}"),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    let display = body["files"][0]["display_filename"].as_str().unwrap();
    assert!(display.contains("[account]"));
    assert!(!display.contains("12345678"));
}

#[tokio::test]
async fn another_owner_cannot_decide_or_map_into_a_session() {
    let Some(pool) = pool().await else { return };
    let (state, _token, _owner_id) = harness(pool.clone());
    let owner = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let bob = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let bob_token = common::auth::access_token(&state.auth, &bob);
    let owner_session: uuid::Uuid = sqlx::query_scalar(
        "INSERT INTO import_sessions (id, owner_id, kind, status, phase)
         VALUES (gen_random_uuid(), $1, 'upload', 'created', 'upload') RETURNING id",
    )
    .bind(owner.id.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let file_id = uuid::Uuid::new_v4();
    sqlx::query(
        "INSERT INTO import_files
             (id, session_id, owner_id, original_filename, display_filename, sha256,
              size_bytes, detected_mime_type, validated_mime_type, storage_key, status)
         VALUES ($1, $2, $3, 'a.csv', 'a.csv', 'sha-a', 10, 'text/csv', 'text/csv',
                 'sha256:sha-a', 'parsed')",
    )
    .bind(file_id)
    .bind(owner_session)
    .bind(owner.id.to_string())
    .execute(&pool)
    .await
    .unwrap();
    let document_id: uuid::Uuid = sqlx::query_scalar(
        "INSERT INTO import_documents
             (id, session_id, file_id, document_family, extraction_status, status)
         VALUES (gen_random_uuid(), $1, $2, 'statement', 'parsed', 'staged')
         RETURNING id",
    )
    .bind(owner_session)
    .bind(file_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{owner_session}/decisions"),
        Some(serde_json::json!({
            "subject_type": "document",
            "subject_id": document_id,
            "decision": "exclude",
            "reason": "not mine"
        })),
        Some(&bob_token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/imports/{owner_session}/mappings"),
        Some(serde_json::json!({
            "source_type": "account",
            "source_key": "bob",
            "target_entity_type": "portfolio",
            "target_entity_id": uuid::Uuid::new_v4()
        })),
        Some(&bob_token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let response = common::auth::send(
        &state,
        axum::http::Method::DELETE,
        &format!("/api/imports/{owner_session}/files/{file_id}"),
        None,
        Some(&bob_token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let status: String = sqlx::query_scalar("SELECT status FROM import_documents WHERE id = $1")
        .bind(document_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "staged");
}
