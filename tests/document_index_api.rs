//! REST contract, ownership, lifecycle, and configuration tests for documents.

#[path = "common/mod.rs"]
mod common;

use axum::http::{Method, StatusCode};
use obolargus_core::bx_wealth::migrations::package;
use sqlx::PgPool;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn pool() -> Option<PgPool> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let pool = PgPool::connect(&url).await.ok()?;
    obolargus_core::bin_helpers::run_migrations(&pool)
        .await
        .ok()?;
    for table in [
        "document_index_query_logs",
        "document_index_runs",
        "document_index_jobs",
        "document_index_postings",
        "document_index_embeddings",
        "document_index_chunks",
        "document_index_sections",
        "document_index_sources",
        "document_index_documents",
    ] {
        let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
            "TRUNCATE TABLE {table} CASCADE"
        )))
        .execute(&pool)
        .await;
    }
    sqlx::query(
        "TRUNCATE import_commits, import_file_contents, import_files, import_documents, import_sessions CASCADE",
    )
    .execute(&pool)
    .await
    .ok()?;
    Some(pool)
}

#[tokio::test]
async fn unconfigured_search_returns_503_and_status_contract_works() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool);
    let actor = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&state.auth, &actor);
    let response = common::auth::send(
        &state,
        Method::POST,
        "/api/documents/search",
        Some(serde_json::json!({ "query": "anything" })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::SERVICE_UNAVAILABLE);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "document_index_not_configured");

    let response = common::auth::send(
        &state,
        Method::GET,
        "/api/documents/index/status?limit=10&offset=0",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["coverage"]["documents"], 0);
    assert_eq!(body["limit"], 10);
    assert_eq!(body["offset"], 0);

    let response = common::auth::send(
        &state,
        Method::GET,
        "/api/documents/index/status?limit=0",
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    let response = common::auth::send(
        &state,
        Method::POST,
        "/api/documents/index/retry",
        Some(serde_json::json!({})),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["requeued"], 0);
}

#[tokio::test]
async fn search_reindex_and_retry_enforce_ownership_and_filters() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let server = MockServer::start().await;
    // Return a basis vector that matches the distribution synonym group.
    let mut vector = vec![0.0f32; 1536];
    vector[0] = 1.0;
    Mock::given(method("POST"))
        .and(path("/v1/embeddings"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(common::document_index::embedding_body(&vector)),
        )
        .mount(&server)
        .await;
    let (identity, recipient) = package::keygen();
    let harness = common::document_index::configured_harness(
        pool.clone(),
        &format!("{}/v1", server.uri()),
        &identity,
        &recipient,
    );
    let file_id = common::document_index::seed_indexed_import(
        &pool,
        &identity,
        &recipient,
        &harness.alice_owner,
        "distribution.txt",
        b"Distribution Statement\nBREP X paid a distribution of $12,345 in 2026.\n",
        "fund_distribution",
        Some("BREP X"),
    )
    .await;

    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/documents/search",
        Some(serde_json::json!({
            "query": "$12,345",
            "limit": 5,
            "filters": { "fund_code": "BREP X", "tax_year": 2026, "source_kind": "import_file" }
        })),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["diagnostics"]["fusion"], "rrf");
    assert_eq!(body["diagnostics"]["rrf_k"], 60);
    assert_eq!(body["results"][0]["title"], "distribution.txt");
    assert_eq!(body["results"][0]["citation"]["page"], 1);
    assert!(
        body["results"][0]["citation"]["content_url"]
            .as_str()
            .expect("url")
            .contains(&file_id.to_string())
    );

    // Owner isolation: Bob sees none of Alice's documents.
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/documents/search",
        Some(serde_json::json!({ "query": "$12,345" })),
        Some(&harness.bob_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["results"].as_array().expect("array").len(), 0);

    // Validation error.
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/documents/search",
        Some(serde_json::json!({ "query": "", "limit": 99 })),
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // Status shows coverage and document rows.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/documents/index/status",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["coverage"]["indexed"], 1);
    assert_eq!(body["total"], 1);

    // Reindex single source is owner-scoped; Bob cannot see it.
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/documents/index/reindex",
        Some(serde_json::json!({ "source_kind": "import_file", "source_id": file_id })),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::ACCEPTED);
    let body = common::auth::json(response).await;
    assert_eq!(body["queued"], 1);

    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/documents/index/reindex",
        Some(serde_json::json!({ "source_kind": "import_file", "source_id": file_id })),
        Some(&harness.bob_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::NOT_FOUND);

    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/documents/index/reindex",
        Some(serde_json::json!({ "all": true })),
        Some(&harness.bob_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::FORBIDDEN);

    // Failed job retry.
    sqlx::query(
        "UPDATE document_index_jobs SET status='failed', attempts=3 WHERE owner_id=$1 AND kind='ingest'",
    )
    .bind(&harness.alice_owner)
    .execute(&pool)
    .await
    .expect("fail job");
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/documents/index/retry",
        Some(serde_json::json!({})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["requeued"], 1);
}
