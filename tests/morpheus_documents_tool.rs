//! Morpheus `documents.search` tool integration and prompt tests.

#[path = "common/mod.rs"]
mod common;

use axum::http::StatusCode;
use obolargus_core::bx_wealth::migrations::package;
use obolargus_core::morpheus::context::SAFETY_PREAMBLE;
use obolargus_core::morpheus::tools::ToolCatalog;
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

#[test]
fn catalog_schema_and_prompt_cover_document_grounding() {
    let catalog = ToolCatalog::new(&[]).expect("catalog");
    let spec = catalog.get("documents.search").expect("tool");
    assert!(spec.description.contains("BM25"));
    assert!(
        catalog
            .validate("documents.search", &serde_json::json!({"query": "x"}))
            .is_ok()
    );
    assert!(
        catalog
            .validate(
                "documents.search",
                &serde_json::json!({"query": "x", "filters": {"extra": 1}})
            )
            .is_err()
    );
    assert!(SAFETY_PREAMBLE.contains("structured workspace tools"));
    assert!(SAFETY_PREAMBLE.contains("structured lookup fails"));
    assert!(SAFETY_PREAMBLE.contains("documents.search"));
    assert!(SAFETY_PREAMBLE.contains("BM25 keyword and semantic vector"));
    assert!(SAFETY_PREAMBLE.contains("cite"));
    assert!(SAFETY_PREAMBLE.contains("never fabricate"));
    assert!(SAFETY_PREAMBLE.contains("do not contain enough information"));
}

#[tokio::test]
async fn documents_tool_returns_citations_scopes_owner_and_truncates() {
    let _guard = LOCK.lock().await;
    let Some(pool) = pool().await else { return };
    let server = MockServer::start().await;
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
    for index in 0..3 {
        let body = format!(
            "Distribution Statement {index}\nBREP X paid a distribution of $12,34{index} in 2026. {}",
            "Long passage text ".repeat(40)
        );
        common::document_index::seed_indexed_import(
            &pool,
            &identity,
            &recipient,
            &harness.alice_owner,
            &format!("distribution-{index}.txt"),
            body.as_bytes(),
            "fund_distribution",
            Some("BREP X"),
        )
        .await;
    }

    let outcome = obolargus_server::morpheus::tools::execute(
        &harness.state,
        &pool,
        &harness.alice_owner,
        "documents.search",
        &serde_json::json!({"query": "distribution", "limit": 5}),
    )
    .await
    .expect("tool executes");
    assert!(!outcome.truncated);
    let results = outcome.data["results"].as_array().expect("results");
    assert_eq!(results.len(), 3);
    assert!(results[0]["citation"]["title"].is_string());
    assert!(results[0]["citation"]["page"].is_number());
    assert!(outcome.summary.contains("query: distribution"));
    assert!(!outcome.summary.contains("Distribution Statement"));

    // Ownership: Bob cannot see Alice's passages.
    let bob = obolargus_server::morpheus::tools::execute(
        &harness.state,
        &pool,
        &harness.bob_owner,
        "documents.search",
        &serde_json::json!({"query": "distribution"}),
    )
    .await
    .expect("bob executes");
    assert_eq!(bob.data["results"].as_array().expect("array").len(), 0);

    // Truncation bounds payload while preserving citations.
    let mut state = harness.state.clone();
    state.config.morpheus_tool_max_result_bytes = 1500;
    let truncated = obolargus_server::morpheus::tools::execute(
        &state,
        &pool,
        &harness.alice_owner,
        "documents.search",
        &serde_json::json!({"query": "distribution", "limit": 5}),
    )
    .await
    .expect("truncated executes");
    assert!(truncated.truncated);
    assert!(truncated.data["truncated"].as_bool() == Some(true));
    assert!(truncated.data["results"].as_array().expect("array").len() <= 3);
    assert!(serde_json::to_string(&truncated.data).expect("json").len() <= 1500);

    // Unconfigured state returns a typed tool error.
    let mut unconfigured = harness.state.clone();
    unconfigured.config.document_embedding_model.clear();
    let error = obolargus_server::morpheus::tools::execute(
        &unconfigured,
        &pool,
        &harness.alice_owner,
        "documents.search",
        &serde_json::json!({"query": "distribution"}),
    )
    .await
    .expect_err("unconfigured");
    assert!(
        error
            .to_string()
            .contains("Document indexing is not configured")
            || error.to_string().contains("not configured")
    );
    let _ = StatusCode::OK;
}
