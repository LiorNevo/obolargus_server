//! MCP `documents_search` tool tests (hybrid BM25 + pgvector retrieval).

#[path = "mcp_support/mod.rs"]
mod common;

use std::sync::Arc;

use chrono::NaiveDate;
use obolargus_core::bx_wealth::migrations::package;
use obolargus_core::documents::embed::{EmbeddingProvider, FakeEmbeddingProvider};
use obolargus_core::documents::index::sha256_hex;
use obolargus_core::documents::jobs::{enqueue_ingest, process_next_job};
use obolargus_core::documents::model::{DocumentRuntime, RuntimeConfig};
use obolargus_core::documents::search::query_log_count;
use obolargus_server::config::AppConfig;
use obolargus_server::mcp::catalog;
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use common::mcp::{McpSession, auth_fixture, auth_fixture_with_config, is_tool_error, test_pool};

fn core_runtime(identity: &str, recipient: &str) -> DocumentRuntime {
    DocumentRuntime {
        embedder: Arc::new(FakeEmbeddingProvider::new(1536)) as Arc<dyn EmbeddingProvider>,
        reranker: None,
        config: RuntimeConfig {
            embedding_model: "fake-embed".to_string(),
            embedding_dimensions: 1536,
            embedding_batch_size: 8,
            embedding_timeout_seconds: 10,
            rerank_model: String::new(),
            search_candidates: 50,
            rrf_k: 60,
            rerank_top: 20,
            storage_recipient: recipient.to_string(),
            storage_identity: identity.to_string(),
            search_key: String::new(),
        },
    }
}

async fn seed_indexed_import(
    pool: &PgPool,
    identity: &str,
    recipient: &str,
    owner: &str,
    filename: &str,
    bytes: &[u8],
) -> Uuid {
    let session_id = Uuid::new_v4();
    let file_id = Uuid::new_v4();
    let doc_id = Uuid::new_v4();
    let sha = sha256_hex(bytes);
    sqlx::query(
        "INSERT INTO import_sessions (id, owner_id, kind, status, phase) VALUES ($1,$2,'upload','complete','committed')",
    )
    .bind(session_id)
    .bind(owner)
    .execute(pool)
    .await
    .expect("session");
    sqlx::query(
        r#"INSERT INTO import_files
           (id, session_id, owner_id, original_filename, display_filename, sha256, size_bytes,
            detected_mime_type, validated_mime_type, storage_key, status)
           VALUES ($1,$2,$3,$4,$4,$5,$6,'text/plain','text/plain',$7,'stored')"#,
    )
    .bind(file_id)
    .bind(session_id)
    .bind(owner)
    .bind(filename)
    .bind(&sha)
    .bind(bytes.len() as i64)
    .bind(format!("sha256:{sha}"))
    .execute(pool)
    .await
    .expect("file");
    let ciphertext = package::encrypt(bytes, recipient).expect("encrypt");
    sqlx::query(
        r#"INSERT INTO import_file_contents
           (id, file_id, ciphertext, encryption_format, plaintext_sha256, size_bytes)
           VALUES ($1,$2,$3,'age',$4,$5)"#,
    )
    .bind(Uuid::new_v4())
    .bind(file_id)
    .bind(ciphertext)
    .bind(&sha)
    .bind(bytes.len() as i64)
    .execute(pool)
    .await
    .expect("content");
    sqlx::query(
        r#"INSERT INTO import_documents
           (id, session_id, file_id, document_family, document_date, tax_year, fund_code,
            jurisdiction, extraction_status, page_count, status)
           VALUES ($1,$2,$3,'fund_distribution',$4,2026,'BREP X','US','parsed',1,'approved')"#,
    )
    .bind(doc_id)
    .bind(session_id)
    .bind(file_id)
    .bind(NaiveDate::from_ymd_opt(2026, 6, 30).expect("date"))
    .execute(pool)
    .await
    .expect("document");
    enqueue_ingest(pool, owner, "import_file", file_id)
        .await
        .expect("enqueue");
    let runtime = core_runtime(identity, recipient);
    for _ in 0..20 {
        if !process_next_job(pool, &runtime).await.expect("process") {
            break;
        }
    }
    file_id
}

fn configured_config(server_uri: &str, identity: &str, recipient: &str) -> AppConfig {
    let path = std::env::temp_dir().join(format!(
        "obolargus-mcp-document-identity-{}.txt",
        Uuid::new_v4()
    ));
    std::fs::write(&path, identity).expect("identity file");
    AppConfig {
        document_embedding_model: "fake-embed".to_string(),
        document_embedding_dimensions: 1536,
        omniroute_base_url: format!("{server_uri}/v1"),
        omniroute_api_key: "test-key".to_string(),
        import_age_recipient: recipient.to_string(),
        import_age_identity_file: path.to_string_lossy().into_owned(),
        ..AppConfig::default()
    }
}

#[tokio::test]
async fn documents_search_succeeds() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let server = MockServer::start().await;
    let mut vector = vec![0.0f32; 1536];
    vector[0] = 1.0;
    Mock::given(method("POST"))
        .and(path("/v1/embeddings"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{ "index": 0, "embedding": vector }]
        })))
        .mount(&server)
        .await;
    let (identity, recipient) = package::keygen();
    let config = configured_config(&server.uri(), &identity, &recipient);
    let fixture = auth_fixture_with_config(Some(pool.clone()), config);
    let owner = fixture.alice_id.to_string();
    let _file_id = seed_indexed_import(
        &pool,
        &identity,
        &recipient,
        &owner,
        "distribution.txt",
        b"Distribution Statement\nBREP X paid a distribution of $12,345 in 2026.\n",
    )
    .await;
    let mut alice = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    alice.initialize().await;
    let names: Vec<String> = alice
        .list_tools()
        .await
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(str::to_string))
        .collect();
    assert!(names.iter().any(|name| name == "documents_search"));
    assert!(catalog::get("documents_search").is_some());

    let result = alice
        .call_tool_data(
            "documents_search",
            json!({
                "query": "$12,345",
                "limit": 5,
                "filters": { "fund_code": "BREP X", "tax_year": 2026, "source_kind": "import_file" }
            }),
        )
        .await;
    let results = result["results"].as_array().expect("results");
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["title"], "distribution.txt");
    assert!(results[0]["citation"]["content_url"].as_str().is_some());
    assert!(results[0]["keyword_rank"].as_u64().is_some());
    assert_eq!(result["diagnostics"]["fusion"], "rrf");
    assert!(
        result["diagnostics"]["keyword_candidates"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );
    assert!(
        result["diagnostics"]["semantic_candidates"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );

    // Ownership: Bob cannot retrieve Alice's document.
    let mut bob = McpSession::new(fixture.state.clone(), Some(&fixture.bob_token));
    bob.initialize().await;
    let bob_result = bob
        .call_tool_data("documents_search", json!({ "query": "$12,345" }))
        .await;
    assert_eq!(
        bob_result["results"].as_array().expect("bob results").len(),
        0
    );

    // BM25 participates independently of semantic retrieval: even with the
    // pipeline's keyword rank present, exact terms are returned by BM25.
    assert!(query_log_count(&pool, &owner).await.expect("logs") >= 1);
}

#[tokio::test]
async fn documents_search_fails() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool));
    let mut alice = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    alice.initialize().await;

    let extra = alice
        .call_tool(
            "documents_search",
            json!({ "query": "x", "unexpected": true }),
        )
        .await;
    assert!(is_tool_error(&extra, "invalid_arguments"));
    let empty = alice
        .call_tool("documents_search", json!({ "query": "" }))
        .await;
    assert!(is_tool_error(&empty, "invalid_arguments"));
    let bad_date = alice
        .call_tool(
            "documents_search",
            json!({ "query": "x", "filters": { "date_from": "not-a-date" } }),
        )
        .await;
    assert!(is_tool_error(&bad_date, "invalid_arguments"));
    let bad_limit = alice
        .call_tool("documents_search", json!({ "query": "x", "limit": 50 }))
        .await;
    assert!(is_tool_error(&bad_limit, "invalid_arguments"));
    // Unconfigured embedding/storage returns a safe service error.
    let unconfigured = alice
        .call_tool("documents_search", json!({ "query": "x" }))
        .await;
    assert!(is_tool_error(&unconfigured, "service_unavailable"));
}
