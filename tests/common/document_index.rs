//! Shared fixtures for document-index server tests.
#![allow(dead_code)]

use std::sync::Arc;

use chrono::NaiveDate;
use obolargus_core::bx_wealth::migrations::package;
use obolargus_core::documents::embed::{EmbeddingProvider, FakeEmbeddingProvider};
use obolargus_core::documents::index::sha256_hex;
use obolargus_core::documents::jobs::{enqueue_ingest, process_next_job};
use obolargus_core::documents::model::{DocumentRuntime, RuntimeConfig};
use obolargus_server::AppState;
use sqlx::PgPool;
use uuid::Uuid;

use super::auth;

pub fn core_runtime(identity: &str, recipient: &str) -> DocumentRuntime {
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

#[allow(clippy::too_many_arguments)]
pub async fn seed_import(
    pool: &PgPool,
    recipient: &str,
    owner: &str,
    filename: &str,
    mime: &str,
    bytes: &[u8],
    family: &str,
    fund: Option<&str>,
) -> (Uuid, Uuid) {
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
           VALUES ($1,$2,$3,$4,$4,$5,$6,$7,$7,$8,'stored')"#,
    )
    .bind(file_id)
    .bind(session_id)
    .bind(owner)
    .bind(filename)
    .bind(&sha)
    .bind(bytes.len() as i64)
    .bind(mime)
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
           VALUES ($1,$2,$3,$4,$5,2026,$6,'US','parsed',1,'approved')"#,
    )
    .bind(doc_id)
    .bind(session_id)
    .bind(file_id)
    .bind(family)
    .bind(NaiveDate::from_ymd_opt(2026, 6, 30).expect("date"))
    .bind(fund)
    .execute(pool)
    .await
    .expect("document");
    (session_id, file_id)
}

#[allow(clippy::too_many_arguments)]
pub async fn seed_indexed_import(
    pool: &PgPool,
    identity: &str,
    recipient: &str,
    owner: &str,
    filename: &str,
    bytes: &[u8],
    family: &str,
    fund: Option<&str>,
) -> Uuid {
    let (_, file_id) = seed_import(
        pool,
        recipient,
        owner,
        filename,
        "text/plain",
        bytes,
        family,
        fund,
    )
    .await;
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

pub struct ConfiguredHarness {
    pub state: AppState,
    pub alice_token: String,
    pub alice_owner: String,
    pub bob_token: String,
    pub bob_owner: String,
    pub identity: String,
    pub recipient: String,
}

pub fn configured_harness(
    pool: PgPool,
    omniroute_base_url: &str,
    identity: &str,
    recipient: &str,
) -> ConfiguredHarness {
    let mut state = auth::auth_harness().state;
    state.pool = Some(pool);
    state.config.document_embedding_model = "fake-embed".to_string();
    state.config.document_embedding_dimensions = 1536;
    state.config.omniroute_base_url = omniroute_base_url.to_string();
    state.config.omniroute_api_key = "test-key".to_string();
    state.config.import_age_recipient = recipient.to_string();
    let path = std::env::temp_dir().join(format!(
        "obolargus-document-index-identity-{}.txt",
        Uuid::new_v4()
    ));
    std::fs::write(&path, identity).expect("identity file");
    state.config.import_age_identity_file = path.to_string_lossy().into_owned();
    let alice = auth::seed_actor(&state.auth, auth::ALICE, None);
    let bob = auth::seed_actor(&state.auth, auth::BOB, None);
    let alice_token = auth::access_token(&state.auth, &alice);
    let bob_token = auth::access_token(&state.auth, &bob);
    let alice_owner = alice.id.to_string();
    let bob_owner = bob.id.to_string();
    ConfiguredHarness {
        state,
        alice_token,
        alice_owner,
        bob_token,
        bob_owner,
        identity: identity.to_string(),
        recipient: recipient.to_string(),
    }
}

pub fn embedding_body(vector: &[f32]) -> serde_json::Value {
    serde_json::json!({
        "data": [{ "index": 0, "embedding": vector }]
    })
}
