//! Morpheus `mcp.call` tool: registers the MCP service as a Morpheus tool,
//! routes through the server with the acting owner's access token, and maps
//! results/errors safely.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;

use obolargus_core::morpheus::tools::ToolCatalog;
use obolargus_server::AppState;
use obolargus_server::auth::google::{GoogleAuthError, GoogleVerifier, VerifiedGoogleIdentity};
use obolargus_server::auth::{AuthSettings, AuthState};
use obolargus_server::config::AppConfig;
use obolargus_server::mcp::config::{McpConfig, TEST_LOCAL_TOKEN};
use obolargus_server::mcp::state::McpState;
use obolargus_server::morpheus::state::MorpheusState;
use obolargus_server::morpheus::tools::{execute, tools_payload};

struct NoGoogle;

#[async_trait]
impl GoogleVerifier for NoGoogle {
    async fn verify(&self, _id_token: &str) -> Result<VerifiedGoogleIdentity, GoogleAuthError> {
        Err(GoogleAuthError::InvalidCredential("unused".to_string()))
    }
}

fn auth_state() -> Arc<AuthState> {
    let settings = AuthSettings {
        enabled: true,
        google_client_id: "test-client".to_string(),
        allowed_emails: ["alice@example.com".to_string()].into_iter().collect(),
        primary_owner_email: "alice@example.com".to_string(),
        jwt_secret: "test-jwt-secret-that-is-at-least-32-bytes".to_string(),
        access_ttl_minutes: 15,
        refresh_ttl_days: 7,
    };
    Arc::new(AuthState::new_in_memory(settings, Arc::new(NoGoogle)))
}

fn mcp_config() -> McpConfig {
    McpConfig {
        local_token: TEST_LOCAL_TOKEN.to_string(),
        local_actor_email: "alice@example.com".to_string(),
        ..McpConfig::default()
    }
}

#[test]
fn mcp_call_payload_advertises_the_mcp_catalog() {
    let catalog = ToolCatalog::new(&[]).expect("catalog");
    let payload = tools_payload(&catalog);
    let item = payload
        .as_array()
        .expect("array")
        .iter()
        .find(|item| item["function"]["name"] == "mcp__call")
        .expect("mcp.call payload");
    let description = item["function"]["description"]
        .as_str()
        .expect("description");
    assert!(description.contains("data_dictionary_schema_get"));
    assert!(description.contains("asset_search"));
}

#[tokio::test]
async fn mcp_call_routes_through_the_mcp_service_with_the_owner_token() {
    let Some((pool, guard)) = obolargus_core::common::tx_pool().await else {
        return;
    };
    let auth = auth_state();
    let actor = auth.seed_actor("alice@example.com", Some("alice-sub"));
    let owner_id = actor.id.to_string();

    let mcp_state = McpState::for_tests(
        AppConfig::default(),
        mcp_config(),
        Some(pool.clone()),
        auth.clone(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, obolargus_server::mcp::service::router(mcp_state)).await;
    });

    let mut state = AppState::new(AppConfig::default(), Some(pool.clone())).expect("app state");
    state.auth = auth;
    state.morpheus = Arc::new(
        MorpheusState::new_with_mcp_url(&state.config, format!("http://{addr}/api/mcp"))
            .expect("morpheus state"),
    );

    let outcome = execute(
        &state,
        &pool,
        &owner_id,
        "mcp.call",
        &json!({
            "tool": "data_dictionary_schema_get",
            "arguments": {}
        }),
    )
    .await
    .expect("mcp.call result");
    assert!(
        outcome.data.is_object(),
        "expected structured data: {}",
        outcome.data
    );
    assert!(outcome.summary.contains("data_dictionary_schema_get"));

    // Selecting a forbidden/unknown MCP tool returns a safe tool error.
    let error = execute(
        &state,
        &pool,
        &owner_id,
        "mcp.call",
        &json!({
            "tool": "no_such_tool",
            "arguments": {}
        }),
    )
    .await
    .expect_err("unknown MCP tool should fail");
    assert_eq!(
        error.code(),
        obolargus_core::morpheus::error::ErrorCode::ToolFailed
    );
    assert!(format!("{error}").contains("unknown tool"));
    assert_eq!(error.user_message(), "The action failed.");

    server.abort();
    guard.cleanup().await;
}

#[tokio::test]
async fn mcp_call_reports_service_unavailable_without_secrets() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://user:pass@127.0.0.1:1/obolargus")
        .expect("lazy pool");
    let auth = auth_state();
    let actor = auth.seed_actor("alice@example.com", Some("alice-sub"));
    let mut state = AppState::new(AppConfig::default(), None).expect("app state");
    state.auth = auth;
    state.morpheus = Arc::new(
        MorpheusState::new_with_mcp_url(&state.config, "http://127.0.0.1:1/api/mcp")
            .expect("morpheus state"),
    );

    let error = execute(
        &state,
        &pool,
        &actor.id.to_string(),
        "mcp.call",
        &json!({
            "tool": "data_dictionary_schema_get",
            "arguments": {}
        }),
    )
    .await
    .expect_err("unreachable service should fail");
    let detail = format!("{error}");
    assert!(detail.contains("MCP service is unavailable"));
    assert!(!detail.contains("127.0.0.1"));
    assert!(!detail.contains(TEST_LOCAL_TOKEN));
    assert_eq!(error.user_message(), "The action failed.");
}
