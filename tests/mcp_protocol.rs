//! MCP Streamable HTTP protocol, auth, and discovery tests.

#[path = "mcp_support/mod.rs"]
mod common;

use axum::http::StatusCode;
use obolargus_core::morpheus::context::SAFETY_PREAMBLE;
use obolargus_server::config::AppConfig;
use serde_json::{Value, json};

use common::mcp::{McpSession, auth_fixture, auth_fixture_with_config, is_tool_error, test_pool};

#[tokio::test]
async fn initialize_and_list_tools_succeeds() {
    let state = common::mcp::dev_state(None);
    let mut session = McpSession::new(state, Some(common::mcp::TEST_LOCAL_TOKEN));
    let init = session.initialize().await;
    assert!(
        init["result"]["capabilities"]["tools"].is_object(),
        "tools capability missing: {init}"
    );
    assert_eq!(init["result"]["serverInfo"]["name"], "obolargus");
    assert_eq!(init["result"]["instructions"], SAFETY_PREAMBLE);

    let tools = session.list_tools().await;
    assert_eq!(tools.len(), 34);
    let names: Vec<&str> = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(names.contains(&"data_dictionary_schema_get"));
    assert!(names.contains(&"portfolio_transfer_create"));
    for tool in &tools {
        assert!(tool["description"].as_str().is_some_and(|d| !d.is_empty()));
        assert_eq!(tool["inputSchema"]["type"], "object");
        assert_eq!(tool["inputSchema"]["additionalProperties"], false);
        assert!(tool["annotations"].is_object());
    }
}

#[tokio::test]
async fn initialize_presents_configured_morpheus_prompt_to_mcp_clients() {
    let config = AppConfig {
        morpheus_system_prompt: "Prefer portfolio snapshots before documents.".to_string(),
        ..AppConfig::default()
    };
    let fixture = auth_fixture_with_config(None, config);
    let mut session = McpSession::new(fixture.state, Some(&fixture.alice_token));
    let init = session.initialize().await;
    let instructions = init["result"]["instructions"]
        .as_str()
        .expect("instructions");
    assert!(instructions.starts_with(SAFETY_PREAMBLE));
    assert!(instructions.contains("Prefer portfolio snapshots before documents."));
    assert!(instructions.contains("documents_search"));
    assert!(instructions.contains("BM25"));
}

#[tokio::test]
async fn missing_and_invalid_tokens_return_401() {
    let fixture = auth_fixture(None);
    let mut missing = McpSession::new(fixture.state.clone(), None);
    let (status, _, body) = missing
        .post_raw(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": { "name": "test", "version": "1.0" }
                }
            }),
            false,
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let parsed: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(parsed["error"]["code"], "unauthorized");

    let mut invalid = McpSession::new(fixture.state.clone(), Some("not-a-token"));
    let (status, _, body) = invalid
        .post_raw(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": { "name": "test", "version": "1.0" }
                }
            }),
            false,
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let parsed: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(parsed["error"]["code"], "unauthorized");
}

#[tokio::test]
async fn expired_token_is_rejected_before_mcp() {
    let harness = common::auth::auth_harness();
    let actor = common::auth::seed_actor(&harness.state.auth, common::auth::ALICE, Some("sub"));
    let expired = common::auth::expired_access_token(&harness.state.auth, &actor);
    let mut session = McpSession::new(harness.state, Some(&expired));
    let (status, _, _) = session
        .post_raw(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": { "name": "test", "version": "1.0" }
                }
            }),
            false,
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn tool_call_without_database_returns_audit_unavailable() {
    let state = common::mcp::dev_state(None);
    let mut session = McpSession::new(state, Some(common::mcp::TEST_LOCAL_TOKEN));
    session.initialize().await;
    let result = session
        .call_tool("data_dictionary_schema_get", json!({}))
        .await;
    assert!(
        is_tool_error(&result, "audit_unavailable"),
        "expected audit_unavailable: {result}"
    );
}

#[tokio::test]
async fn unknown_tool_returns_structured_error() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let state = common::mcp::dev_state(Some(pool));
    let mut session = McpSession::new(state, Some(common::mcp::TEST_LOCAL_TOKEN));
    session.initialize().await;
    let result = session.call_tool("no_such_tool", json!({})).await;
    assert!(
        is_tool_error(&result, "unknown_tool"),
        "expected unknown_tool: {result}"
    );
}

#[tokio::test]
async fn client_session_can_reconnect_after_service_restart() {
    // A service restart drops in-memory MCP sessions; a client must be able
    // to re-initialize, re-list the same catalog, and keep working without
    // any client-side change (spec 048 FR-009).
    let state = common::mcp::dev_state(None);
    let mut first = McpSession::new(state.clone(), Some(common::mcp::TEST_LOCAL_TOKEN));
    first.initialize().await;
    let before: Vec<String> = first
        .list_tools()
        .await
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(str::to_string))
        .collect();

    // "Restart": brand-new router/session manager, same service state.
    let mut second = McpSession::new(state, Some(common::mcp::TEST_LOCAL_TOKEN));
    second.initialize().await;
    let after: Vec<String> = second
        .list_tools()
        .await
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(str::to_string))
        .collect();

    assert_eq!(before.len(), 34, "catalog must survive a restart");
    assert_eq!(before, after, "reconnected client sees the same tools");
}
