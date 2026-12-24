//! Local-token authorization tests for the standalone MCP service
//! (spec 048 US2): missing/wrong/revoked credentials rejected before any
//! tool executes, valid credentials map to the configured actor, and no
//! secret ever appears in responses.

#[path = "mcp_support/mod.rs"]
mod common;

use axum::http::StatusCode;
use serde_json::json;

use obolargus_server::mcp::{McpState, config::McpConfig};

use common::auth;
use common::mcp::{McpSession, TEST_LOCAL_TOKEN, auth_fixture, is_tool_error, test_pool};

async fn initialize_status(
    state: std::sync::Arc<McpState>,
    token: Option<&str>,
) -> (StatusCode, String) {
    let mut session = McpSession::new(state, token);
    let (status, _, body) = session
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
    (status, body)
}

#[tokio::test]
async fn missing_or_wrong_credentials_are_rejected_before_initialize() {
    let fixture = auth_fixture(None);

    let (status, body) = initialize_status(fixture.state.clone(), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert!(body.contains("authentication required"));
    assert!(!body.contains(TEST_LOCAL_TOKEN));

    // Neither the local token of another service nor a garbage value works.
    for token in ["rotated-old-token-0123456789abcdef", "not-a-token"] {
        let (status, body) = initialize_status(fixture.state.clone(), Some(token)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{token}: {body}");
        assert!(!body.contains(token));
    }
}

#[tokio::test]
async fn rotated_local_token_fails_closed_for_the_old_credential() {
    let harness = auth::auth_harness_with_pool(None);
    auth::seed_actor(&harness.auth, auth::ALICE, Some("alice-sub"));

    // State configured with the current token: old token accepted.
    let current = McpState::for_tests(
        Default::default(),
        auth::mcp_config(),
        None,
        harness.auth.clone(),
    );
    let (status, _) = initialize_status(current, Some(TEST_LOCAL_TOKEN)).await;
    assert_eq!(status, StatusCode::OK);

    // Rotation: same service, new configured token → old credential is dead.
    let rotated = McpState::for_tests(
        Default::default(),
        McpConfig {
            local_token: "rotated-local-token-9876543210abcdef".to_string(),
            local_actor_email: auth::ALICE.to_string(),
            ..McpConfig::default()
        },
        None,
        harness.auth.clone(),
    );
    let (status, body) = initialize_status(rotated.clone(), Some(TEST_LOCAL_TOKEN)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    let (status, body) =
        initialize_status(rotated, Some("rotated-local-token-9876543210abcdef")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn valid_local_token_reaches_dispatch_and_fails_closed_without_database() {
    // Authorization succeeds (otherwise 401 before dispatch); the missing
    // database then yields the safe audit_unavailable result, proving the
    // request reached the tool pipeline authenticated.
    let fixture = auth_fixture(None);
    let mut session = McpSession::new(fixture.state, Some(TEST_LOCAL_TOKEN));
    session.initialize().await;
    let result = session
        .call_tool("data_dictionary_schema_get", json!({}))
        .await;
    assert!(
        is_tool_error(&result, "audit_unavailable"),
        "expected audit_unavailable after auth: {result}"
    );
}

#[tokio::test]
async fn local_token_scopes_match_the_configured_actor() {
    let Some((pool, guard)) = test_pool().await else {
        return;
    };

    // Primary-owner actor (Alice): primary-owner tool succeeds.
    let primary = auth::auth_harness_with_pool(Some(pool.clone()));
    auth::seed_actor(&primary.auth, auth::ALICE, Some("alice-sub"));
    let mut session = McpSession::new(primary.state, Some(TEST_LOCAL_TOKEN));
    session.initialize().await;
    let hierarchy = session
        .call_tool_data("bx_wealth_portfolio_hierarchy", json!({}))
        .await;
    assert!(
        hierarchy["roots"].as_array().is_some(),
        "primary-owner tool should succeed: {hierarchy}"
    );

    // Non-primary actor (Bob) via a rotated token mapping: forbidden.
    let harness = auth::auth_harness_with_pool(Some(pool.clone()));
    auth::seed_actor(&harness.auth, auth::BOB, Some("bob-sub"));
    let bob_state = McpState::for_tests(
        Default::default(),
        McpConfig {
            local_token: "bob-local-token-0123456789abcdef01".to_string(),
            local_actor_email: auth::BOB.to_string(),
            ..McpConfig::default()
        },
        Some(pool),
        harness.auth,
    );
    let mut session = McpSession::new(bob_state, Some("bob-local-token-0123456789abcdef01"));
    session.initialize().await;
    let result = session
        .call_tool(
            "portfolio_transfer_create",
            json!({
                "portfolio_id": uuid::Uuid::new_v4(),
                "asset_id": uuid::Uuid::new_v4(),
                "to_portfolio_id": uuid::Uuid::new_v4(),
                "quantity": "1",
                "effective_date": "2026-01-02"
            }),
        )
        .await;
    assert!(
        is_tool_error(&result, "forbidden"),
        "non-primary actor must be forbidden: {result}"
    );

    guard.cleanup().await;
}

#[tokio::test]
async fn unauthorized_calls_leave_no_audit_rows() {
    let Some((pool, guard)) = test_pool().await else {
        return;
    };
    let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM mcp_tool_invocations")
        .fetch_one(&pool)
        .await
        .expect("count");

    let fixture = auth_fixture(Some(pool.clone()));
    let mut session = McpSession::new(fixture.state, Some("wrong-local-token-0123456789ab"));
    let (status, _, _) = session
        .post_raw(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "asset_search", "arguments": { "query": "x" } }
            }),
            false,
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM mcp_tool_invocations")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(before, after, "rejected calls must not create audit rows");

    guard.cleanup().await;
}
