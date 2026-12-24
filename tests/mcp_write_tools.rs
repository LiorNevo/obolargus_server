//! Write-tool tests.

#[path = "mcp_support/mod.rs"]
mod common;

use obolargus_core::imports::session::create_session;
use serde_json::json;

use common::mcp::{
    McpSession, auth_fixture, is_tool_error, seed_asset, seed_buy, seed_portfolio, test_pool,
};

#[tokio::test]
async fn write_tools_succeed() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool.clone()));
    let owner = fixture.alice_id.to_string();
    let asset_id = seed_asset(&pool, "Transfer Asset").await;
    let source = seed_portfolio(&pool, "Source").await;
    let destination = seed_portfolio(&pool, "Destination").await;
    seed_buy(&pool, source, asset_id, "5").await;
    let discard_session = create_session(&pool, &owner, "upload", None)
        .await
        .expect("discard session");
    let commit_session = create_session(&pool, &owner, "upload", None)
        .await
        .expect("commit session");
    let _ =
        sqlx::query("UPDATE import_sessions SET status = 'review', phase = 'review' WHERE id = $1")
            .bind(commit_session.id)
            .execute(&pool)
            .await
            .expect("set review status");

    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;

    let transfer = session
        .call_tool_data(
            "portfolio_transfer_create",
            json!({
                "portfolio_id": source,
                "asset_id": asset_id,
                "to_portfolio_id": destination,
                "quantity": "2.5",
                "effective_date": "2026-01-02",
            }),
        )
        .await;
    assert_eq!(transfer["quantity"], "2.5");
    assert_eq!(transfer["event_type"], "transfer");

    let appended = session
        .call_tool_data(
            "temporal_fact_append",
            json!({
                "subject": "asset",
                "subject_id": asset_id,
                "fact_type": "name",
                "value": { "type": "text", "value": "Written Name" },
                "valid_at": "2026-01-02",
                "source": "test",
            }),
        )
        .await;
    assert_eq!(appended["fact_type"], "name");
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let retracted = session
        .call_tool_data(
            "temporal_fact_retract",
            json!({
                "subject": "asset",
                "subject_id": asset_id,
                "fact_type": "name",
                "valid_at": "2026-01-02",
                "source": "test",
                "reason": "correction",
            }),
        )
        .await;
    assert_eq!(retracted["retracted"], true);

    let committed = session
        .call_tool_data(
            "imports_session_commit",
            json!({ "session_id": commit_session.id }),
        )
        .await;
    assert_eq!(committed["status"], "committed");
    let recommitted = session
        .call_tool_data(
            "imports_session_commit",
            json!({ "session_id": commit_session.id }),
        )
        .await;
    assert_eq!(recommitted["already_committed"], true);

    let discarded = session
        .call_tool_data(
            "imports_session_discard",
            json!({ "session_id": discard_session.id }),
        )
        .await;
    assert_eq!(discarded["status"], "discarded");
    let rediscarded = session
        .call_tool_data(
            "imports_session_discard",
            json!({ "session_id": discard_session.id }),
        )
        .await;
    assert_eq!(rediscarded["already_discarded"], true);

    let flow = session
        .call_tool_data(
            "automation_flow_create",
            json!({ "name": "MCP Flow", "description": "created via MCP" }),
        )
        .await;
    assert_eq!(flow["name"], "MCP Flow");
}

#[tokio::test]
async fn write_tool_failures() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool.clone()));
    let owner = fixture.alice_id.to_string();
    let asset_id = seed_asset(&pool, "Failure Asset").await;
    let source = seed_portfolio(&pool, "Failure Source").await;
    let destination = seed_portfolio(&pool, "Failure Destination").await;
    seed_buy(&pool, source, asset_id, "5").await;
    let session_row = create_session(&pool, &owner, "upload", None)
        .await
        .expect("session");
    let created_flow = obolargus_core::automation::runtime::persistence::create_flow(
        &pool,
        &owner,
        "Existing Flow",
        "",
        &[],
        &serde_json::to_value(
            obolargus_core::automation::flow::document::FlowDocument::empty("Existing Flow"),
        )
        .expect("flow json"),
    )
    .await
    .expect("flow");

    let mut alice = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    alice.initialize().await;
    let mut bob = McpSession::new(fixture.state.clone(), Some(&fixture.bob_token));
    bob.initialize().await;

    // Non-primary callers cannot transfer.
    let bob_transfer = bob
        .call_tool(
            "portfolio_transfer_create",
            json!({
                "portfolio_id": source,
                "asset_id": asset_id,
                "to_portfolio_id": destination,
                "quantity": "1",
                "effective_date": "2026-01-02",
            }),
        )
        .await;
    assert!(is_tool_error(&bob_transfer, "forbidden"));

    // Float where a decimal string is required is rejected by schema.
    let bad_quantity = alice
        .call_tool(
            "portfolio_transfer_create",
            json!({
                "portfolio_id": source,
                "asset_id": asset_id,
                "to_portfolio_id": destination,
                "quantity": 1.5,
                "effective_date": "2026-01-02",
            }),
        )
        .await;
    assert!(is_tool_error(&bad_quantity, "invalid_arguments"));

    let non_positive = alice
        .call_tool(
            "portfolio_transfer_create",
            json!({
                "portfolio_id": source,
                "asset_id": asset_id,
                "to_portfolio_id": destination,
                "quantity": "0",
                "effective_date": "2026-01-02",
            }),
        )
        .await;
    assert!(is_tool_error(&non_positive, "validation_error"));

    let bad_date = alice
        .call_tool(
            "portfolio_transfer_create",
            json!({
                "portfolio_id": source,
                "asset_id": asset_id,
                "to_portfolio_id": destination,
                "quantity": "1",
                "effective_date": "not-a-date",
            }),
        )
        .await;
    assert!(is_tool_error(&bad_date, "invalid_arguments"));

    let bad_value = alice
        .call_tool(
            "temporal_fact_append",
            json!({
                "subject": "asset",
                "subject_id": asset_id,
                "fact_type": "name",
                "value": { "type": "decimal", "value": "1.5" },
                "valid_at": "2026-01-02",
                "source": "test",
            }),
        )
        .await;
    assert!(is_tool_error(&bad_value, "validation_error"));

    let missing_field = alice
        .call_tool("temporal_fact_retract", json!({ "subject": "asset" }))
        .await;
    assert!(is_tool_error(&missing_field, "invalid_arguments"));

    let bob_commit = bob
        .call_tool(
            "imports_session_commit",
            json!({ "session_id": session_row.id }),
        )
        .await;
    assert!(is_tool_error(&bob_commit, "not_found"));

    let unready_commit = alice
        .call_tool(
            "imports_session_commit",
            json!({ "session_id": session_row.id }),
        )
        .await;
    assert!(is_tool_error(&unready_commit, "conflict"));

    let bob_discard = bob
        .call_tool(
            "imports_session_discard",
            json!({ "session_id": session_row.id }),
        )
        .await;
    assert!(is_tool_error(&bob_discard, "not_found"));

    let duplicate_flow = alice
        .call_tool("automation_flow_create", json!({ "name": "Existing Flow" }))
        .await;
    assert!(is_tool_error(&duplicate_flow, "conflict"));
    assert_eq!(created_flow.name, "Existing Flow");
}
