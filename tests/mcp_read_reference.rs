//! Read-tool tests for reference and domain entities.

#[path = "mcp_support/mod.rs"]
mod common;

use serde_json::json;
use uuid::Uuid;

use common::mcp::{McpSession, auth_fixture, is_tool_error, seed_asset, seed_portfolio, test_pool};

#[tokio::test]
async fn read_reference_tools_succeed() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool.clone()));
    let asset_id = seed_asset(&pool, "Test Asset").await;
    let portfolio_id = seed_portfolio(&pool, "Test Portfolio").await;
    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;

    let schema = session
        .call_tool_data("data_dictionary_schema_get", json!({}))
        .await;
    assert!(schema.is_object());

    let fact_types = session
        .call_tool_data("data_dictionary_fact_types_list", json!({}))
        .await;
    assert!(
        !fact_types["fact_types"]
            .as_array()
            .expect("fact_types")
            .is_empty()
    );

    let search = session
        .call_tool_data("asset_search", json!({ "q": "Test" }))
        .await;
    assert!(
        search["items"]
            .as_array()
            .expect("items")
            .iter()
            .any(|item| item["id"] == asset_id.to_string())
    );

    let asset = session
        .call_tool_data("asset_get", json!({ "asset_id": asset_id }))
        .await;
    assert_eq!(asset["display_name"], "Test Asset");

    let portfolio = session
        .call_tool_data("portfolio_get", json!({ "portfolio_id": portfolio_id }))
        .await;
    assert_eq!(portfolio["portfolio"]["name"], "Test Portfolio");

    let positions = session
        .call_tool_data("position_list", json!({ "portfolio_id": portfolio_id }))
        .await;
    assert!(positions["items"].is_array());
    assert_eq!(positions["limit"], 50);
    assert_eq!(positions["offset"], 0);

    let issuers = session.call_tool_data("issuer_list", json!({})).await;
    assert!(issuers["items"].is_array());

    let rules = session.call_tool_data("rule_list", json!({})).await;
    assert!(rules["items"].is_array());
}

#[tokio::test]
async fn read_reference_failures() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool));
    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;

    for name in [
        "data_dictionary_schema_get",
        "data_dictionary_fact_types_list",
        "asset_search",
        "asset_get",
        "portfolio_get",
        "position_list",
        "issuer_list",
        "rule_list",
    ] {
        let result = session.call_tool(name, json!({ "unexpected": true })).await;
        assert!(
            is_tool_error(&result, "invalid_arguments"),
            "{name} must reject extra arguments: {result}"
        );
    }

    let missing_asset = session
        .call_tool("asset_get", json!({ "asset_id": Uuid::new_v4() }))
        .await;
    assert!(is_tool_error(&missing_asset, "not_found"));

    let missing_portfolio = session
        .call_tool("portfolio_get", json!({ "portfolio_id": Uuid::new_v4() }))
        .await;
    assert!(is_tool_error(&missing_portfolio, "not_found"));

    let bad_limit = session
        .call_tool(
            "position_list",
            json!({ "portfolio_id": Uuid::new_v4(), "limit": 999 }),
        )
        .await;
    assert!(is_tool_error(&bad_limit, "invalid_arguments"));
}
