//! Error-shape and sanitization tests for MCP.

#[path = "common/mod.rs"]
mod common;

use serde_json::json;

use obolargus_server::mcp::catalog;
use obolargus_server::mcp::dispatch::validate_arguments;
use obolargus_server::mcp::error::{self, ToolError};

use common::mcp::{McpSession, auth_fixture, is_tool_error, test_pool};

#[test]
fn schema_validation_rejects_missing_extra_wrong_type_and_float_decimal() {
    let transfer = catalog::get("portfolio_transfer_create").expect("transfer spec");
    let valid = json!({
        "portfolio_id": uuid::Uuid::new_v4(),
        "asset_id": uuid::Uuid::new_v4(),
        "to_portfolio_id": uuid::Uuid::new_v4(),
        "quantity": "2.5",
        "effective_date": "2026-01-02",
    });
    validate_arguments(transfer, valid.as_object().expect("object")).expect("valid args");

    let mut extra = valid.as_object().cloned().expect("object");
    extra.insert("extra".to_string(), json!(true));
    assert_eq!(
        validate_arguments(transfer, &extra)
            .expect_err("extra")
            .code,
        "invalid_arguments"
    );

    let mut missing = valid.as_object().cloned().expect("object");
    missing.remove("quantity");
    assert_eq!(
        validate_arguments(transfer, &missing)
            .expect_err("missing")
            .code,
        "invalid_arguments"
    );

    let mut float_quantity = valid.as_object().cloned().expect("object");
    float_quantity.insert("quantity".to_string(), json!(1.5));
    assert_eq!(
        validate_arguments(transfer, &float_quantity)
            .expect_err("float")
            .code,
        "invalid_arguments"
    );

    let read = catalog::get("position_list").expect("position spec");
    let wrong_type = json!({ "portfolio_id": uuid::Uuid::new_v4(), "limit": "50" });
    assert_eq!(
        validate_arguments(read, wrong_type.as_object().expect("object"))
            .expect_err("wrong type")
            .code,
        "invalid_arguments"
    );
}

#[test]
fn error_result_shape_and_internal_sanitization() {
    let unknown = error::error_result(&ToolError::unknown_tool("missing_tool"));
    assert_eq!(unknown.is_error, Some(true));
    assert_eq!(
        unknown.structured_content.as_ref().expect("structured")["error"]["code"],
        "unknown_tool"
    );
    assert!(unknown.content.iter().any(|block| {
        serde_json::to_string(block)
            .expect("block")
            .contains("unknown_tool")
    }));

    let domain = error::domain(obolargus_core::domain::DomainError::Infrastructure(
        sqlx::Error::RowNotFound,
    ));
    assert_eq!(domain.code, "service_unavailable");
    let domain_result = error::error_result(&domain);
    let serialized = serde_json::to_string(&domain_result).expect("serialize");
    assert!(!serialized.contains("RowNotFound"));
    assert!(!serialized.contains("sqlx"));
    assert!(!serialized.contains("SELECT"));

    let imports = error::imports(obolargus_core::imports::error::ImportError::Storage(
        "secret /tmp/path SQL error".to_string(),
    ));
    assert_eq!(imports.code, "service_unavailable");
    let serialized = serde_json::to_string(&error::error_result(&imports)).expect("serialize");
    assert!(!serialized.contains("secret"));
    assert!(!serialized.contains("/tmp"));

    let automation = error::automation(
        obolargus_core::automation::error::AutomationError::Internal(
            "password=hunter2".to_string(),
        ),
    );
    assert_eq!(automation.code, "service_unavailable");
    let serialized = serde_json::to_string(&error::error_result(&automation)).expect("serialize");
    assert!(!serialized.contains("hunter2"));

    let market = error::market_data(
        obolargus_core::market_data::error::MarketDataProviderError::Infrastructure(
            "https://internal.example token".to_string(),
        ),
    );
    assert_eq!(market.code, "service_unavailable");
    let serialized = serde_json::to_string(&error::error_result(&market)).expect("serialize");
    assert!(!serialized.contains("internal.example"));
}

#[test]
fn audit_unavailable_error_has_stable_shape() {
    let result = error::error_result(&ToolError::audit_unavailable());
    assert_eq!(result.is_error, Some(true));
    assert_eq!(
        result.structured_content.as_ref().expect("structured")["error"]["code"],
        "audit_unavailable"
    );
}

#[tokio::test]
async fn db_backed_router_errors_are_safe_and_structured() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool));
    let mut alice = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    alice.initialize().await;
    let mut bob = McpSession::new(fixture.state.clone(), Some(&fixture.bob_token));
    bob.initialize().await;

    let unknown = alice.call_tool("missing_tool", json!({})).await;
    assert!(is_tool_error(&unknown, "unknown_tool"));

    let invalid = alice
        .call_tool("asset_search", json!({ "extra": true }))
        .await;
    assert!(is_tool_error(&invalid, "invalid_arguments"));

    let forbidden = bob
        .call_tool(
            "portfolio_transfer_create",
            json!({
                "portfolio_id": uuid::Uuid::new_v4(),
                "asset_id": uuid::Uuid::new_v4(),
                "to_portfolio_id": uuid::Uuid::new_v4(),
                "quantity": "1",
                "effective_date": "2026-01-02",
            }),
        )
        .await;
    assert!(is_tool_error(&forbidden, "forbidden"));
    let serialized = serde_json::to_string(&forbidden).expect("serialize");
    assert!(!serialized.contains("SQL"));
    assert!(!serialized.contains("/tmp"));
    assert!(!serialized.contains(&fixture.alice_token));
}

#[tokio::test]
async fn database_unavailable_returns_audit_unavailable_without_payloads() {
    let state = common::mcp::dev_state(None);
    let mut session = McpSession::new(state, None);
    session.initialize().await;
    let result = session.call_tool("missing_tool", json!({})).await;
    assert!(is_tool_error(&result, "audit_unavailable"));
}
