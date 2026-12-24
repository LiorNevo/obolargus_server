//! Read-tool tests for owned, BX Wealth, allocation, and automation tools.

#[path = "mcp_support/mod.rs"]
mod common;

use std::str::FromStr;

use chrono::{NaiveDate, Utc};
use obolargus_core::automation::flow::document::FlowDocument;
use obolargus_core::automation::runtime::persistence;
use obolargus_core::domain::id::{DomainId, PortfolioId};
use obolargus_core::imports::session::create_session;
use obolargus_core::portfolio_allocations::ensure_portfolios;
use obolargus_core::temporal::{FactInput, FactSubject, FactValue, KnownAt, ValidAt, write_fact};
use rust_decimal::Decimal;
use serde_json::json;

use common::mcp::{
    McpSession, auth_fixture, is_tool_error, seed_bx_root, seed_portfolio, test_pool,
};

#[tokio::test]
async fn read_owned_tools_succeed() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool.clone()));
    let owner = fixture.alice_id.to_string();
    let import_session = create_session(&pool, &owner, "upload", None)
        .await
        .expect("import session");
    let flow_json = serde_json::to_value(FlowDocument::empty("Test Flow")).expect("flow json");
    let flow = persistence::create_flow(&pool, &owner, "Test Flow", "", &[], &flow_json)
        .await
        .expect("flow");
    ensure_portfolios(&pool, &owner, Utc::now())
        .await
        .expect("allocation portfolios");
    let bx_portfolio = seed_portfolio(&pool, "Household").await;
    seed_bx_root(&pool, bx_portfolio).await;
    write_fact(
        &pool,
        FactInput {
            subject: FactSubject::Portfolio(PortfolioId::from_uuid(bx_portfolio)),
            fact_type: "portfolio_value".to_string(),
            valid_at: ValidAt::midnight_utc(NaiveDate::from_ymd_opt(2025, 1, 1).expect("date")),
            known_at: KnownAt::now(),
            source: "test".to_string(),
            value: FactValue::Decimal {
                value: Decimal::from_str("100.00").expect("decimal"),
            },
        },
    )
    .await
    .expect("portfolio fact");

    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;

    let sessions = session
        .call_tool_data("imports_session_list", json!({}))
        .await;
    assert!(
        sessions["items"]
            .as_array()
            .expect("sessions")
            .iter()
            .any(|item| item["id"] == import_session.id.to_string())
    );

    let preview = session
        .call_tool_data(
            "imports_session_preview",
            json!({ "session_id": import_session.id }),
        )
        .await;
    assert_eq!(preview["session"]["id"], import_session.id.to_string());

    let hierarchy = session
        .call_tool_data(
            "bx_wealth_portfolio_hierarchy",
            json!({ "as_of": "2026-12-31" }),
        )
        .await;
    assert_eq!(
        hierarchy["roots"].as_array().expect("roots").len(),
        3,
        "unified tree must expose three roots: {hierarchy}"
    );
    assert!(
        hierarchy["roots"]
            .as_array()
            .expect("roots")
            .iter()
            .any(|root| root["name"] == "Nevo Family"),
        "Nevo Family root missing: {hierarchy}"
    );

    let detail = session
        .call_tool_data(
            "bx_wealth_portfolio_detail",
            json!({ "portfolio_id": bx_portfolio, "as_of": "2026-12-31" }),
        )
        .await;
    assert_eq!(
        detail["portfolio"]["portfolio_id"],
        bx_portfolio.to_string()
    );

    let targets = session
        .call_tool_data("portfolio_allocation_targets_list", json!({}))
        .await;
    assert!(!targets["items"].as_array().expect("targets").is_empty());

    let flows = session
        .call_tool_data("automation_flow_list", json!({}))
        .await;
    assert!(
        flows["items"]
            .as_array()
            .expect("flows")
            .iter()
            .any(|item| item["id"] == flow.id.to_string())
    );

    let flow_detail = session
        .call_tool_data("automation_flow_get", json!({ "flow_id": flow.id }))
        .await;
    assert_eq!(flow_detail["flow"]["id"], flow.id.to_string());

    let runs = session
        .call_tool_data("automation_run_list", json!({}))
        .await;
    assert!(runs["items"].is_array());
}

#[tokio::test]
async fn read_owned_failures() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool.clone()));
    let owner = fixture.alice_id.to_string();
    let import_session = create_session(&pool, &owner, "upload", None)
        .await
        .expect("import session");
    let flow_json = serde_json::to_value(FlowDocument::empty("Private Flow")).expect("flow json");
    let flow = persistence::create_flow(&pool, &owner, "Private Flow", "", &[], &flow_json)
        .await
        .expect("flow");

    let mut alice = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    alice.initialize().await;
    let mut bob = McpSession::new(fixture.state.clone(), Some(&fixture.bob_token));
    bob.initialize().await;

    for name in [
        "imports_session_list",
        "imports_session_preview",
        "bx_wealth_portfolio_hierarchy",
        "bx_wealth_portfolio_detail",
        "portfolio_allocation_targets_list",
        "automation_flow_list",
        "automation_flow_get",
        "automation_run_list",
    ] {
        let result = alice.call_tool(name, json!({ "unexpected": true })).await;
        assert!(
            is_tool_error(&result, "invalid_arguments"),
            "{name} must reject extra arguments: {result}"
        );
    }

    let bob_bx = bob
        .call_tool_data("bx_wealth_portfolio_hierarchy", json!({}))
        .await;
    assert_eq!(
        bob_bx["roots"].as_array().expect("bob roots").len(),
        3,
        "every owner gets their own three-root tree: {bob_bx}"
    );
    assert!(
        bob_bx["value"].is_null(),
        "bob must not see alice's values: {bob_bx}"
    );

    let bob_bx_detail = bob
        .call_tool(
            "bx_wealth_portfolio_detail",
            json!({ "portfolio_id": uuid::Uuid::new_v4() }),
        )
        .await;
    assert!(is_tool_error(&bob_bx_detail, "not_found"));

    let bob_preview = bob
        .call_tool(
            "imports_session_preview",
            json!({ "session_id": import_session.id }),
        )
        .await;
    assert!(is_tool_error(&bob_preview, "not_found"));

    let bob_flow = bob
        .call_tool("automation_flow_get", json!({ "flow_id": flow.id }))
        .await;
    assert!(is_tool_error(&bob_flow, "not_found"));
}
