//! Read-tool tests for market-data and temporal tools.

#[path = "mcp_support/mod.rs"]
mod common;

use chrono::NaiveDate;
use obolargus_core::domain::id::{AssetId, DomainId};
use obolargus_core::temporal::{FactInput, FactSubject, FactValue, KnownAt, ValidAt, write_fact};
use serde_json::json;
use uuid::Uuid;

use common::mcp::{McpSession, auth_fixture, is_tool_error, seed_asset, test_pool};

#[tokio::test]
async fn read_data_tools_succeed() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool.clone()));
    let asset_id = seed_asset(&pool, "Temporal Asset").await;
    let valid_date = NaiveDate::from_ymd_opt(2026, 1, 2).expect("date");
    write_fact(
        &pool,
        FactInput {
            subject: FactSubject::Asset(AssetId::from_uuid(asset_id)),
            fact_type: "name".to_string(),
            valid_at: ValidAt::midnight_utc(valid_date),
            known_at: KnownAt::now(),
            source: "test".to_string(),
            value: FactValue::Text {
                value: "Temporal Asset Name".to_string(),
            },
        },
    )
    .await
    .expect("write fact");

    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;

    let sources = session
        .call_tool_data("market_data_sources_list", json!({}))
        .await;
    assert!(sources["items"].is_array());

    let history = session
        .call_tool_data("market_data_history_list", json!({ "limit": 10 }))
        .await;
    assert!(history["items"].is_array());
    assert_eq!(history["limit"], 10);
    assert_eq!(history["offset"], 0);

    let events = session
        .call_tool_data("portfolio_events_list", json!({ "limit": 10 }))
        .await;
    assert!(events["items"].is_array());

    let lookup = session
        .call_tool_data("market_data_lookup", json!({ "query": "AAPL" }))
        .await;
    assert!(lookup["items"].is_array());

    let fact = session
        .call_tool_data(
            "temporal_fact_get",
            json!({
                "subject": "asset",
                "subject_id": asset_id,
                "fact_type": "name",
                "valid_at": "2026-01-02",
            }),
        )
        .await;
    assert_eq!(fact["fact_type"], "name");

    let history = session
        .call_tool_data(
            "temporal_fact_history",
            json!({
                "subject": "asset",
                "subject_id": asset_id,
                "fact_type": "name",
                "valid_at": "2026-01-02",
            }),
        )
        .await;
    assert!(
        !history["items"]
            .as_array()
            .expect("history items")
            .is_empty()
    );
}

#[tokio::test]
async fn read_data_failures() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool));
    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;

    for name in [
        "market_data_sources_list",
        "market_data_history_list",
        "market_data_lookup",
        "portfolio_events_list",
        "temporal_fact_get",
        "temporal_fact_history",
    ] {
        let result = session.call_tool(name, json!({ "unexpected": true })).await;
        assert!(
            is_tool_error(&result, "invalid_arguments"),
            "{name} must reject extra arguments: {result}"
        );
    }

    let unknown = session
        .call_tool(
            "temporal_fact_get",
            json!({
                "subject": "asset",
                "subject_id": Uuid::new_v4(),
                "fact_type": "name",
                "valid_at": "2026-01-02",
            }),
        )
        .await;
    assert!(is_tool_error(&unknown, "not_found"));

    let bad_limit = session
        .call_tool("market_data_history_list", json!({ "limit": 999 }))
        .await;
    assert!(is_tool_error(&bad_limit, "invalid_arguments"));
}
