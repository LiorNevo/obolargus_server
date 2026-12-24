//! Compatibility after removing BX portfolio routes: old ids, BX tools, MCP.

#[path = "common/mod.rs"]
mod common;

use axum::http::{Method, StatusCode};
use obolargus_core::common::tx_pool;
use serde_json::Value;
use uuid::Uuid;

async fn request(
    fixture: &common::mcp::AuthFixture,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let response = common::auth::send(
        &fixture.state,
        method,
        uri,
        body,
        Some(&fixture.alice_token),
    )
    .await;
    let status = response.status();
    let body = common::auth::json(response).await;
    (status, body)
}

#[tokio::test]
async fn old_portfolio_ids_resolve_and_bx_routes_remain_available() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let fixture = common::mcp::auth_fixture(Some(pool.clone()));
    let owner = fixture.alice_id.to_string();
    let nadav_id = Uuid::new_v4();
    let pe_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO portfolios (id, name, purpose, created_by)
         VALUES ($1, 'Nadav', 'allocation', $2)",
    )
    .bind(nadav_id)
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("nadav");
    sqlx::query(
        "INSERT INTO portfolios (id, name, purpose, created_by, parent_id)
         VALUES ($1, 'Private Equity', 'allocation', $2, $3)",
    )
    .bind(pe_id)
    .bind(&owner)
    .bind(nadav_id)
    .execute(&pool)
    .await
    .expect("pe");
    sqlx::query(
        "INSERT INTO portfolio_allocations
             (portfolio_id, owner_id, beneficiary, kind, parent_portfolio_id,
              source_type, natural_key, knowledge_at)
         VALUES ($1, $2, 'Nadav', 'person', NULL, 'investment_breakdown',
                 'nadav:person:Nadav', NOW()),
                ($3, $2, 'Nadav', 'sub_portfolio', $1, 'investment_breakdown',
                 'nadav:sub:Private Equity', NOW())",
    )
    .bind(nadav_id)
    .bind(&owner)
    .bind(pe_id)
    .execute(&pool)
    .await
    .expect("legacy allocations");

    let (status, tree) = request(&fixture, Method::GET, "/api/portfolios", None).await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    assert_eq!(tree["roots"].as_array().unwrap().len(), 3);
    let (status, detail) = request(
        &fixture,
        Method::GET,
        &format!("/api/portfolios/{pe_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["portfolio"]["portfolio_id"], pe_id.to_string());
    assert_eq!(
        detail["portfolio"]["path"]
            .as_array()
            .unwrap()
            .iter()
            .map(|segment| segment["name"].as_str().unwrap_or(""))
            .collect::<Vec<_>>(),
        vec!["Nadav", "Private Equity"]
    );

    for path in [
        "/api/bx-wealth/status",
        "/api/bx-wealth/documents",
        "/api/bx-wealth/tax",
        "/api/bx-wealth/migrations",
    ] {
        let (status, body) = request(&fixture, Method::GET, path, None).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
    for path in [
        "/api/bx-wealth/portfolios".to_string(),
        format!("/api/bx-wealth/portfolios/{pe_id}"),
    ] {
        let response = common::auth::send(
            &fixture.state,
            Method::GET,
            &path,
            None,
            Some(&fixture.alice_token),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }

    // The MCP tree compatibility assertions moved with the extracted
    // service: obolargus_server/tests/mcp_read_owned.rs covers
    // bx_wealth_portfolio_hierarchy / bx_wealth_portfolio_detail.

    guard.cleanup().await;
}
