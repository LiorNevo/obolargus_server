//! Allocation roots exposed through the BX Wealth portfolio read API.

#[path = "common/mod.rs"]
mod common;

use axum::http::{Method, StatusCode};
use chrono::{DateTime, Utc};
use obolargus_core::bx_wealth::BX_WEALTH_OWNER_SENTINEL;
use obolargus_core::common::tx_pool;
use obolargus_core::imports::session::ImportRecord;
use obolargus_core::portfolio_allocations::{
    HOLDINGS_SHARE, apply_position, ensure_portfolios, list_targets,
};
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::PgPool;
use std::str::FromStr;
use uuid::Uuid;

fn dec(value: &str) -> Decimal {
    Decimal::from_str(value).unwrap()
}

fn instant(raw: &str) -> DateTime<Utc> {
    raw.parse().unwrap()
}

fn position_record(owner: &str, known_at: DateTime<Utc>) -> ImportRecord {
    ImportRecord {
        id: Uuid::new_v4(),
        session_id: Uuid::new_v4(),
        owner_id: owner.to_string(),
        document_id: None,
        record_type: "position".to_string(),
        natural_key: "investment_breakdown:2025-03-31:bxg:7 brew".to_string(),
        adapter_id: "investment_breakdown".to_string(),
        adapter_version: "1.0.0".to_string(),
        payload: json!({
            "source": "investment_breakdown",
            "as_of_date": "2025-03-31",
            "business_unit": "BX",
            "fund_code": "BXG",
            "investment_name": "7 Brew BXG Common Equity",
            "investment_date": "2024-01-15",
            "capital_invested": "1000",
            "realized_total": "200",
            "unrealized_total": "1500",
        }),
        target_entity_type: None,
        target_entity_id: None,
        source_page: Some(1),
        status: "staged".to_string(),
        reason: None,
        created_at: known_at,
    }
}

async fn seed_allocation(pool: &PgPool, owner: &str) -> Uuid {
    let known_at = instant("2026-02-01T00:00:00Z");
    ensure_portfolios(pool, owner, known_at).await.unwrap();
    let sub = list_targets(pool, owner)
        .await
        .unwrap()
        .into_iter()
        .find(|target| target.kind == "sub_portfolio")
        .unwrap();
    let record = position_record(owner, known_at);
    let mut tx = pool.begin().await.unwrap();
    apply_position(
        &mut tx,
        owner,
        sub.portfolio_id,
        &record,
        dec(HOLDINGS_SHARE),
        known_at,
        4,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    sub.portfolio_id
}

async fn seed_bx_root(pool: &PgPool) -> Uuid {
    let root = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO portfolios (id, name, purpose, created_by)
         VALUES ($1, 'BX Wealth — Test', 'bx', 'seed')",
    )
    .bind(root)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO bx_wealth_portfolios (portfolio_id, owner_id, node_kind)
         VALUES ($1, $2, 'root')",
    )
    .bind(root)
    .bind(BX_WEALTH_OWNER_SENTINEL)
    .execute(pool)
    .await
    .unwrap();
    root
}

#[tokio::test]
async fn hierarchy_and_detail_include_allocation_roots_for_the_owner() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool.clone());
    let actor = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&state.auth, &actor);
    let owner_id = actor.id.to_string();
    let sub_id = seed_allocation(&pool, &owner_id).await;

    // No BX final hierarchy yet: allocation roots are still readable.
    let response = common::auth::send(
        &state,
        Method::GET,
        "/api/bx-wealth/portfolios?as_of=2025-03-31",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["root"], serde_json::Value::Null);
    assert_eq!(body["value"], serde_json::Value::Null);
    assert_eq!(body["coverage"], "none");
    assert_eq!(body["allocation_roots"].as_array().unwrap().len(), 1);
    let nadav = &body["allocation_roots"][0];
    assert_eq!(nadav["name"], "Nadav");
    assert_eq!(nadav["node_kind"], "person");
    assert!(nadav["value"].as_str().unwrap().starts_with("1050"));
    assert_eq!(nadav["value_source"], "aggregate");
    assert_eq!(nadav["coverage"], "complete");
    assert_eq!(nadav["children"][0]["name"], "Private Equity");
    assert_eq!(nadav["children"][0]["portfolio_id"], sub_id.to_string());
    assert!(
        nadav["children"][0]["value"]
            .as_str()
            .unwrap()
            .starts_with("1050")
    );
    assert!(
        nadav["children"][0]["remaining_invested_capital"]
            .as_str()
            .unwrap()
            .starts_with("700")
    );

    // Detail requires the BX tree to exist.
    let response = common::auth::send(
        &state,
        Method::GET,
        &format!("/api/bx-wealth/portfolios/{sub_id}?as_of=2025-03-31"),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::NOT_FOUND);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "not_found");

    let root = seed_bx_root(&pool).await;
    let response = common::auth::send(
        &state,
        Method::GET,
        "/api/bx-wealth/portfolios?as_of=2025-03-31",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["root"]["name"], "BX Wealth Holdings");
    assert_eq!(body["root"]["node_kind"], "holding");
    let top_children = body["root"]["children"].as_array().unwrap();
    assert_eq!(top_children.len(), 2);
    assert_eq!(top_children[0]["portfolio_id"], root.to_string());
    assert_eq!(top_children[0]["name"], "Lior");
    assert_eq!(top_children[0]["node_kind"], "person");
    assert_eq!(top_children[1]["name"], "Nadav");
    assert_eq!(top_children[1]["node_kind"], "person");
    assert_eq!(body["allocation_roots"].as_array().unwrap().len(), 1);
    let top_id = body["root"]["portfolio_id"].as_str().unwrap().to_string();
    let response = common::auth::send(
        &state,
        Method::GET,
        &format!("/api/bx-wealth/portfolios/{top_id}?as_of=2025-03-31"),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let top_detail = common::auth::json(response).await;
    assert_eq!(top_detail["portfolio"]["name"], "BX Wealth Holdings");
    assert_eq!(top_detail["children"].as_array().unwrap().len(), 2);

    let response = common::auth::send(
        &state,
        Method::GET,
        &format!("/api/bx-wealth/portfolios/{sub_id}?as_of=2025-03-31"),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["portfolio"]["portfolio_id"], sub_id.to_string());
    assert_eq!(body["portfolio"]["name"], "Private Equity");
    assert!(
        body["summary"]["value"]
            .as_str()
            .unwrap()
            .starts_with("1050")
    );
    assert_eq!(body["summary"]["value_source"], "allocation");
    assert!(
        body["summary"]["remaining_invested_capital"]
            .as_str()
            .unwrap()
            .starts_with("700")
    );

    // A date with no allocation value still resolves the node with no value.
    let response = common::auth::send(
        &state,
        Method::GET,
        "/api/bx-wealth/portfolios?as_of=2025-03-30",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(
        body["allocation_roots"][0]["value"],
        serde_json::Value::Null
    );
    assert_eq!(body["allocation_roots"][0]["coverage"], "none");

    let response = common::auth::send(
        &state,
        Method::GET,
        &format!(
            "/api/bx-wealth/portfolios/{}?as_of=2025-03-31",
            Uuid::new_v4()
        ),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::NOT_FOUND);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "not_found");

    // Another owner does not see this owner's allocation roots.
    let other = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let other_token = common::auth::access_token(&state.auth, &other);
    let response = common::auth::send(
        &state,
        Method::GET,
        "/api/bx-wealth/portfolios?as_of=2025-03-31",
        None,
        Some(&other_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::FORBIDDEN);

    guard.cleanup().await;
}
