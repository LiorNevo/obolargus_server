//! Unified portfolio tree allocation and import-destination API tests.

#[path = "common/mod.rs"]
mod common;

use std::str::FromStr;

use axum::http::{Method, StatusCode};
use chrono::{DateTime, Utc};
use obolargus_core::common::tx_pool;
use obolargus_core::domain::id::{AssetId, DomainId, PortfolioId};
use obolargus_core::imports::session::ImportRecord;
use obolargus_core::portfolio_allocations::apply_position_with_source;
use obolargus_core::portfolio_tree::{
    CreatePortfolioNode, create_portfolio_node, ensure_portfolio_tree, parse_valid,
};
use obolargus_core::temporal::{FactInput, FactSubject, FactValue, KnownAt, write_fact};
use obolargus_server::AppState;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

fn dec(value: &str) -> Decimal {
    Decimal::from_str(value).expect("decimal")
}

fn instant(raw: &str) -> DateTime<Utc> {
    raw.parse().expect("instant")
}

fn known(raw: &str) -> KnownAt {
    KnownAt::new(instant(raw)).expect("known")
}

fn valid(raw: &str) -> obolargus_core::temporal::ValidAt {
    parse_valid(Some(raw)).expect("valid")
}

fn find_node<'a>(roots: &'a [Value], name: &str) -> Option<&'a Value> {
    for root in roots {
        if root["name"] == name {
            return Some(root);
        }
        if let Some(children) = root["children"].as_array()
            && let Some(found) = find_node(children, name)
        {
            return Some(found);
        }
    }
    None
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
            "unrealized_total": "1000",
        }),
        target_entity_type: None,
        target_entity_id: None,
        source_page: Some(1),
        status: "staged".to_string(),
        reason: None,
        created_at: known_at,
    }
}

async fn seed_position_value(pool: &PgPool, portfolio_id: Uuid, value: &str, remaining: &str) {
    let asset = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO assets (id, asset_type, display_name, currency)
         VALUES ($1, 'stock', 'Position asset', 'USD')",
    )
    .bind(asset)
    .execute(pool)
    .await
    .expect("asset");
    sqlx::query(
        "INSERT INTO position_history
             (id, portfolio_id, asset_id, valid_at, known_at, quantity, source, event_id)
         VALUES ($1, $2, $3, '2025-03-31T00:00:00Z', '2025-04-01T00:00:00Z',
                 1, 'test:position', NULL)",
    )
    .bind(Uuid::new_v4())
    .bind(portfolio_id)
    .bind(asset)
    .execute(pool)
    .await
    .expect("position");
    write_fact(
        pool,
        FactInput {
            subject: FactSubject::Asset(AssetId::from_uuid(asset)),
            fact_type: "nav".to_string(),
            valid_at: valid("2025-03-31"),
            known_at: known("2025-04-01T00:00:00Z"),
            source: "test:valuation".to_string(),
            value: FactValue::Decimal { value: dec(value) },
        },
    )
    .await
    .expect("value fact");
    write_fact(
        pool,
        FactInput {
            subject: FactSubject::Portfolio(PortfolioId::from_uuid(portfolio_id)),
            fact_type: "portfolio_remaining_capital".to_string(),
            valid_at: valid("2025-03-31"),
            known_at: known("2025-04-01T00:00:00Z"),
            source: "test:valuation:remaining".to_string(),
            value: FactValue::Decimal {
                value: dec(remaining),
            },
        },
    )
    .await
    .expect("remaining fact");
}

fn state_with(pool: PgPool) -> (AppState, String, String) {
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool);
    let actor = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&state.auth, &actor);
    (state, token, actor.id.to_string())
}

async fn get_portfolios(state: &AppState, token: &str, query: &str) -> Value {
    let response = common::auth::send(
        state,
        Method::GET,
        &format!("/api/portfolios{query}"),
        None,
        Some(token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    common::auth::json(response).await
}

#[tokio::test]
async fn shared_interest_nets_household_and_nadav_tree_without_double_counting() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let (state, token, owner) = state_with(pool.clone());
    let roots = ensure_portfolio_tree(&pool, &owner, false, Utc::now())
        .await
        .expect("bootstrap tree");
    let nevo = roots.nevo_family.as_uuid();
    let nadav = roots.nadav.as_uuid();
    let bx_id: Uuid = sqlx::query_scalar(
        "SELECT portfolio_id FROM portfolio_tree_nodes
         WHERE owner_id = $1 AND starter_key = 'bx_wealth'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("bx starter");
    let recipient = create_portfolio_node(
        &pool,
        &owner,
        CreatePortfolioNode {
            parent_id: nadav,
            name: "Private Equity".to_string(),
            purpose: None,
        },
    )
    .await
    .expect("recipient")
    .portfolio_id;
    seed_position_value(&pool, bx_id, "300", "1000").await;

    let record = position_record(&owner, instant("2026-02-01T00:00:00Z"));
    let mut tx = pool.begin().await.expect("tx");
    apply_position_with_source(
        &mut tx,
        &owner,
        bx_id,
        recipient,
        &record,
        dec("0.7"),
        instant("2026-02-01T00:00:00Z"),
        4,
    )
    .await
    .expect("allocation");
    tx.commit().await.expect("commit");

    let body = get_portfolios(&state, &token, "?as_of=2025-03-31").await;
    let roots_json = body["roots"].as_array().expect("roots");
    assert_eq!(roots_json.len(), 3);
    let nevo_node = find_node(roots_json, "Nevo Family").expect("Nevo Family");
    assert_eq!(nevo_node["portfolio_id"], nevo.to_string());
    assert_eq!(nevo_node["value"], "300");
    let bx_node = find_node(roots_json, "BX Wealth").expect("BX Wealth");
    assert_eq!(bx_node["portfolio_id"], bx_id.to_string());
    assert_eq!(bx_node["value"], "300");
    assert_eq!(bx_node["remaining_invested_capital"], "300");
    let nadav_node = find_node(roots_json, "Nadav").expect("Nadav root");
    assert_eq!(nadav_node["portfolio_id"], nadav.to_string());
    assert_eq!(nadav_node["value"], "700");
    let pe_node = find_node(roots_json, "Private Equity").expect("Private Equity");
    assert_eq!(pe_node["portfolio_id"], recipient.to_string());
    assert_eq!(pe_node["value"], "700");
    assert_eq!(pe_node["allocations"].as_array().unwrap().len(), 1);
    assert_eq!(pe_node["allocations"][0]["share"], "0.7");
    assert_eq!(pe_node["allocations"][0]["value"], "700");
    assert_eq!(pe_node["allocations"][0]["realized_value"], "100");
    assert_eq!(
        pe_node["allocations"][0]["remaining_invested_capital"],
        "700"
    );
    let total: Decimal = roots_json
        .iter()
        .filter_map(|root| root["value"].as_str())
        .map(dec)
        .sum();
    assert_eq!(total, dec("1000"));

    let response = common::auth::send(
        &state,
        Method::GET,
        &format!("/api/portfolios/{recipient}?as_of=2025-03-31"),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let detail = common::auth::json(response).await;
    let allocation = &detail["portfolio"]["allocations"][0];
    assert_eq!(allocation["source_portfolio_id"], bx_id.to_string());
    assert_eq!(allocation["source_portfolio_name"], "BX Wealth");
    assert_eq!(allocation["business_unit"], "BX");
    assert_eq!(allocation["fund_code"], "BXG");
    assert_eq!(allocation["investment_name"], "7 Brew BXG Common Equity");
    assert_eq!(allocation["share"], "0.7");
    assert_eq!(allocation["value"], "700");
    assert_eq!(allocation["realized_value"], "100");
    assert!(detail["activity"].is_null());

    // Earlier knowledge excludes the later allocation position while the
    // source position remains visible.
    let early = get_portfolios(&state, &token, "?as_of=2025-03-31&known_as_of=2025-06-01").await;
    assert!(find_node(early["roots"].as_array().unwrap(), "Nadav").unwrap()["value"].is_null());
    assert_eq!(
        find_node(early["roots"].as_array().unwrap(), "BX Wealth").unwrap()["value"],
        "300"
    );

    // Another owner sees only their own empty three-root tree.
    let bob = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let bob_token = common::auth::access_token(&state.auth, &bob);
    let bob_body = get_portfolios(&state, &bob_token, "?as_of=2025-03-31").await;
    assert_eq!(bob_body["roots"].as_array().unwrap().len(), 3);
    assert!(bob_body["value"].is_null());

    guard.cleanup().await;
}

#[tokio::test]
async fn destination_patch_and_share_mapping_commit_allocate_across_roots() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let (state, token, owner) = state_with(pool.clone());
    let roots = ensure_portfolio_tree(&pool, &owner, false, Utc::now())
        .await
        .expect("bootstrap tree");
    let nevo = roots.nevo_family.as_uuid();
    let nadav = roots.nadav.as_uuid();
    let recipient = create_portfolio_node(
        &pool,
        &owner,
        CreatePortfolioNode {
            parent_id: nadav,
            name: "Private Equity".to_string(),
            purpose: None,
        },
    )
    .await
    .expect("recipient")
    .portfolio_id;
    seed_position_value(&pool, nevo, "300", "1000").await;

    let response = common::auth::send(
        &state,
        Method::POST,
        "/api/imports",
        Some(json!({ "kind": "upload" })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let session = common::auth::json(response).await;
    let session_id: Uuid = session["id"].as_str().unwrap().parse().expect("session id");
    assert!(session["destination_portfolio_id"].is_null());

    let response = common::auth::send(
        &state,
        Method::PATCH,
        &format!("/api/imports/{session_id}/destination"),
        Some(json!({ "portfolio_id": nevo })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let destination = common::auth::json(response).await;
    assert_eq!(destination["session_id"], session_id.to_string());
    assert_eq!(destination["destination_portfolio_id"], nevo.to_string());

    let record_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO import_records
             (id, session_id, owner_id, record_type, natural_key, adapter_id,
              adapter_version, payload, source_page, status, created_at)
         VALUES ($1, $2, $3, 'position',
                 'investment_breakdown:2025-03-31:bxg:7 brew',
                 'investment_breakdown', '1.0.0', $4, 1, 'staged',
                 '2026-02-01T00:00:00Z')",
    )
    .bind(record_id)
    .bind(session_id)
    .bind(&owner)
    .bind(json!({
        "source": "investment_breakdown",
        "as_of_date": "2025-03-31",
        "business_unit": "BX",
        "fund_code": "BXG",
        "investment_name": "7 Brew BXG Common Equity",
        "investment_date": "2024-01-15",
        "capital_invested": "1000",
        "realized_total": "200",
        "unrealized_total": "1000",
    }))
    .execute(&pool)
    .await
    .expect("staged record");
    sqlx::query("UPDATE import_sessions SET status = 'review', phase = 'review' WHERE id = $1")
        .bind(session_id)
        .execute(&pool)
        .await
        .expect("review status");

    let response = common::auth::send(
        &state,
        Method::POST,
        &format!("/api/imports/{session_id}/mappings"),
        Some(json!({
            "source_type": "position",
            "source_key": "investment_breakdown:2025-03-31:bxg:7 brew",
            "target_entity_type": "portfolio",
            "target_entity_id": recipient,
            "share": "0.7"
        })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);

    let response = common::auth::send(
        &state,
        Method::GET,
        &format!("/api/imports/{session_id}/preview"),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let preview = common::auth::json(response).await;
    assert_eq!(preview["can_commit"], true, "{preview}");
    assert_eq!(preview["destination_portfolio_id"], nevo.to_string());
    assert_eq!(
        preview["record_assignments"][0]["assignment_source"],
        "mapping"
    );
    assert_eq!(
        preview["record_assignments"][0]["effective_destination_portfolio_id"],
        recipient.to_string()
    );
    assert_eq!(
        preview["record_assignments"][0]["scope"],
        "portfolio_required"
    );
    assert_eq!(preview["record_assignments"][0]["share"], "0.7");

    let response = common::auth::send(
        &state,
        Method::POST,
        &format!("/api/imports/{session_id}/commit"),
        Some(json!({})),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let report = common::auth::json(response).await;
    assert_eq!(report["counts"]["records"]["position"], 1);

    let response = common::auth::send(
        &state,
        Method::PATCH,
        &format!("/api/imports/{session_id}/destination"),
        Some(json!({ "portfolio_id": nevo })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let (source_id, share): (Option<Uuid>, Decimal) = sqlx::query_as(
        "SELECT source_portfolio_id, holdings_share
         FROM allocation_holdings WHERE owner_id = $1 AND portfolio_id = $2",
    )
    .bind(&owner)
    .bind(recipient)
    .fetch_one(&pool)
    .await
    .expect("holding");
    assert_eq!(source_id, Some(nevo));
    assert_eq!(share, dec("0.7"));
    let allocated: Vec<Decimal> = sqlx::query_scalar(
        "SELECT allocated_amount FROM allocation_datapoints
         WHERE owner_id = $1 AND portfolio_id = $2 ORDER BY kind",
    )
    .bind(&owner)
    .bind(recipient)
    .fetch_all(&pool)
    .await
    .expect("datapoints");
    assert_eq!(allocated, vec![dec("100"), dec("700")]);

    let body = get_portfolios(&state, &token, "?as_of=2025-03-31").await;
    let roots_json = body["roots"].as_array().unwrap();
    assert_eq!(
        find_node(roots_json, "Nevo Family").unwrap()["value"],
        "300"
    );
    assert_eq!(find_node(roots_json, "Nadav").unwrap()["value"], "700");
    let total: Decimal = roots_json
        .iter()
        .filter_map(|root| root["value"].as_str())
        .map(dec)
        .sum();
    assert_eq!(total, dec("1000"));

    // A foreign portfolio cannot be chosen as the destination.
    let response = common::auth::send(
        &state,
        Method::PATCH,
        &format!("/api/imports/{session_id}/destination"),
        Some(json!({ "portfolio_id": Uuid::new_v4() })),
        Some(&token),
    )
    .await;
    assert!(matches!(
        response.status(),
        StatusCode::BAD_REQUEST | StatusCode::CONFLICT
    ));

    guard.cleanup().await;
}
