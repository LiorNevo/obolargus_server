//! Position movement API tests: validation, ownership, persistence.

#[path = "common/mod.rs"]
mod common;

use axum::http::{Method, StatusCode};
use obolargus_core::common::tx_pool;
use obolargus_server::AppState;
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::PgPool;
use std::str::FromStr;
use uuid::Uuid;

fn primary_state(pool: PgPool) -> (AppState, String) {
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool);
    let actor = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&state.auth, &actor);
    (state, token)
}

fn dec(value: &str) -> Decimal {
    Decimal::from_str(value).unwrap()
}

#[tokio::test]
async fn transfers_validate_input_and_move_positions() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let (state, token) = primary_state(pool.clone());
    let asset = Uuid::new_v4();
    let source = Uuid::new_v4();
    let destination = Uuid::new_v4();
    for (portfolio, name) in [(source, "Source"), (destination, "Destination")] {
        sqlx::query(
            "INSERT INTO portfolios (id, name, purpose, created_by)
             VALUES ($1, $2, $2, 'owner')",
        )
        .bind(portfolio)
        .bind(name)
        .execute(&pool)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO assets (id, asset_type, display_name, currency)
         VALUES ($1, 'equity', 'Test Asset', 'USD')",
    )
    .bind(asset)
    .execute(&pool)
    .await
    .unwrap();

    let uri = format!("/api/portfolios/{source}/transfers");
    let valid = json!({
        "asset_id": asset,
        "to_portfolio_id": destination,
        "quantity": "2.5",
        "effective_date": "2026-03-01",
    });
    let response = common::auth::send(
        &state,
        Method::POST,
        &uri,
        Some(valid.clone()),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["event_type"], "transfer");
    assert_eq!(body["portfolio_id"], source.to_string());
    assert_eq!(body["to_portfolio_id"], destination.to_string());
    assert_eq!(body["asset_id"], asset.to_string());
    assert_eq!(body["quantity"], "2.5");
    assert_eq!(body["effective_date"], "2026-03-01");
    assert!(body["event_id"].is_string());

    let source_quantity: Decimal = sqlx::query_scalar(
        "SELECT quantity FROM positions WHERE portfolio_id = $1 AND asset_id = $2",
    )
    .bind(source)
    .bind(asset)
    .fetch_one(&pool)
    .await
    .unwrap();
    let destination_quantity: Decimal = sqlx::query_scalar(
        "SELECT quantity FROM positions WHERE portfolio_id = $1 AND asset_id = $2",
    )
    .bind(destination)
    .bind(asset)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(source_quantity, dec("-2.5"));
    assert_eq!(destination_quantity, dec("2.5"));
    let stored_events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored_events, 1);

    // Non-decimal quantity.
    let mut bad = valid.clone();
    bad["quantity"] = json!("not-a-number");
    let response = common::auth::send(&state, Method::POST, &uri, Some(bad), Some(&token)).await;
    let response = common::auth::assert_status(response, StatusCode::BAD_REQUEST);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "validation_error");

    // Non-positive quantities.
    for quantity in ["0", "-1"] {
        let mut bad = valid.clone();
        bad["quantity"] = json!(quantity);
        let response =
            common::auth::send(&state, Method::POST, &uri, Some(bad), Some(&token)).await;
        let response = common::auth::assert_status(response, StatusCode::BAD_REQUEST);
        let body = common::auth::json(response).await;
        assert_eq!(body["error"]["code"], "validation_error");
    }

    // Invalid effective date.
    let mut bad = valid.clone();
    bad["effective_date"] = json!("03/01/2026");
    let response = common::auth::send(&state, Method::POST, &uri, Some(bad), Some(&token)).await;
    let response = common::auth::assert_status(response, StatusCode::BAD_REQUEST);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "invalid_time");

    // Moving into the same portfolio is rejected without writing an event.
    let mut bad = valid.clone();
    bad["to_portfolio_id"] = json!(source);
    let response = common::auth::send(&state, Method::POST, &uri, Some(bad), Some(&token)).await;
    let response = common::auth::assert_status(response, StatusCode::BAD_REQUEST);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "validation_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid movement")
    );

    // Unknown asset fails the database invariant and maps to a stable label.
    let mut bad = valid.clone();
    bad["asset_id"] = json!(Uuid::new_v4());
    let response = common::auth::send(&state, Method::POST, &uri, Some(bad), Some(&token)).await;
    let response = common::auth::assert_status(response, StatusCode::BAD_REQUEST);
    let body = common::auth::json(response).await;
    assert_eq!(body["error"]["code"], "validation_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("infrastructure")
    );

    let stored_events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored_events, 1);
    guard.cleanup().await;
}

#[tokio::test]
async fn transfers_reject_non_primary_owner_and_missing_database() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool.clone());
    let actor = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let token = common::auth::access_token(&state.auth, &actor);
    let source = Uuid::new_v4();
    let uri = format!("/api/portfolios/{source}/transfers");
    let body = json!({
        "asset_id": Uuid::new_v4(),
        "to_portfolio_id": Uuid::new_v4(),
        "quantity": "1",
        "effective_date": "2026-03-01",
    });
    let response =
        common::auth::send(&state, Method::POST, &uri, Some(body.clone()), Some(&token)).await;
    let response = common::auth::assert_status(response, StatusCode::FORBIDDEN);
    let error = common::auth::json(response).await;
    assert_eq!(error["error"]["code"], "forbidden");

    // Missing database reports 503 before validating the body.
    let mut no_database = common::auth::auth_harness().state;
    no_database.pool = None;
    let actor = common::auth::seed_actor(&no_database.auth, common::auth::ALICE, None);
    let no_database_token = common::auth::access_token(&no_database.auth, &actor);
    let response = common::auth::send(
        &no_database,
        Method::POST,
        &uri,
        Some(body.clone()),
        Some(&no_database_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::SERVICE_UNAVAILABLE);
    let error = common::auth::json(response).await;
    assert_eq!(error["error"]["code"], "database_unavailable");

    // Unsupported media type is rejected by the JSON extractor.
    drop(body);
    let response = common::auth::raw_send(
        &state,
        Method::POST,
        &uri,
        b"{}".to_vec(),
        Some("text/plain"),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    guard.cleanup().await;
}
