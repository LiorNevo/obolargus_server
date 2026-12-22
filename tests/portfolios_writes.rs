//! Server CRUD error statuses and owner scoping for unified portfolios.

#[path = "common/mod.rs"]
mod common;

use axum::http::{Method, StatusCode};
use obolargus_core::common::tx_pool;
use obolargus_server::AppState;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

fn state_with(pool: PgPool) -> (AppState, String, String) {
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool);
    let alice = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&state.auth, &alice);
    (state, token, alice.id.to_string())
}

async fn request(
    state: &AppState,
    method: Method,
    uri: &str,
    body: Option<Value>,
    token: &str,
) -> (StatusCode, Value) {
    let response = common::auth::send(state, method, uri, body, Some(token)).await;
    let status = response.status();
    let body = common::auth::json(response).await;
    (status, body)
}

#[tokio::test]
async fn create_and_patch_validate_statuses_envelopes_and_ownership() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let (state, token, _owner) = state_with(pool.clone());
    let (status, tree) = request(
        &state,
        Method::GET,
        "/api/portfolios?as_of=2026-08-15",
        None,
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    let nevo = tree["roots"][0]["portfolio_id"]
        .as_str()
        .unwrap()
        .to_string();
    let ariela = tree["roots"][1]["portfolio_id"]
        .as_str()
        .unwrap()
        .to_string();

    for (name, expected) in [
        (
            json!({ "parent_id": ariela }),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({ "parent_id": ariela, "name": "   " }),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({ "parent_id": Uuid::new_v4(), "name": "Foreign" }),
            StatusCode::NOT_FOUND,
        ),
    ] {
        let (status, body) =
            request(&state, Method::POST, "/api/portfolios", Some(name), &token).await;
        assert!(
            status == expected || status == StatusCode::BAD_REQUEST,
            "unexpected {status}: {body}"
        );
        if status == StatusCode::BAD_REQUEST {
            assert_eq!(body["error"]["code"], "validation_error");
        }
    }

    let (status, created) = request(
        &state,
        Method::POST,
        "/api/portfolios",
        Some(json!({ "parent_id": ariela, "name": "  Brokerage  ", "purpose": "Taxable" })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let id = created["portfolio_id"].as_str().unwrap().to_string();
    assert_eq!(created["name"], "Brokerage");
    assert_eq!(created["path"].as_array().unwrap().len(), 2);

    let (status, child) = request(
        &state,
        Method::POST,
        "/api/portfolios",
        Some(json!({ "parent_id": id, "name": "Nested" })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{child}");
    let child_id = child["portfolio_id"].as_str().unwrap().to_string();

    // Empty PATCH, unknown id, cycle, root, and duplicate sibling.
    for (path, body, expected) in [
        (
            format!("/api/portfolios/{id}"),
            json!({}),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/api/portfolios/{}", Uuid::new_v4()),
            json!({ "name": "Missing" }),
            StatusCode::NOT_FOUND,
        ),
        (
            format!("/api/portfolios/{id}"),
            json!({ "parent_id": "not-a-uuid" }),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/api/portfolios/{id}"),
            json!({ "parent_id": child_id }),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/api/portfolios/{ariela}"),
            json!({ "name": "Root Rename" }),
            StatusCode::FORBIDDEN,
        ),
    ] {
        let (status, response) = request(&state, Method::PATCH, &path, Some(body), &token).await;
        assert_eq!(status, expected, "{path}: {response}");
        assert!(response["error"]["code"].is_string());
        assert!(response["error"]["message"].is_string());
    }

    // Move across roots preserves identity and updates path.
    let (status, moved) = request(
        &state,
        Method::PATCH,
        &format!("/api/portfolios/{id}"),
        Some(json!({ "parent_id": nevo, "name": "Moved Brokerage" })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{moved}");
    assert_eq!(moved["portfolio_id"], id);
    assert_eq!(moved["parent_id"], nevo);
    assert_eq!(moved["path"].as_array().unwrap().len(), 2);

    // Same name in a different branch is allowed; moving it beside the
    // original sibling conflicts.
    let (status, dup) = request(
        &state,
        Method::POST,
        "/api/portfolios",
        Some(json!({ "parent_id": ariela, "name": "Moved Brokerage" })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{dup}");
    let dup_id = dup["portfolio_id"].as_str().unwrap().to_string();
    let (status, duplicate_move) = request(
        &state,
        Method::PATCH,
        &format!("/api/portfolios/{dup_id}"),
        Some(json!({ "parent_id": nevo })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{duplicate_move}");
    assert_eq!(duplicate_move["error"]["code"], "conflict");

    // Bob cannot write into Alice's tree (404 without existence leakage).
    let bob = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let bob_token = common::auth::access_token(&state.auth, &bob);
    let (status, body) = request(
        &state,
        Method::PATCH,
        &format!("/api/portfolios/{id}"),
        Some(json!({ "name": "Hijacked" })),
        &bob_token,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(!body.to_string().contains("Moved Brokerage"));
    let (status, _) = request(
        &state,
        Method::POST,
        "/api/portfolios",
        Some(json!({ "parent_id": nevo, "name": "Foreign Child" })),
        &bob_token,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    guard.cleanup().await;
}

#[tokio::test]
async fn transfers_reject_foreign_or_unknown_tree_portfolios() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let (state, token, _owner) = state_with(pool.clone());
    let (status, tree) = request(
        &state,
        Method::GET,
        "/api/portfolios?as_of=2026-08-15",
        None,
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let nevo = tree["roots"][0]["portfolio_id"]
        .as_str()
        .unwrap()
        .to_string();
    let ariela = tree["roots"][1]["portfolio_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (status, moved) = request(
        &state,
        Method::POST,
        &format!("/api/portfolios/{nevo}/transfers"),
        Some(json!({
            "asset_id": Uuid::new_v4(),
            "to_portfolio_id": ariela,
            "quantity": "1",
            "effective_date": "2026-03-01"
        })),
        &token,
    )
    .await;
    // Known tree portfolios pass ownership validation; the unknown asset is
    // then rejected by the domain layer.
    assert_eq!(status, StatusCode::BAD_REQUEST, "{moved}");
    assert_eq!(moved["error"]["code"], "validation_error");

    let (status, unknown) = request(
        &state,
        Method::POST,
        &format!("/api/portfolios/{}/transfers", Uuid::new_v4()),
        Some(json!({
            "asset_id": Uuid::new_v4(),
            "to_portfolio_id": ariela,
            "quantity": "1",
            "effective_date": "2026-03-01"
        })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}");
    assert_eq!(unknown["error"]["code"], "not_found");
    guard.cleanup().await;
}
