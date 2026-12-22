//! Unified portfolio tree API: bootstrap, reads, writes, and ownership.

#[path = "common/mod.rs"]
mod common;

use axum::http::{Method, StatusCode};
use obolargus_core::common::tx_pool;
use obolargus_server::AppState;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

fn primary_state(pool: PgPool) -> (AppState, String) {
    let mut state = common::auth::auth_harness().state;
    state.pool = Some(pool);
    let actor = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&state.auth, &actor);
    (state, token)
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

fn child_by_name<'a>(node: &'a Value, name: &str) -> Option<&'a Value> {
    node.get("children")?
        .as_array()?
        .iter()
        .find(|child| child["name"] == name)
}

#[tokio::test]
async fn unified_tree_bootstrap_and_crud_routes() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let (state, token) = primary_state(pool.clone());

    let (status, body) = request(
        &state,
        Method::GET,
        "/api/portfolios?as_of=2026-08-15",
        None,
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let roots = body["roots"].as_array().expect("roots");
    let names: Vec<&str> = roots
        .iter()
        .map(|root| root["name"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(names, vec!["Nevo Family", "Ariela", "Nadav"]);
    let nevo = &roots[0];
    for expected in [
        "Savings & Pension",
        "BX Wealth",
        "Real Estate",
        "Cash",
        "Debts",
        "Lian",
        "Orian",
    ] {
        assert!(
            child_by_name(nevo, expected).is_some(),
            "missing {expected}"
        );
    }
    let lian = child_by_name(nevo, "Lian").expect("lian");
    assert!(child_by_name(lian, "Lian IRA").is_some());
    assert!(child_by_name(lian, "Lian Step").is_some());
    let orian = child_by_name(nevo, "Orian").expect("orian");
    assert!(child_by_name(orian, "Orian Step").is_some());

    let ariela = &roots[1];
    let ariela_id = ariela["portfolio_id"].as_str().expect("ariela id");
    let (status, created) = request(
        &state,
        Method::POST,
        "/api/portfolios",
        Some(json!({ "parent_id": ariela_id, "name": "Ariela Brokerage" })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let created_id = created["portfolio_id"].as_str().expect("created id");

    let (status, duplicate) = request(
        &state,
        Method::POST,
        "/api/portfolios",
        Some(json!({ "parent_id": ariela_id, "name": "ariela brokerage" })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{duplicate}");

    let (status, renamed) = request(
        &state,
        Method::PATCH,
        &format!("/api/portfolios/{created_id}"),
        Some(json!({ "name": "Ariela Brokerage Renamed" })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{renamed}");
    assert_eq!(renamed["portfolio_id"], created_id);
    assert_eq!(renamed["name"], "Ariela Brokerage Renamed");

    let (status, root_patch) = request(
        &state,
        Method::PATCH,
        &format!("/api/portfolios/{ariela_id}"),
        Some(json!({ "name": "Not Allowed" })),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{root_patch}");

    let (status, detail) = request(
        &state,
        Method::GET,
        &format!("/api/portfolios/{created_id}?as_of=2026-08-15"),
        None,
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["portfolio"]["portfolio_id"], created_id);
    assert_eq!(detail["portfolio"]["path"].as_array().unwrap().len(), 2);
    assert_eq!(detail["currency"], "USD");
    assert!(detail["as_of"].as_str().is_some());
    assert!(detail["portfolio"]["holdings"].is_array());
    assert!(detail["portfolio"]["allocations"].is_array());
    assert!(detail["portfolio"]["children"].is_array());

    // Query validation uses the shared invalid_time code.
    for (path, code) in [
        ("/api/portfolios?as_of=not-a-date", "invalid_time"),
        ("/api/portfolios?known_as_of=not-a-date", "invalid_time"),
        (
            &format!("/api/portfolios/{created_id}?as_of=2027-01-15"),
            "",
        ),
    ] {
        let (status, body) = request(&state, Method::GET, path, None, &token).await;
        if status == StatusCode::BAD_REQUEST {
            assert_eq!(body["error"]["code"], code);
        } else {
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
        }
    }

    // The retired BX portfolio routes are absent.
    for path in [
        "/api/bx-wealth/portfolios".to_string(),
        format!("/api/bx-wealth/portfolios/{created_id}"),
    ] {
        let response = common::auth::send(&state, Method::GET, &path, None, Some(&token)).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }

    let (status, _) = request(
        &state,
        Method::GET,
        &format!("/api/portfolios/{}?as_of=2026-08-15", Uuid::new_v4()),
        None,
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    guard.cleanup().await;
}

#[tokio::test]
async fn owner_scope_prevents_foreign_reads_while_returning_own_empty_tree() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let (state, token) = primary_state(pool.clone());
    let (status, body) = request(
        &state,
        Method::GET,
        "/api/portfolios?as_of=2026-08-15",
        None,
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let ariela_id = body["roots"][1]["portfolio_id"]
        .as_str()
        .unwrap()
        .to_string();

    let bob = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let bob_token = common::auth::access_token(&state.auth, &bob);
    let (status, bob_tree) = request(
        &state,
        Method::GET,
        "/api/portfolios?as_of=2026-08-15",
        None,
        &bob_token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bob_tree["roots"].as_array().unwrap().len(), 3);
    assert!(bob_tree["value"].is_null());
    assert!(
        !bob_tree.to_string().contains(&ariela_id),
        "bob response must not contain alice ids"
    );

    let (status, foreign) = request(
        &state,
        Method::GET,
        &format!("/api/portfolios/{ariela_id}?as_of=2026-08-15"),
        None,
        &bob_token,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(!foreign.to_string().contains("Ariela"));
    guard.cleanup().await;
}
