//! Owner isolation, identifier masking, and no-transmission security checks.

#[path = "common/mod.rs"]
mod common;
#[path = "tax_common/mod.rs"]
mod tax_common;

use axum::http::{Method, StatusCode};
use serde_json::json;

#[tokio::test]
async fn tax_routes_enforce_owner_only_access_across_resources() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool.clone());
    let _ = tax_common::ingest_standard(&harness).await;

    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/forecasts",
        Some(json!({"tax_year": 2026, "name": "Owner A"})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::CREATED);
    let scenario_id = common::auth::json(response).await["scenario"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/returns",
        Some(json!({"tax_year": 2025, "jurisdictions": ["federal"]})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::CREATED);
    let version_id = common::auth::json(response).await["returns"][0]["version_id"]
        .as_str()
        .unwrap()
        .to_string();

    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/documents?tax_year=2025",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let docs = common::auth::json(response).await;
    let doc_id = docs["items"][0]["id"].as_str().unwrap().to_string();
    let content_url = docs["items"][0]["content_url"]
        .as_str()
        .unwrap()
        .to_string();

    // Bob sees his own empty overview, never Alice's documents/forecast/return.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/overview",
        None,
        Some(&harness.bob_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let bob_overview = common::auth::json(response).await;
    assert_eq!(bob_overview["years"].as_array().map(Vec::len), Some(0));

    for (method, path) in [
        (Method::GET, format!("/api/tax/documents/{doc_id}")),
        (Method::GET, format!("/api/tax/forecasts/{scenario_id}")),
        (Method::GET, format!("/api/tax/returns/{version_id}")),
        (
            Method::GET,
            format!("/api/tax/returns/{version_id}/package?format=html"),
        ),
        (Method::GET, content_url.clone()),
    ] {
        let response = common::auth::send(
            &harness.state,
            method,
            &path,
            None,
            Some(&harness.bob_token),
        )
        .await;
        assert!(
            response.status() == StatusCode::NOT_FOUND
                || response.status() == StatusCode::FORBIDDEN,
            "expected owner denial for {path}, got {}",
            response.status()
        );
    }

    // Unauthenticated requests are denied.
    let response =
        common::auth::send(&harness.state, Method::GET, "/api/tax/overview", None, None).await;
    common::auth::assert_status(response, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn responses_and_audit_do_not_leak_full_identifiers() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool.clone());
    let _ = tax_common::ingest_standard(&harness).await;
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/overview",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    let text = body.to_string();
    assert!(!text.contains("670-84-9259"));
    assert!(!text.contains("111-49-3432"));
    assert!(body["household"]["taxpayers"][0]["ssn_last4"] == "9259");

    let leaks: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM tax_audit_events WHERE owner_id=$1 AND (metadata ? 'ssn' OR metadata ? 'account_number' OR summary ~ '\\d{3}-\\d{2}-\\d{4}')",
    )
    .bind(&harness.alice_owner)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(leaks, 0);

    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/documents?tax_year=2025",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let docs = common::auth::json(response).await;
    assert!(docs.to_string().contains("****"));
    assert!(!docs.to_string().contains("12-3456789"));
}
