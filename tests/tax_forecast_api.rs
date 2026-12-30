//! REST contract, validation, versioning, and ownership tests for tax forecasts.

#[path = "common/mod.rs"]
mod common;
#[path = "tax_common/mod.rs"]
mod tax_common;

use axum::http::{Method, StatusCode};
use serde_json::json;

#[tokio::test]
async fn forecast_create_get_patch_and_validation_contract() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool);
    let _ = tax_common::ingest_standard(&harness).await;

    let body = json!({
        "tax_year": 2026,
        "name": "Base plan",
        "assumptions": [
            {"tax_year": 2026, "key": "wages_tips", "low": "200000", "expected": "250000", "high": "300000", "source": "assumption"},
            {"tax_year": 2029, "key": "capital_gains_net", "low": "0", "expected": "50000", "high": "50000", "source": "assumption"}
        ]
    });
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/forecasts",
        Some(body.clone()),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::CREATED);
    let created = common::auth::json(response).await;
    let scenario_id = created["scenario"]["id"].as_str().unwrap().to_string();
    assert_eq!(created["scenario"]["horizon_years"], 5);
    assert_eq!(created["latest_run"]["horizon_start_year"], 2026);
    assert_eq!(created["latest_run"]["horizon_end_year"], 2030);
    assert_eq!(
        created["latest_run"]["result"]["years"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    assert_eq!(created["latest_run"]["rule_provisional"], true);
    assert!(
        created["latest_run"]["result"]["years"][0]["quarterly_estimates"]["federal"].is_array()
    );

    // Duplicate scenario name conflicts.
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/forecasts",
        Some(body.clone()),
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::CONFLICT);

    // Invalid horizon rejected.
    let mut bad = body.clone();
    bad["name"] = json!("Bad horizon");
    bad["horizon_years"] = json!(3);
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/forecasts",
        Some(bad),
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // Unknown key rejected.
    let mut bad_key = body.clone();
    bad_key["name"] = json!("Bad key");
    bad_key["assumptions"] = json!([{"tax_year": 2026, "key": "unknown", "low": "1", "expected": "2", "high": "3", "source": "assumption"}]);
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/forecasts",
        Some(bad_key),
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // List and get.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/forecasts?tax_year=2026",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let list = common::auth::json(response).await;
    assert!(
        list["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["scenario"]["id"] == scenario_id)
    );

    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/forecasts/{scenario_id}"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let detail = common::auth::json(response).await;
    assert_eq!(detail["runs"].as_array().unwrap().len(), 1);
    let first_tax =
        detail["latest_run"]["result"]["years"][0]["federal"]["expected"]["total_tax"].clone();

    // Patch appends immutable run.
    let response = common::auth::send(
        &harness.state,
        Method::PATCH,
        &format!("/api/tax/forecasts/{scenario_id}"),
        Some(json!({
            "name": "Upside case",
            "assumptions": [
                {"tax_year": 2026, "key": "wages_tips", "low": "250000", "expected": "350000", "high": "400000", "source": "assumption"}
            ]
        })),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let patched = common::auth::json(response).await;
    assert_eq!(patched["latest_run"]["run_version"], 2);
    assert_ne!(
        patched["latest_run"]["result"]["years"][0]["federal"]["expected"]["total_tax"],
        first_tax
    );
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/forecasts/{scenario_id}"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let history = common::auth::json(response).await;
    assert_eq!(history["runs"].as_array().unwrap().len(), 2);

    // Owner isolation.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/forecasts/{scenario_id}"),
        None,
        Some(&harness.bob_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::NOT_FOUND);
}
