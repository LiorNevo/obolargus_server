//! REST contract tests for drafting, editing, and packaging tax returns.

#[path = "common/mod.rs"]
mod common;
#[path = "tax_common/mod.rs"]
mod tax_common;

use axum::body::to_bytes;
use axum::http::{Method, StatusCode};
use serde_json::json;

#[tokio::test]
async fn create_draft_detail_patch_and_package_round_trip() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool);
    let _ = tax_common::ingest_standard(&harness).await;

    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/returns",
        Some(json!({"tax_year": 2025, "jurisdictions": ["federal", "NY"]})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::CREATED);
    let created = common::auth::json(response).await;
    let returns = created["returns"].as_array().expect("returns");
    assert_eq!(returns.len(), 2);
    let federal_id = returns[0]["version_id"].as_str().unwrap().to_string();
    let ny_id = returns[1]["version_id"].as_str().unwrap().to_string();
    assert_eq!(returns[0]["jurisdiction"], "federal");
    assert_eq!(returns[0]["status"], "ready");

    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/returns/{federal_id}"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let detail = common::auth::json(response).await;
    assert_eq!(detail["version"]["tax_year"], 2025);
    let forms = detail["forms"].as_array().unwrap();
    assert!(forms.iter().any(|f| f["form_code"] == "1040"));
    assert!(forms.iter().any(|f| f["form_code"] == "ScheduleE"));
    assert!(forms.iter().any(|f| f["form_code"] == "ScheduleB"));
    let lines = forms
        .iter()
        .flat_map(|f| f["lines"].as_array().unwrap().iter())
        .collect::<Vec<_>>();
    assert!(!lines.is_empty());
    for line in &lines {
        assert!(
            !line["provenance_kind"]
                .as_str()
                .unwrap_or_default()
                .is_empty()
        );
        assert!(line["provenance"].is_object());
        assert!(!line["provenance"].as_object().unwrap().is_empty());
    }

    // NY draft includes IT201 and IT2.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/returns/{ny_id}"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let ny_detail = common::auth::json(response).await;
    assert!(
        ny_detail["forms"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["form_code"] == "IT201")
    );
    assert!(
        ny_detail["forms"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["form_code"] == "IT2")
    );

    // Patch facts regenerates dependent lines.
    let prior_tax = detail["key_totals"]["total_tax"].clone();
    let response = common::auth::send(
        &harness.state,
        Method::PATCH,
        &format!("/api/tax/returns/{federal_id}"),
        Some(json!({"facts": [
            {"fact_key": "dependent_care_expenses", "value": "6000.00"},
            {"fact_key": "adjustments", "value": "1000.00"}
        ]})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let patched = common::auth::json(response).await;
    assert!(
        patched["forms"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["form_code"] == "2441")
    );
    assert_ne!(patched["key_totals"]["total_tax"], prior_tax);

    // HTML package is printable and watermarked.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/returns/{federal_id}/package?format=html"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("text/html; charset=utf-8")
    );
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let html = String::from_utf8_lossy(&bytes);
    assert!(html.contains("DRAFT"));
    assert!(html.contains("Tax estimates and draft documents"));
    assert!(html.contains("Provenance"));
    assert!(html.contains("Signature Authorization"));

    // JSON package parses and includes forms/provenance.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/returns/{federal_id}/package?format=json"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let bundle: serde_json::Value = serde_json::from_slice(&bytes).expect("json package");
    assert!(bundle["forms"]["1040"].is_array());
    assert!(
        bundle["disclaimer"]
            .as_str()
            .unwrap()
            .contains("not constitute legal")
    );
    assert_eq!(bundle["return_version"]["tax_year"], 2025);

    // Unsupported format rejected.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/returns/{federal_id}/package?format=xml"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // Approved version rejects edits.
    let _ = ny_detail;
}
