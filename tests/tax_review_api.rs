//! REST contract tests for review item resolution, approval, and e-file handoff.

#[path = "common/mod.rs"]
mod common;
#[path = "tax_common/mod.rs"]
mod tax_common;

use axum::body::to_bytes;
use axum::http::{Method, StatusCode};
use serde_json::json;
use uuid::Uuid;

async fn draft_federal(harness: &tax_common::TaxHarness) -> String {
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/returns",
        Some(json!({"tax_year": 2025, "jurisdictions": ["federal"]})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::CREATED);
    let body = common::auth::json(response).await;
    body["returns"][0]["version_id"]
        .as_str()
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn review_resolution_approval_and_efile_handoff_contract() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool.clone());
    let _ = tax_common::ingest_standard(&harness).await;
    let version_id = draft_federal(&harness).await;
    let version_uuid: Uuid = version_id.parse().unwrap();

    // Blocking item blocks approval and cannot be acknowledged.
    let household_id: Uuid =
        sqlx::query_scalar("SELECT household_id FROM tax_return_versions WHERE id=$1")
            .bind(version_uuid)
            .fetch_one(&pool)
            .await
            .unwrap();
    let item_id: Uuid = sqlx::query_scalar(
        r#"INSERT INTO tax_review_items
              (id, owner_id, household_id, tax_year, jurisdiction, return_version_id, code,
               severity, message, entity_ref, status, created_at, updated_at)
           VALUES ($1,$2,$3,2025,'federal',$4,'manual_review','blocking','Check item','{}'::jsonb,'open',NOW(),NOW())
           RETURNING id"#,
    )
    .bind(Uuid::new_v4())
    .bind(&harness.alice_owner)
    .bind(household_id)
    .bind(version_uuid)
    .fetch_one(&pool)
    .await
    .unwrap();

    let response = common::auth::send(
        &harness.state,
        Method::POST,
        &format!("/api/tax/returns/{version_id}/approve"),
        Some(json!({})),
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::CONFLICT);

    let response = common::auth::send(
        &harness.state,
        Method::PATCH,
        &format!("/api/tax/review-items/{item_id}"),
        Some(json!({"status": "acknowledged"})),
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    let response = common::auth::send(
        &harness.state,
        Method::PATCH,
        &format!("/api/tax/review-items/{item_id}"),
        Some(json!({"status": "resolved", "resolution_note": "Verified manually"})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let resolved = common::auth::json(response).await;
    assert_eq!(resolved["status"], "resolved");

    // Draft e-file request is rejected.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/returns/{version_id}/package?format=efile"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::CONFLICT);

    // Approve and lock.
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        &format!("/api/tax/returns/{version_id}/approve"),
        Some(json!({"comment": "Reviewed"})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let approved = common::auth::json(response).await;
    assert_eq!(approved["version"]["status"], "approved");
    assert!(approved["version"]["locked_at"].is_string());
    assert!(approved["package_manifest"].is_object());

    // Patch after approval conflicts.
    let response = common::auth::send(
        &harness.state,
        Method::PATCH,
        &format!("/api/tax/returns/{version_id}"),
        Some(json!({"facts": [{"fact_key": "adjustments", "value": "100"}]})),
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::CONFLICT);

    // Approved e-file handoff returns ZIP with manifest scope.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/returns/{version_id}/package?format=efile"),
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
        Some("application/zip")
    );
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert!(bytes.starts_with(b"PK"));
    let audit_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM tax_audit_events WHERE owner_id=$1 AND event_type='efile_handoff_exported'",
    )
    .bind(&harness.alice_owner)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(audit_count >= 1);

    // Invalid handoff (missing required 1040 lines) returns 422.
    let invalid_id = draft_federal(&harness).await;
    let invalid_uuid: Uuid = invalid_id.parse().unwrap();
    sqlx::query("DELETE FROM tax_form_lines WHERE return_version_id=$1 AND form_code='1040' AND line_code='11'")
        .bind(invalid_uuid)
        .execute(&pool)
        .await
        .unwrap();
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        &format!("/api/tax/returns/{invalid_id}/approve"),
        Some(json!({})),
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/returns/{invalid_id}/package?format=efile"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::UNPROCESSABLE_ENTITY);
    let error = common::auth::json(response).await;
    assert_eq!(error["error"]["code"], "efile_validation_failed");
}
