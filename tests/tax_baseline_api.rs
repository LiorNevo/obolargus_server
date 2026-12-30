//! REST contract and ownership tests for tax overview, archive ingest, baseline,
//! documents, and field confirmation/correction.

#[path = "common/mod.rs"]
mod common;
#[path = "tax_common/mod.rs"]
mod tax_common;

use axum::http::{Method, StatusCode};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn archive_ingest_overview_baseline_documents_and_field_correction() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool);
    let ingest = tax_common::ingest_standard(&harness).await;
    assert_eq!(ingest["status"], "done");
    assert_eq!(ingest["files_discovered"], 4);

    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/overview",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let overview = common::auth::json(response).await;
    assert_eq!(overview["household"]["state_code"], "NY");
    assert!(
        overview["document_counts"]["extracted"]
            .as_i64()
            .unwrap_or(0)
            >= 4
    );
    assert!(
        overview["years"]
            .as_array()
            .unwrap()
            .iter()
            .any(
                |y| y["tax_year"] == 2025 && y["baseline_status"] == "reconciled"
                    || y["tax_year"] == 2025 && y["federal"].is_object()
            )
    );

    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/baseline/2025",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let baseline = common::auth::json(response).await;
    assert_eq!(
        baseline["filings"]["federal"]["key_totals"]["agi"],
        "215000.00"
    );
    assert_eq!(
        baseline["filings"]["federal"]["key_totals"]["total_tax"],
        "42000.00"
    );
    assert!(baseline["document_counts"].get("ocr_extracted").is_some());
    assert!(
        baseline["document_counts"]
            .get("manual_entry_required")
            .is_some()
    );
    assert!(baseline["document_counts"].get("pending").is_some());

    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/documents?tax_year=2025&document_family=w2",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let documents = common::auth::json(response).await;
    let items = documents["items"].as_array().unwrap();
    assert!(!items.is_empty());
    assert!(items.iter().all(|d| d["document_family"] == "w2"));
    let w2_id = items[0]["id"].as_str().unwrap().to_string();
    assert!(
        items[0]["content_url"]
            .as_str()
            .unwrap_or("")
            .contains("/api/imports/")
    );

    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/documents/{w2_id}"),
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let detail = common::auth::json(response).await;
    let field = detail["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["field_key"] == "w2.box1_wages")
        .expect("wages field");
    let field_id = field["id"].as_str().unwrap().to_string();
    assert_eq!(field["source_page"], 1);

    let response = common::auth::send(
        &harness.state,
        Method::PATCH,
        &format!("/api/tax/documents/{w2_id}/fields/{field_id}"),
        Some(json!({"action": "correct", "value": "205000.00"})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let updated = common::auth::json(response).await;
    assert_eq!(updated["status"], "corrected");
    assert_eq!(updated["value"], "205000.00");

    // Owner isolation: Bob cannot read Alice's baseline or documents.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/documents/{w2_id}"),
        None,
        Some(&harness.bob_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::NOT_FOUND);
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/baseline/2025",
        None,
        Some(&harness.bob_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn image_only_document_with_unavailable_ocr_is_manual_entry_required() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool);
    // Minimal PNG signature bytes; OCR is unavailable without configured models.
    let png = [0x89u8, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0, 0, 0, 0];
    let dir = tax_common::temp_archive(&[("Lian W2.png", &png)]);
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/archive/ingest",
        Some(json!({"folder": dir.to_string_lossy(), "tax_years": [2025]})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::ACCEPTED);
    let body = common::auth::json(response).await;
    assert_eq!(body["counts"]["manual_entry_required"], 1);
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/documents?extraction_status=manual_entry_required",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let docs = common::auth::json(response).await;
    assert_eq!(docs["items"][0]["document_family"], "w2");
    assert_eq!(docs["items"][0]["extraction_method"], "ocr");
    let _ = Uuid::new_v4();
}
