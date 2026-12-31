//! REST contract, validation, privacy, and forecast-feed tests for pay slips.

#[path = "common/mod.rs"]
mod common;
#[path = "tax_common/mod.rs"]
mod tax_common;

use axum::http::{Method, StatusCode};
use serde_json::json;

const BOUNDARY: &str = "----obolargus-tax-pay-slip";

fn upload_body(
    member_key: Option<&str>,
    files: &[(&str, &str, &[u8])],
    extra_field: bool,
) -> Vec<u8> {
    let mut body = Vec::new();
    if let Some(member) = member_key {
        body.extend_from_slice(
            format!(
                "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"member_key\"\r\n\r\n{member}\r\n"
            )
            .as_bytes(),
        );
    }
    if extra_field {
        body.extend_from_slice(
            format!(
                "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"ignored\"\r\n\r\nignored\r\n"
            )
            .as_bytes(),
        );
    }
    for (field, filename, bytes) in files {
        body.extend_from_slice(
            format!(
                "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"{field}\"; filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(bytes);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{BOUNDARY}--\r\n").as_bytes());
    body
}

fn content_type() -> String {
    format!("multipart/form-data; boundary={BOUNDARY}")
}

async fn send_upload(
    harness: &tax_common::TaxHarness,
    token: &str,
    body: Vec<u8>,
) -> axum::response::Response {
    common::auth::raw_send(
        &harness.state,
        Method::POST,
        "/api/tax/pay-slips",
        body,
        Some(&content_type()),
        Some(token),
    )
    .await
}

const SPOUSE_SLIP: &[u8] = b"Employer: Example Employer\nPay Date: 12/31/2026\nPay Period: 12/16/2026 - 12/31/2026\nGross Pay: 5,000.00\nNet Pay: 3,850.00\nFederal Income Tax Withheld: 900.00\nState Income Tax Withheld: 250.00\n";

#[tokio::test]
async fn pay_slip_upload_attributes_member_lists_and_feeds_forecast() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool);
    let body = upload_body(
        Some("spouse"),
        &[("file", "2026-12-31-spouse-pay-slip.txt", SPOUSE_SLIP)],
        true,
    );
    let response = send_upload(&harness, &harness.alice_token, body.clone()).await;
    let response = common::auth::assert_status(response, StatusCode::CREATED);
    let detail = common::auth::json(response).await;
    assert_eq!(detail["document"]["document_family"], "pay_slip");
    assert_eq!(detail["document"]["pay_slip_member_key"], "spouse");
    assert_eq!(detail["document"]["pay_slip_member_name"], "Sarit Nevo");
    assert_eq!(detail["document"]["tax_year"], 2026);
    assert_eq!(detail["document"]["extraction_status"], "extracted");
    let document_id = detail["document"]["id"]
        .as_str()
        .expect("doc id")
        .to_string();

    // Duplicate upload is idempotent and returns the existing document.
    let response = send_upload(&harness, &harness.alice_token, body).await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let duplicate = common::auth::json(response).await;
    assert_eq!(duplicate["document"]["id"], document_id);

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
    assert_eq!(overview["household"]["members"][1]["key"], "spouse");
    assert_eq!(
        overview["household"]["members"][2]["relationship"],
        "daughter"
    );

    let response = common::auth::send(
        &harness.state,
        Method::GET,
        "/api/tax/documents?tax_year=2026&document_family=pay_slip",
        None,
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let documents = common::auth::json(response).await;
    let items = documents["items"].as_array().expect("items");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["pay_slip_member_name"], "Sarit Nevo");

    // Another owner cannot read this pay slip.
    let response = common::auth::send(
        &harness.state,
        Method::GET,
        &format!("/api/tax/documents/{document_id}"),
        None,
        Some(&harness.bob_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::NOT_FOUND);

    // Forecast for the pay-slip year uses the period gross and withholding.
    let response = common::auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/forecasts",
        Some(json!({"tax_year": 2026, "name": "Pay slip forecast"})),
        Some(&harness.alice_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::CREATED);
    let forecast = common::auth::json(response).await;
    let year = &forecast["latest_run"]["result"]["years"][0];
    assert_eq!(year["federal"]["expected"]["gross_income"], "5000.00");
    assert_eq!(year["federal"]["expected"]["payments"], "900.00");
    assert_eq!(year["ny"]["expected"]["gross_income"], "5000.00");
    assert_eq!(year["ny"]["expected"]["payments"], "250.00");
}

#[tokio::test]
async fn pay_slip_upload_validates_inputs_and_surfaces_ocr_unavailable() {
    let Some(pool) = tax_common::pool().await else {
        return;
    };
    let harness = tax_common::harness(pool);

    // Missing member key.
    let response = send_upload(
        &harness,
        &harness.alice_token,
        upload_body(None, &[("file", "slip.txt", SPOUSE_SLIP)], false),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // Missing file.
    let response = send_upload(
        &harness,
        &harness.alice_token,
        upload_body(Some("taxpayer"), &[], false),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // Unknown member.
    let response = send_upload(
        &harness,
        &harness.alice_token,
        upload_body(
            Some("not-a-member"),
            &[("file", "2026-slip.txt", SPOUSE_SLIP)],
            false,
        ),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // More than one file field is rejected.
    let response = send_upload(
        &harness,
        &harness.alice_token,
        upload_body(
            Some("taxpayer"),
            &[
                (
                    "file",
                    "2026-slip-a.txt",
                    b"Pay Date: 12/31/2026\nGross Pay: 10\n",
                ),
                (
                    "file",
                    "2026-slip-b.txt",
                    b"Pay Date: 12/31/2026\nGross Pay: 20\n",
                ),
            ],
            false,
        ),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // Unsupported MIME type.
    let response = send_upload(
        &harness,
        &harness.alice_token,
        upload_body(
            Some("taxpayer"),
            &[("file", "slip.docx", b"not a pay slip")],
            false,
        ),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // Invalid multipart payload.
    let response = common::auth::raw_send(
        &harness.state,
        Method::POST,
        "/api/tax/pay-slips",
        b"not multipart".to_vec(),
        Some(&content_type()),
        Some(&harness.alice_token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // Missing pay date/year is rejected.
    let response = send_upload(
        &harness,
        &harness.alice_token,
        upload_body(
            Some("taxpayer"),
            &[("file", "pay-slip.txt", b"Gross Pay: 100\nNet Pay: 80\n")],
            false,
        ),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    // Image upload without local OCR models lands in manual_entry_required.
    let response = send_upload(
        &harness,
        &harness.alice_token,
        upload_body(
            Some("dependent:1"),
            &[("file", "2026-pay-slip.png", b"\x89PNG\r\n\x1a\nfake")],
            false,
        ),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::CREATED);
    let manual = common::auth::json(response).await;
    assert_eq!(
        manual["document"]["extraction_status"],
        "manual_entry_required"
    );
    assert_eq!(manual["document"]["pay_slip_member_name"], "Lian Nevo");
    assert_eq!(manual["document"]["tax_year"], 2026);

    // Unauthenticated requests are rejected.
    let response = send_upload(&harness, "invalid-token", Vec::new()).await;
    common::auth::assert_status(response, StatusCode::UNAUTHORIZED);
}
