//! Shared support for tax API integration tests.

#![allow(dead_code)]

use std::path::PathBuf;

use axum::http::{Method, StatusCode};
use obolargus_core::bx_wealth::migrations::package;
use obolargus_server::AppState;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::common::auth;

pub struct TaxHarness {
    pub state: AppState,
    pub alice_token: String,
    pub alice_owner: String,
    pub bob_token: String,
    pub bob_owner: String,
}

pub async fn pool() -> Option<PgPool> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let pool = PgPool::connect(&url).await.ok()?;
    obolargus_core::bin_helpers::run_migrations(&pool)
        .await
        .ok()?;
    Some(pool)
}

pub fn harness(pool: PgPool) -> TaxHarness {
    let (identity, recipient) = package::keygen();
    let identity_path =
        std::env::temp_dir().join(format!("obolargus-tax-identity-{}.txt", Uuid::new_v4()));
    std::fs::write(&identity_path, identity).expect("identity file");
    let mut state = auth::auth_harness().state;
    state.pool = Some(pool);
    state.config.import_age_recipient = recipient;
    state.config.import_age_identity_file = identity_path.to_string_lossy().into_owned();
    state.config.import_allowed_mime_types = "text/plain,text/csv,application/pdf,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet,image/png,image/jpeg".to_string();
    let alice = auth::seed_actor(&state.auth, auth::ALICE, None);
    let bob = auth::seed_actor(&state.auth, auth::BOB, None);
    let alice_token = auth::access_token(&state.auth, &alice);
    let bob_token = auth::access_token(&state.auth, &bob);
    TaxHarness {
        state,
        alice_token,
        alice_owner: alice.id.to_string(),
        bob_token,
        bob_owner: bob.id.to_string(),
    }
}

pub fn temp_archive(files: &[(&str, &[u8])]) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("obolargus-tax-archive-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("archive dir");
    for (name, bytes) in files {
        std::fs::write(dir.join(name), bytes).expect("archive file");
    }
    dir
}

pub fn standard_files() -> Vec<(&'static str, &'static [u8])> {
    vec![
        (
            "2025 Lior W2.txt",
            b"Form W-2 Wage and Tax Statement 2025\nEmployer: Example Employer\nEIN: 12-3456789\nWages, tips, other comp: 200,000.00\nFederal income tax withheld: 30,000.00\nState wages: 200,000.00\nState income tax: 10,000.00\nNY\n" as &[u8],
        ),
        (
            "2025 1099 Composite.txt",
            b"1099 Composite 2025\nPayer: Example Broker\nInterest income: 5,000.00\nOrdinary dividends: 10,000.00\nQualified dividends: 8,000.00\nForeign tax paid: 40.00\n" as &[u8],
        ),
        (
            "2025 Schedule K-1 Example.txt",
            b"Schedule K-1 2025\nPartnership: EXAMPLE FUND LP\nEIN: 98-1470282\nBox 1 Ordinary business income: 1,000.00\nBox 16L Foreign taxes paid: 36.00\n" as &[u8],
        ),
        (
            "2025 Return.txt",
            b"Form 1040 2025\nFiling status: Married filing jointly\nAdjusted gross income: 215,000.00\nTaxable income: 185,000.00\nTotal tax: 42,000.00\nTotal payments: 40,000.00\nAmount you owe: 2,000.00\n" as &[u8],
        ),
    ]
}

pub async fn ingest_standard(harness: &TaxHarness) -> Value {
    let dir = temp_archive(&standard_files());
    let response = auth::send(
        &harness.state,
        Method::POST,
        "/api/tax/archive/ingest",
        Some(serde_json::json!({
            "folder": dir.to_string_lossy(),
            "tax_years": [2021, 2022, 2023, 2024, 2025],
            "include_out_of_scope_catalog": true
        })),
        Some(&harness.alice_token),
    )
    .await;
    let response = auth::assert_status(response, StatusCode::ACCEPTED);
    auth::json(response).await
}
