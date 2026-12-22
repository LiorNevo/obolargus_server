//! Owner scoping, foreign access denial, and no structure/value leakage.

#[path = "common/mod.rs"]
mod common;

use axum::http::{Method, StatusCode};
use obolargus_core::common::tx_pool;
use obolargus_core::domain::id::{DomainId, PortfolioId};
use obolargus_core::portfolio_tree::parse_valid;
use obolargus_core::temporal::{FactInput, FactSubject, FactValue, KnownAt, write_fact};
use serde_json::{Value, json};
use uuid::Uuid;

async fn send(
    fixture: &common::mcp::AuthFixture,
    token: &str,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let response = common::auth::send(&fixture.state, method, uri, body, Some(token)).await;
    let status = response.status();
    let body = common::auth::json(response).await;
    (status, body)
}

#[tokio::test]
async fn foreign_portfolio_and_import_access_is_denied_without_leaking_structure() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let fixture = common::mcp::auth_fixture(Some(pool.clone()));
    let (status, tree) = send(
        &fixture,
        &fixture.alice_token,
        Method::GET,
        "/api/portfolios",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    let nevo = tree["roots"][0]["portfolio_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (status, created) = send(
        &fixture,
        &fixture.alice_token,
        Method::POST,
        "/api/portfolios",
        Some(json!({ "parent_id": nevo, "name": "Alice Private Account" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let child_id: Uuid = created["portfolio_id"].as_str().unwrap().parse().unwrap();
    write_fact(
        &pool,
        FactInput {
            subject: FactSubject::Portfolio(PortfolioId::from_uuid(child_id)),
            fact_type: "portfolio_value".to_string(),
            valid_at: parse_valid(Some("2026-08-15")).unwrap(),
            known_at: KnownAt::new("2026-08-16T00:00:00Z".parse().unwrap()).unwrap(),
            source: "test:private".to_string(),
            value: FactValue::Decimal {
                value: rust_decimal::Decimal::new(987654, 2),
            },
        },
    )
    .await
    .expect("private value");
    let (status, session) = send(
        &fixture,
        &fixture.alice_token,
        Method::POST,
        "/api/imports",
        Some(json!({ "kind": "upload", "destination_portfolio_id": child_id })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().unwrap().to_string();

    let bob = &fixture.bob_token;
    let reads = [
        "/api/portfolios".to_string(),
        format!("/api/portfolios/{child_id}"),
        format!("/api/imports/{session_id}"),
        format!("/api/imports/{session_id}/preview"),
    ];
    for uri in reads {
        let (status, body) = send(&fixture, bob, Method::GET, &uri, None).await;
        match uri.as_str() {
            "/api/portfolios" => {
                assert_eq!(status, StatusCode::OK);
                let text = body.to_string();
                assert!(!text.contains("Alice Private Account"), "{text}");
                assert!(!text.contains(&child_id.to_string()), "{text}");
                assert!(!text.contains("9876.54"), "{text}");
                assert!(body["value"].is_null());
            }
            _ => {
                assert!(
                    matches!(status, StatusCode::NOT_FOUND | StatusCode::FORBIDDEN),
                    "{uri}: {status} {body}"
                );
                let text = body.to_string();
                assert!(!text.contains("Alice Private Account"), "{text}");
                assert!(!text.contains("9876.54"), "{text}");
            }
        }
    }
    for (method, uri, body) in [
        (
            Method::PATCH,
            format!("/api/portfolios/{child_id}"),
            Some(json!({ "name": "Stolen" })),
        ),
        (
            Method::POST,
            "/api/portfolios".to_string(),
            Some(json!({ "parent_id": nevo, "name": "Injected" })),
        ),
        (
            Method::PATCH,
            format!("/api/imports/{session_id}/destination"),
            Some(json!({ "portfolio_id": child_id })),
        ),
    ] {
        let (status, result) = send(&fixture, bob, method, &uri, body).await;
        assert!(
            matches!(status, StatusCode::NOT_FOUND | StatusCode::FORBIDDEN),
            "{uri}: {status} {result}"
        );
        assert!(!result.to_string().contains("Alice Private Account"));
    }
    let (status, _) = send(&fixture, bob, Method::GET, "/api/bx-wealth/documents", None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // No unauthenticated access either.
    let response =
        common::auth::send(&fixture.state, Method::GET, "/api/portfolios", None, None).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    guard.cleanup().await;
}
