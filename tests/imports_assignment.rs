//! Import destination, assignment preview, blockers, mappings, and commit API.

#[path = "common/mod.rs"]
mod common;

use axum::http::{Method, StatusCode};
use obolargus_core::common::tx_pool;
use serde_json::{Value, json};
use uuid::Uuid;

async fn request(
    fixture: &common::mcp::AuthFixture,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let response = common::auth::send(
        &fixture.state,
        method,
        uri,
        body,
        Some(&fixture.alice_token),
    )
    .await;
    let status = response.status();
    let body = common::auth::json(response).await;
    (status, body)
}

async fn insert_record(
    pool: &sqlx::PgPool,
    session_id: Uuid,
    owner: &str,
    record_type: &str,
    natural_key: &str,
) {
    sqlx::query(
        "INSERT INTO import_records
             (id, session_id, owner_id, record_type, natural_key, adapter_id,
              adapter_version, payload, status, created_at)
         VALUES ($1, $2, $3, $4, $5, 'fixture', '1.0', $6, 'staged', NOW())",
    )
    .bind(Uuid::new_v4())
    .bind(session_id)
    .bind(owner)
    .bind(record_type)
    .bind(natural_key)
    .bind(if record_type == "position" {
        json!({
            "source": "investment_breakdown",
            "as_of_date": "2026-01-02",
            "business_unit": "BX",
            "fund_code": "BXG",
            "investment_name": "Assignment Position",
            "investment_date": "2024-01-15",
            "capital_invested": "1000",
            "realized_total": "200",
            "unrealized_total": "1000",
        })
    } else {
        json!({ "symbol": "ABC", "price": "12.50" })
    })
    .execute(pool)
    .await
    .expect("record");
    sqlx::query("UPDATE import_sessions SET status = 'review', phase = 'review' WHERE id = $1")
        .bind(session_id)
        .execute(pool)
        .await
        .expect("review status");
}

#[tokio::test]
async fn destination_and_assignment_routes_validate_block_and_commit_mapping() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let fixture = common::mcp::auth_fixture(Some(pool.clone()));
    let owner = fixture.alice_id.to_string();
    let (status, tree) = request(&fixture, Method::GET, "/api/portfolios", None).await;
    assert_eq!(status, StatusCode::OK, "{tree}");
    let nevo = tree["roots"][0]["portfolio_id"]
        .as_str()
        .unwrap()
        .to_string();
    let ariela = tree["roots"][1]["portfolio_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Session creation and destination patch validate the owner tree.
    let (status, session) = request(
        &fixture,
        Method::POST,
        "/api/imports",
        Some(json!({ "kind": "upload", "destination_portfolio_id": nevo })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["destination_portfolio_id"], nevo);
    let session_id = session["id"].as_str().unwrap().to_string();
    let (status, patched) = request(
        &fixture,
        Method::PATCH,
        &format!("/api/imports/{session_id}/destination"),
        Some(json!({ "portfolio_id": ariela })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["destination_portfolio_id"], ariela);
    let (status, foreign) = request(
        &fixture,
        Method::PATCH,
        &format!("/api/imports/{session_id}/destination"),
        Some(json!({ "portfolio_id": Uuid::new_v4() })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{foreign}");
    assert_eq!(foreign["error"]["code"], "validation_error");
    let (status, _unknown) = request(
        &fixture,
        Method::PATCH,
        &format!("/api/imports/{}/destination", Uuid::new_v4()),
        Some(json!({ "portfolio_id": nevo })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, bad_create) = request(
        &fixture,
        Method::POST,
        "/api/imports",
        Some(json!({ "kind": "upload", "destination_portfolio_id": Uuid::new_v4() })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_create}");

    // A portfolio-affecting record without a destination blocks commit.
    let (status, blocked_session) = request(
        &fixture,
        Method::POST,
        "/api/imports",
        Some(json!({ "kind": "upload" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let blocked_id = blocked_session["id"].as_str().unwrap().to_string();
    let blocked_uuid = Uuid::parse_str(&blocked_id).unwrap();
    insert_record(&pool, blocked_uuid, &owner, "position", "position:blocked").await;
    let (status, preview) = request(
        &fixture,
        Method::GET,
        &format!("/api/imports/{blocked_id}/preview"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{preview}");
    assert_eq!(preview["can_commit"], false);
    assert_eq!(preview["destination_portfolio_id"], Value::Null);
    assert_eq!(preview["portfolios"].as_array().unwrap().len(), 19);
    assert!(
        preview["portfolios"]
            .as_array()
            .unwrap()
            .iter()
            .any(|target| target["name"] == "Nevo Family" && target["path"].is_array())
    );
    assert_eq!(
        preview["record_assignments"][0]["scope"],
        "portfolio_required"
    );
    assert_eq!(
        preview["record_assignments"][0]["assignment_source"],
        "none"
    );
    assert_eq!(
        preview["record_assignments"][0]["blocker"],
        "portfolio_destination_required"
    );
    assert!(!preview["commit_blockers"].as_array().unwrap().is_empty());
    let (status, commit_blocked) = request(
        &fixture,
        Method::POST,
        &format!("/api/imports/{blocked_id}/commit"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{commit_blocked}");
    assert_eq!(commit_blocked["error"]["code"], "validation_error");
    let (status, detail) = request(
        &fixture,
        Method::GET,
        &format!("/api/imports/{blocked_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["session"]["status"], "review");
    assert_eq!(detail["destination_portfolio_id"], Value::Null);

    // Setting the destination unblocks; a portfolio mapping overrides it.
    let (status, _) = request(
        &fixture,
        Method::PATCH,
        &format!("/api/imports/{blocked_id}/destination"),
        Some(json!({ "portfolio_id": nevo })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, preview) = request(
        &fixture,
        Method::GET,
        &format!("/api/imports/{blocked_id}/preview"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(preview["can_commit"], true, "{preview}");
    assert_eq!(
        preview["record_assignments"][0]["assignment_source"],
        "load"
    );
    assert_eq!(
        preview["record_assignments"][0]["effective_destination_portfolio_id"],
        nevo
    );
    for (body, expected) in [
        (
            json!({
                "source_type": "position",
                "source_key": "position:blocked",
                "target_entity_type": "portfolio",
                "target_entity_id": Uuid::new_v4()
            }),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({
                "source_type": "position",
                "source_key": "position:blocked",
                "target_entity_type": "portfolio",
                "target_entity_id": ariela,
                "share": "1.5"
            }),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, body) = request(
            &fixture,
            Method::POST,
            &format!("/api/imports/{blocked_id}/mappings"),
            Some(body),
        )
        .await;
        assert_eq!(status, expected, "{body}");
    }
    let (status, _) = request(
        &fixture,
        Method::POST,
        &format!("/api/imports/{blocked_id}/mappings"),
        Some(json!({
            "source_type": "position",
            "source_key": "position:blocked",
            "target_entity_type": "portfolio",
            "target_entity_id": ariela,
            "share": "0.7"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, preview) = request(
        &fixture,
        Method::GET,
        &format!("/api/imports/{blocked_id}/preview"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        preview["record_assignments"][0]["assignment_source"],
        "mapping"
    );
    assert_eq!(
        preview["record_assignments"][0]["effective_destination_portfolio_id"],
        ariela
    );
    assert_eq!(
        preview["record_assignments"][0]["effective_path"][0]["name"],
        "Ariela"
    );
    assert_eq!(preview["record_assignments"][0]["share"], "0.7");
    let (status, report) = request(
        &fixture,
        Method::POST,
        &format!("/api/imports/{blocked_id}/commit"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["counts"]["records"]["position"], 1);
    let (status, _) = request(
        &fixture,
        Method::PATCH,
        &format!("/api/imports/{blocked_id}/destination"),
        Some(json!({ "portfolio_id": nevo })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (source_id, share): (Option<Uuid>, rust_decimal::Decimal) = sqlx::query_as(
        "SELECT source_portfolio_id, holdings_share FROM allocation_holdings
         WHERE owner_id = $1 AND portfolio_id = $2",
    )
    .bind(&owner)
    .bind(Uuid::parse_str(&ariela).unwrap())
    .fetch_one(&pool)
    .await
    .expect("allocation holding");
    assert_eq!(source_id, Some(Uuid::parse_str(&nevo).unwrap()));
    assert_eq!(share.to_string(), "0.700000000000000000");

    // Exempt records commit without a destination.
    let (status, exempt_session) = request(
        &fixture,
        Method::POST,
        "/api/imports",
        Some(json!({ "kind": "upload" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let exempt_id = exempt_session["id"].as_str().unwrap().to_string();
    insert_record(
        &pool,
        Uuid::parse_str(&exempt_id).unwrap(),
        &owner,
        "market_price",
        "price:exempt",
    )
    .await;
    let (status, preview) = request(
        &fixture,
        Method::GET,
        &format!("/api/imports/{exempt_id}/preview"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(preview["can_commit"], true, "{preview}");
    assert_eq!(preview["record_assignments"][0]["scope"], "asset_level");
    assert_eq!(preview["record_assignments"][0]["blocker"], Value::Null);
    let (status, _) = request(
        &fixture,
        Method::POST,
        &format!("/api/imports/{exempt_id}/commit"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    guard.cleanup().await;
}
