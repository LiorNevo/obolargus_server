//! Server tree read performance gate on a 20-portfolio/414-position fixture.

#[path = "common/mod.rs"]
mod common;

use std::time::{Duration, Instant};

use axum::http::{Method, StatusCode};
use chrono::Utc;
use obolargus_core::common::tx_pool;
use obolargus_core::domain::id::{DomainId, PortfolioId};
use obolargus_core::portfolio_tree::{
    CreatePortfolioNode, create_portfolio_node, ensure_portfolio_tree, parse_valid, resolve_tree_at,
};
use obolargus_core::temporal::{FactInput, FactSubject, FactValue, KnownAt, write_fact};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

async fn seed(pool: &PgPool, owner: &str) {
    let roots = ensure_portfolio_tree(pool, owner, false, Utc::now())
        .await
        .expect("bootstrap");
    let mut portfolios = Vec::new();
    for index in 0..20 {
        let child = create_portfolio_node(
            pool,
            owner,
            CreatePortfolioNode {
                parent_id: roots.nevo_family.as_uuid(),
                name: format!("Perf {index:02}"),
                purpose: None,
            },
        )
        .await
        .expect("portfolio");
        write_fact(
            pool,
            FactInput {
                subject: FactSubject::Portfolio(PortfolioId::from_uuid(child.portfolio_id)),
                fact_type: "portfolio_value".to_string(),
                valid_at: parse_valid(Some("2026-08-15")).unwrap(),
                known_at: KnownAt::new("2026-08-16T00:00:00Z".parse().unwrap()).unwrap(),
                source: format!("server-perf:{index}"),
                value: FactValue::Decimal {
                    value: Decimal::new(1000 + index, 0),
                },
            },
        )
        .await
        .expect("value");
        portfolios.push(child.portfolio_id);
        let _ = child.portfolio_id;
    }
    let assets: Vec<Uuid> = (0..414).map(|_| Uuid::new_v4()).collect();
    sqlx::query(
        "INSERT INTO assets (id, asset_type, display_name, currency)
         SELECT unnest($1::uuid[]), 'stock', 'Server Perf Asset', 'USD'",
    )
    .bind(&assets)
    .execute(pool)
    .await
    .expect("assets");
    sqlx::query(
        r#"WITH series AS (SELECT generate_series(1, 414) AS n)
           INSERT INTO position_history
               (id, portfolio_id, asset_id, valid_at, known_at, quantity, source, event_id)
           SELECT gen_random_uuid(),
                  ($1::uuid[])[1 + ((n - 1) % 20)],
                  ($2::uuid[])[n],
                  '2026-08-14T00:00:00Z', '2026-08-15T00:00:00Z',
                  1, 'server-perf:position', NULL
           FROM series"#,
    )
    .bind(&portfolios)
    .bind(&assets)
    .execute(pool)
    .await
    .expect("positions");
    // Sanity: the direct core service resolves the same fixture quickly.
    let started = Instant::now();
    let tree = resolve_tree_at(pool, owner, parse_valid(Some("2026-08-15")).unwrap(), None)
        .await
        .expect("core tree");
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(tree.roots.len(), 3);
}

#[tokio::test]
async fn http_tree_read_completes_within_two_seconds_and_never_loops_per_node() {
    let Some((pool, guard)) = tx_pool().await else {
        return;
    };
    let fixture = common::mcp::auth_fixture(Some(pool.clone()));
    let owner = fixture.alice_id.to_string();
    seed(&pool, &owner).await;
    let started = Instant::now();
    let response = common::auth::send(
        &fixture.state,
        Method::GET,
        "/api/portfolios?as_of=2026-08-15",
        None,
        Some(&fixture.alice_token),
    )
    .await;
    let elapsed = started.elapsed();
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body: Value = common::auth::json(response).await;
    assert_eq!(body["roots"].as_array().unwrap().len(), 3);
    assert_eq!(body["roots"][0]["children"].as_array().unwrap().len(), 27);
    assert!(
        elapsed < Duration::from_secs(2),
        "HTTP tree read took {elapsed:?}"
    );
    guard.cleanup().await;
}
