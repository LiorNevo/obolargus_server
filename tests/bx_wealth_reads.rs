//! BX Wealth read API tests: hierarchy, documents, tax, and migrations.
//!
//! Database-gated: skips as a passing no-op when no test database is set.

#[path = "common/mod.rs"]
mod common;

use axum::http::StatusCode;
use obolargus_core::domain::id::{AssetId, DomainId};
use sqlx::PgPool;
use uuid::Uuid;

use obolargus_server::AppState;
use obolargus_server::bx_wealth::owner::{final_owner_id, is_primary_owner};

const OWNER: &str = "bx-wealth-primary";

static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn reset_bx(pool: &PgPool) {
    sqlx::query(
        "TRUNCATE bx_document_content, bx_document_links, bx_documents,
                  bx_distribution_withholdings, bx_distributions, bx_contributions,
                  bx_capital_calls, bx_valuation_snapshots, bx_investment_details,
                  bx_bx_equity_snapshots, bx_bx_equity_awards,
                  bx_bx_equity_vesting, bx_bx_equity_distributions,
                  bx_tax_line_items, bx_tax_records, bx_reconciliations,
                  bx_commitments, bx_forecasts, bx_exceptions,
                  bx_review_decisions, bx_staged_reconciliations,
                  bx_staged_records, bx_staged_documents, bx_staged_datasets,
                  bx_migration_files, bx_migration_sets, bx_import_run_documents,
                  bx_import_runs CASCADE",
    )
    .execute(pool)
    .await
    .expect("truncate BX records");
    sqlx::query(
        "DELETE FROM fact_text_values WHERE fact_id IN (
             SELECT id FROM temporal_facts
             WHERE portfolio_id IN (SELECT portfolio_id FROM bx_wealth_portfolios)
                OR asset_id IN (SELECT asset_id FROM bx_wealth_assets))",
    )
    .execute(pool)
    .await
    .expect("delete BX text fact values");
    sqlx::query(
        "DELETE FROM fact_decimal_values WHERE fact_id IN (
             SELECT id FROM temporal_facts
             WHERE portfolio_id IN (SELECT portfolio_id FROM bx_wealth_portfolios)
                OR asset_id IN (SELECT asset_id FROM bx_wealth_assets))",
    )
    .execute(pool)
    .await
    .expect("delete BX decimal fact values");
    sqlx::query(
        "DELETE FROM position_history
         WHERE portfolio_id IN (SELECT portfolio_id FROM bx_wealth_portfolios)
            OR asset_id IN (SELECT asset_id FROM bx_wealth_assets)",
    )
    .execute(pool)
    .await
    .expect("delete BX position history");
    sqlx::query(
        "DELETE FROM positions
         WHERE portfolio_id IN (SELECT portfolio_id FROM bx_wealth_portfolios)
            OR asset_id IN (SELECT asset_id FROM bx_wealth_assets)",
    )
    .execute(pool)
    .await
    .expect("delete BX positions");
    sqlx::query(
        "DELETE FROM temporal_facts
         WHERE portfolio_id IN (SELECT portfolio_id FROM bx_wealth_portfolios)
            OR asset_id IN (SELECT asset_id FROM bx_wealth_assets)",
    )
    .execute(pool)
    .await
    .expect("delete BX temporal facts");
    sqlx::query(
        "UPDATE portfolios SET parent_id = NULL
         WHERE id IN (SELECT portfolio_id FROM bx_wealth_portfolios)",
    )
    .execute(pool)
    .await
    .expect("detach BX portfolios");
    sqlx::query(
        "DELETE FROM portfolios WHERE id IN (SELECT portfolio_id FROM bx_wealth_portfolios)",
    )
    .execute(pool)
    .await
    .expect("delete BX portfolios");
    sqlx::query(
        "TRUNCATE bx_wealth_portfolios, bx_wealth_assets,
                  bx_approved_datasets, bx_funds CASCADE",
    )
    .execute(pool)
    .await
    .expect("truncate BX reference tables");
    sqlx::query(
        "TRUNCATE portfolio_tree_nodes, allocation_datapoints, allocation_holdings,
                  portfolio_allocations, temporal_facts, position_history, positions,
                  events, portfolios CASCADE",
    )
    .execute(pool)
    .await
    .expect("reset portfolio tree tables");
}

async fn migrated_pool() -> Option<PgPool> {
    let url = std::env::var("TEST_DATABASE_URL")
        .ok()
        .or_else(|| std::env::var("DATABASE_URL").ok())?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .ok()?;
    obolargus_core::bin_helpers::run_migrations(&pool)
        .await
        .ok()?;
    Some(pool)
}

struct Fixture {
    dataset: Uuid,
    fund: Uuid,
    root: Uuid,
    strategy: Uuid,
    fund_portfolio: Uuid,
    fund_asset: Uuid,
    bx_units: Uuid,
    bx_asset: Uuid,
    document: Uuid,
    valuation: Uuid,
    bx_snapshot: Uuid,
    tax: Uuid,
    migration: Uuid,
}

async fn seed(pool: &PgPool) -> Fixture {
    let dataset = Uuid::new_v4();
    let fund = Uuid::new_v4();
    let root = Uuid::new_v4();
    let strategy = Uuid::new_v4();
    let fund_portfolio = Uuid::new_v4();
    let fund_asset = Uuid::new_v4();
    let bx_units = Uuid::new_v4();
    let bx_asset = Uuid::new_v4();
    let document = Uuid::new_v4();
    let valuation = Uuid::new_v4();
    let bx_snapshot = Uuid::new_v4();
    let tax = Uuid::new_v4();
    let migration = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO bx_approved_datasets
             (id, owner_id, version, corpus_fingerprint, approved_at, approved_by)
         VALUES ($1, $2, 1, 'test-fingerprint', NOW(), 'test')",
    )
    .bind(dataset)
    .bind(OWNER)
    .execute(pool)
    .await
    .expect("dataset");
    sqlx::query(
        "INSERT INTO bx_funds
             (id, owner_id, short_code, legal_name, strategy)
         VALUES ($1, $2, 'BREP X', 'Blackstone Real Estate Partners X', 'real_estate')",
    )
    .bind(fund)
    .bind(OWNER)
    .execute(pool)
    .await
    .expect("fund");
    for (id, name, parent, kind, strategy_value, fund_value) in [
        (root, "BX Wealth — Test", None, "root", None, None),
        (
            strategy,
            "Real Estate",
            Some(root),
            "strategy",
            Some("real_estate"),
            None,
        ),
        (
            fund_portfolio,
            "BREP X",
            Some(strategy),
            "fund",
            Some("real_estate"),
            Some(fund),
        ),
        (
            bx_units,
            "BX Units",
            Some(root),
            "corporate_equity",
            None,
            None,
        ),
    ] {
        sqlx::query(
            "INSERT INTO portfolios (id, name, purpose, created_by, parent_id)
             VALUES ($1, $2, $2, $3, $4)",
        )
        .bind(id)
        .bind(name)
        .bind(OWNER)
        .bind(parent)
        .execute(pool)
        .await
        .expect("portfolio");
        sqlx::query(
            "INSERT INTO bx_wealth_portfolios
                 (portfolio_id, owner_id, node_kind, strategy, fund_id, sort_order, status)
             VALUES ($1, $2, $3, $4, $5, 0, 'active')",
        )
        .bind(id)
        .bind(OWNER)
        .bind(kind)
        .bind(strategy_value)
        .bind(fund_value)
        .execute(pool)
        .await
        .expect("mapping");
    }
    let bytes = b"BX Wealth fixture document";
    let sha = obolargus_core::bx_wealth::migrations::package::sha256_hex(bytes);
    sqlx::query(
        "INSERT INTO bx_documents
             (id, owner_id, dataset_id, document_key, report_key, original_filename,
              canonical_filename, original_relative_path, organized_relative_path,
              sha256, size_bytes, mime_type, document_family, document_date, page_count)
         VALUES ($1, $2, $3, 'doc-1', 'report-1', 'capital_call.pdf', 'capital_call.pdf',
                 'capital_call.pdf', 'capital_call.pdf', $4, $5, 'application/pdf',
                 'capital_call', '2026-02-12', 2)",
    )
    .bind(document)
    .bind(OWNER)
    .bind(dataset)
    .bind(&sha)
    .bind(bytes.len() as i64)
    .execute(pool)
    .await
    .expect("document");
    sqlx::query(
        "INSERT INTO bx_document_content
             (document_id, content, sha256, size_bytes, mime_type)
         VALUES ($1, $2, $3, $4, 'application/pdf')",
    )
    .bind(document)
    .bind(bytes)
    .bind(&sha)
    .bind(bytes.len() as i64)
    .execute(pool)
    .await
    .expect("content");
    sqlx::query(
        "INSERT INTO bx_valuation_snapshots
             (id, dataset_id, owner_id, fund_id, portfolio_id, as_of_date,
              total_remaining_invested_capital, total_net_invested,
              unrealized_invested_capital, total_unrealized_value,
              source_document_id, source_page, natural_key, knowledge_at)
         VALUES ($1, $2, $3, $4, $5, '2026-09-30', 49922, 65700, 48954, 65700,
                 $6, 1, 'valuation:test', '2026-11-01T00:00:00Z')",
    )
    .bind(valuation)
    .bind(dataset)
    .bind(OWNER)
    .bind(fund)
    .bind(fund_portfolio)
    .bind(document)
    .execute(pool)
    .await
    .expect("valuation");
    sqlx::query(
        "INSERT INTO bx_bx_equity_snapshots
             (id, dataset_id, owner_id, portfolio_id, as_of_date, units_granted,
              gross_withheld_for_taxes, net_units, unvested_units,
              vested_restricted_units, total_awards_settled, value_per_unit,
              total_value, source_document_id, source_page, natural_key,
              knowledge_at)
         VALUES ($1, $2, $3, $4, '2026-10-01', 3808, 536, 723, 2282, 267, 2549,
                 120, 305880, $5, 1, 'bx-equity:test', '2026-11-01T00:00:00Z')",
    )
    .bind(bx_snapshot)
    .bind(dataset)
    .bind(OWNER)
    .bind(bx_units)
    .bind(document)
    .execute(pool)
    .await
    .expect("bx snapshot");
    sqlx::query(
        "INSERT INTO assets (id, asset_type, display_name, currency)
         VALUES ($1, 'stock', 'BX Units', 'USD')",
    )
    .bind(bx_asset)
    .execute(pool)
    .await
    .expect("bx asset");
    sqlx::query(
        "INSERT INTO bx_wealth_assets (asset_id, owner_id, asset_kind)
         VALUES ($1, $2, 'bx_units')",
    )
    .bind(bx_asset)
    .bind(OWNER)
    .execute(pool)
    .await
    .expect("bx wealth asset");
    sqlx::query(
        "INSERT INTO market_observations
             (id, asset_id, kind, interval_seconds, valid_at, source, known_at,
              content_hash, close, currency, adjustment)
         VALUES (gen_random_uuid(), $1, 'eod', 0, '2026-12-09T00:00:00Z',
                 'test', '2026-12-09T21:00:00Z', 'bx-market-test', 130, 'USD', 'unadjusted')",
    )
    .bind(bx_asset)
    .execute(pool)
    .await
    .expect("bx market observation");
    let contribution = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO bx_contributions
             (id, dataset_id, owner_id, fund_id, portfolio_id, investment_key,
              investment_name, effective_date, amount, amount_type,
              source_document_id, source_page, natural_key, knowledge_at)
         VALUES ($1, $2, $3, $4, $5, 'altus', 'Altus', '2026-02-23', 220.46,
                 'mandatory', $6, 1, 'contribution:test', '2026-11-01T00:00:00Z')",
    )
    .bind(contribution)
    .bind(dataset)
    .bind(OWNER)
    .bind(fund)
    .bind(fund_portfolio)
    .bind(document)
    .execute(pool)
    .await
    .expect("contribution");
    sqlx::query(
        "INSERT INTO bx_distributions
             (id, dataset_id, owner_id, fund_id, portfolio_id, investment_key,
              investment_name, effective_date, subtotal_gross_distribution,
              total_net_distribution, source_document_id, source_page,
              natural_key, knowledge_at)
         VALUES ($1, $2, $3, $4, $5, 'altus', 'Altus', '2026-02-25', 17.36,
                 17.36, $6, 1, 'distribution:test', '2026-11-01T00:00:00Z')",
    )
    .bind(Uuid::new_v4())
    .bind(dataset)
    .bind(OWNER)
    .bind(fund)
    .bind(fund_portfolio)
    .bind(document)
    .execute(pool)
    .await
    .expect("distribution");

    sqlx::query(
        "INSERT INTO bx_tax_records
             (id, dataset_id, owner_id, tax_year, fund_id, document_type,
              jurisdiction, form_type, key_totals, source_document_id,
              source_page, natural_key)
         VALUES ($1, $2, $3, 2025, $4, 'schedule_k1', 'federal', 'K-1',
                 '{\"Ordinary business income\": \"1234\"}', $5, 1, 'tax:test')",
    )
    .bind(tax)
    .bind(dataset)
    .bind(OWNER)
    .bind(fund)
    .bind(document)
    .execute(pool)
    .await
    .expect("tax");
    sqlx::query(
        "INSERT INTO bx_tax_line_items
             (id, tax_record_id, line_id, line_description, amount, sort_order)
         VALUES (gen_random_uuid(), $1, 'ordinary-business-income',
                 'Ordinary business income', 1234, 0)",
    )
    .bind(tax)
    .execute(pool)
    .await
    .expect("tax line");
    sqlx::query(
        "INSERT INTO bx_migration_sets
             (id, owner_id, dataset_id, package_version, schema_version,
              corpus_fingerprint, status, manifest, generated_at)
         VALUES ($1, $2, $3, 'bxw-test', '0021', 'test-fingerprint', 'applied',
                 '{}'::jsonb, NOW())",
    )
    .bind(migration)
    .bind(OWNER)
    .bind(dataset)
    .execute(pool)
    .await
    .expect("migration");
    sqlx::query(
        "INSERT INTO bx_migration_files
             (migration_set_id, ordinal, kind, relative_path, plaintext_sha256,
              ciphertext_sha256, size_bytes, status)
         VALUES ($1, 1, 'seed', 'seed/0001_seed.sql.age', 'plain', 'cipher', 10, 'applied')",
    )
    .bind(migration)
    .execute(pool)
    .await
    .expect("migration file");
    obolargus_core::bx_wealth::temporal_backfill::project_bx_temporal(pool)
        .await
        .expect("project BX temporal");
    sqlx::query(
        "INSERT INTO assets (id, asset_type, display_name, currency)
         VALUES ($1, 'private_equity_fund_interest', 'BREP X position', 'USD')",
    )
    .bind(fund_asset)
    .execute(pool)
    .await
    .expect("fund asset");
    sqlx::query(
        "INSERT INTO position_history
             (id, portfolio_id, asset_id, valid_at, known_at, quantity, source, event_id)
         VALUES (gen_random_uuid(), $1, $2, '2026-09-30T00:00:00Z',
                 '2026-11-01T00:00:00Z', 1, 'test:fund-position', NULL)",
    )
    .bind(fund_portfolio)
    .bind(fund_asset)
    .execute(pool)
    .await
    .expect("fund position");
    obolargus_core::temporal::write_fact(
        pool,
        obolargus_core::temporal::FactInput {
            subject: obolargus_core::temporal::FactSubject::Asset(AssetId::from_uuid(fund_asset)),
            fact_type: "nav".to_string(),
            valid_at: obolargus_core::portfolio_tree::parse_valid(Some("2026-09-30"))
                .expect("valid"),
            known_at: obolargus_core::temporal::KnownAt::new(
                "2026-11-01T00:00:00Z".parse().expect("instant"),
            )
            .expect("known"),
            source: "test:fund-position".to_string(),
            value: obolargus_core::temporal::FactValue::Decimal {
                value: rust_decimal::Decimal::from(65700),
            },
        },
    )
    .await
    .expect("fund nav");
    Fixture {
        dataset,
        fund,
        root,
        strategy,
        fund_portfolio,
        fund_asset,
        bx_units,
        bx_asset,
        document,
        valuation,
        bx_snapshot,
        tax,
        migration,
    }
}

async fn cleanup(pool: &PgPool, fixture: &Fixture) {
    sqlx::query("DELETE FROM bx_tax_line_items WHERE tax_record_id = $1")
        .bind(fixture.tax)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_tax_records WHERE id = $1")
        .bind(fixture.tax)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_document_content WHERE document_id = $1")
        .bind(fixture.document)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_valuation_snapshots WHERE id = $1")
        .bind(fixture.valuation)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_bx_equity_snapshots WHERE id = $1")
        .bind(fixture.bx_snapshot)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM market_observations WHERE asset_id = $1")
        .bind(fixture.fund_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM position_history WHERE asset_id = $1")
        .bind(fixture.fund_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM positions WHERE asset_id = $1")
        .bind(fixture.fund_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query(
        "DELETE FROM fact_decimal_values WHERE fact_id IN (
             SELECT id FROM temporal_facts WHERE asset_id = $1)",
    )
    .bind(fixture.fund_asset)
    .execute(pool)
    .await
    .ok();
    sqlx::query("DELETE FROM temporal_facts WHERE asset_id = $1")
        .bind(fixture.fund_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM assets WHERE id = $1")
        .bind(fixture.fund_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM market_observations WHERE asset_id = $1")
        .bind(fixture.bx_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_wealth_assets WHERE asset_id = $1")
        .bind(fixture.bx_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM assets WHERE id = $1")
        .bind(fixture.bx_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_migration_sets WHERE id = $1")
        .bind(fixture.migration)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM market_observations WHERE asset_id = $1")
        .bind(fixture.bx_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_wealth_assets WHERE asset_id = $1")
        .bind(fixture.bx_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM assets WHERE id = $1")
        .bind(fixture.bx_asset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_documents WHERE id = $1")
        .bind(fixture.document)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_wealth_portfolios WHERE portfolio_id = ANY($1)")
        .bind([
            fixture.root,
            fixture.strategy,
            fixture.fund_portfolio,
            fixture.bx_units,
        ])
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM portfolios WHERE id = ANY($1)")
        .bind([
            fixture.root,
            fixture.strategy,
            fixture.fund_portfolio,
            fixture.bx_units,
        ])
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_approved_datasets WHERE id = $1")
        .bind(fixture.dataset)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM bx_funds WHERE id = $1")
        .bind(fixture.fund)
        .execute(pool)
        .await
        .ok();
}

fn harness(pool: PgPool) -> (AppState, String, Uuid) {
    let mut harness = common::auth::auth_harness();
    harness.state.pool = Some(pool);
    let actor = common::auth::seed_actor(&harness.auth, common::auth::ALICE, None);
    let token = common::auth::access_token(&harness.auth, &actor);
    (harness.state, token, actor.id)
}

fn find_node<'a>(roots: &'a [serde_json::Value], name: &str) -> Option<&'a serde_json::Value> {
    for root in roots {
        if root["name"] == name {
            return Some(root);
        }
        if let Some(children) = root["children"].as_array()
            && let Some(found) = find_node(children, name)
        {
            return Some(found);
        }
    }
    None
}

#[tokio::test]
async fn unified_tree_and_detail_return_seeded_bx_values() {
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let _guard = DB_LOCK.lock().await;
    reset_bx(&pool).await;
    let fixture = seed(&pool).await;
    let (state, token, _actor) = harness(pool.clone());

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/portfolios",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert!(
        body["value"]
            .as_str()
            .unwrap_or_default()
            .starts_with("397070"),
        "unexpected unified value: {body}"
    );
    let roots = body["roots"].as_array().expect("roots");
    assert_eq!(roots.len(), 3);
    let names: Vec<&str> = roots
        .iter()
        .map(|root| root["name"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(names, vec!["Nevo Family", "Ariela", "Nadav"]);
    let bx = find_node(roots, "BX Wealth").expect("adopted BX Wealth starter");
    assert_eq!(bx["portfolio_id"], fixture.root.to_string());
    assert_eq!(bx["node_kind"], "starter");
    assert_eq!(bx["path"].as_array().unwrap().len(), 2);
    assert!(
        bx["value"]
            .as_str()
            .unwrap_or_default()
            .starts_with("397070")
    );
    let fund = find_node(roots, "BREP X").expect("fund node");
    assert_eq!(fund["portfolio_id"], fixture.fund_portfolio.to_string());
    assert_eq!(fund["node_kind"], "fund");
    assert!(
        fund["path"]
            .as_array()
            .unwrap()
            .iter()
            .any(|segment| segment["name"] == "BX Wealth")
    );
    let units = find_node(roots, "BX Units").expect("corporate equity node");
    assert_eq!(units["node_kind"], "corporate_equity");

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/portfolios?as_of=2026-10-15",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert!(
        body["value"]
            .as_str()
            .unwrap_or_default()
            .starts_with("371580"),
        "unexpected 2026-10-15 value: {body}"
    );

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!(
            "/api/portfolios/{}?as_of=2026-10-15",
            fixture.fund_portfolio
        ),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(
        body["portfolio"]["portfolio_id"],
        fixture.fund_portfolio.to_string()
    );
    assert!(
        body["portfolio"]["value"]
            .as_str()
            .unwrap_or_default()
            .starts_with("65700")
    );
    assert_eq!(body["activity"]["valuations"].as_array().unwrap().len(), 1);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/portfolios/{}", fixture.bx_units),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert!(
        body["portfolio"]["value"]
            .as_str()
            .unwrap_or_default()
            .starts_with("331370")
    );
    let holding = &body["portfolio"]["holdings"][0];
    assert_eq!(holding["price_source"], "market_price");
    assert_eq!(holding["price_source_id"], "test");
    assert_eq!(holding["price_adjustment"], "unadjusted");
    assert!(
        holding["price"]
            .as_str()
            .unwrap_or_default()
            .starts_with("130")
    );
    assert_eq!(holding["quantity_as_of"], "2026-10-01");
    assert_eq!(holding["price_as_of"], "2026-12-09");

    // The old portfolio operations are retired.
    for path in [
        "/api/bx-wealth/portfolios",
        &format!("/api/bx-wealth/portfolios/{}", fixture.fund_portfolio),
    ] {
        let response =
            common::auth::send(&state, axum::http::Method::GET, path, None, Some(&token)).await;
        common::auth::assert_status(response, StatusCode::NOT_FOUND);
    }

    cleanup(&pool, &fixture).await;
}

#[tokio::test]
async fn known_as_of_and_activity_filters_follow_the_selected_cutoffs() {
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let _guard = DB_LOCK.lock().await;
    reset_bx(&pool).await;
    let fixture = seed(&pool).await;
    let (state, token, _actor) = harness(pool.clone());

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/portfolios?known_as_of=2026-11-15",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert!(
        body["value"]
            .as_str()
            .unwrap_or_default()
            .starts_with("371580"),
        "unexpected known-cutoff value: {body}"
    );

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/portfolios?known_as_of=2026-10-01",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert!(body["value"].is_null());
    assert_eq!(body["coverage"], "none");

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!(
            "/api/portfolios/{}?known_as_of=2026-11-15",
            fixture.bx_units
        ),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert!(
        body["portfolio"]["value"]
            .as_str()
            .unwrap_or_default()
            .starts_with("305880")
    );
    let holding = &body["portfolio"]["holdings"][0];
    assert_eq!(holding["price_source"], "nav");
    assert_eq!(holding["price_adjustment"], "none");
    assert!(
        holding["price_source_id"]
            .as_str()
            .unwrap_or_default()
            .starts_with("bx:")
    );
    assert_eq!(holding["price_as_of"], "2026-10-01");

    for (as_of, contributions, distributions, valuations) in [
        ("2026-02-01", 0, 0, 0),
        ("2026-03-01", 1, 1, 0),
        ("2026-10-15", 1, 1, 1),
    ] {
        let response = common::auth::send(
            &state,
            axum::http::Method::GET,
            &format!("/api/portfolios/{}?as_of={as_of}", fixture.fund_portfolio),
            None,
            Some(&token),
        )
        .await;
        let response = common::auth::assert_status(response, StatusCode::OK);
        let body = common::auth::json(response).await;
        assert_eq!(
            body["activity"]["contributions"].as_array().unwrap().len(),
            contributions,
            "contributions at {as_of}"
        );
        assert_eq!(
            body["activity"]["distributions"].as_array().unwrap().len(),
            distributions,
            "distributions at {as_of}"
        );
        assert_eq!(
            body["activity"]["valuations"].as_array().unwrap().len(),
            valuations,
            "valuations at {as_of}"
        );
    }

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!(
            "/api/portfolios/{}?as_of=2026-03-01&known_as_of=2026-10-01",
            fixture.fund_portfolio
        ),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert!(
        body["activity"]["contributions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(
        body["activity"]["distributions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(body["portfolio"]["value"].is_null());

    cleanup(&pool, &fixture).await;
}

#[tokio::test]
async fn temporal_validation_and_missing_periods_are_explicit() {
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let _guard = DB_LOCK.lock().await;
    reset_bx(&pool).await;
    let fixture = seed(&pool).await;
    let (state, token, _actor) = harness(pool.clone());

    for path in [
        "/api/portfolios?as_of=not-a-date",
        "/api/portfolios?known_as_of=not-a-date",
    ] {
        let response =
            common::auth::send(&state, axum::http::Method::GET, path, None, Some(&token)).await;
        let response = common::auth::assert_status(response, StatusCode::BAD_REQUEST);
        let body = common::auth::json(response).await;
        assert_eq!(body["error"]["code"], "invalid_time");
    }

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/portfolios/00000000-0000-4000-8000-000000000000",
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::NOT_FOUND);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/portfolios?as_of=2025-01-01",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert!(body["value"].is_null());
    assert_eq!(body["coverage"], "none");
    assert_eq!(body["roots"].as_array().unwrap().len(), 3);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!(
            "/api/portfolios/{}?as_of=2027-06-15",
            fixture.fund_portfolio
        ),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(
        body["activity"]["missing_periods"],
        serde_json::json!(["2026-12-31", "2027-03-31"])
    );

    cleanup(&pool, &fixture).await;
}

#[tokio::test]
async fn documents_tax_and_migrations_are_readable() {
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let _guard = DB_LOCK.lock().await;
    reset_bx(&pool).await;
    let fixture = seed(&pool).await;
    let (state, token, _actor) = harness(pool.clone());
    let tree_response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/portfolios",
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(tree_response, StatusCode::OK);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/bx-wealth/documents",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["total"], 1);
    assert_eq!(
        body["items"][0]["content_url"],
        format!("/bx-wealth/documents/{}/content", fixture.document)
    );
    assert!(
        body["items"][0]["portfolio_id"].is_string(),
        "document must carry its optional portfolio association: {body}"
    );
    assert!(
        body["items"][0]["portfolio_path"].is_array(),
        "document must carry its portfolio path: {body}"
    );

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/bx-wealth/documents/{}/content", fixture.document),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let expected_etag = format!(
        "\"{}\"",
        obolargus_core::bx_wealth::migrations::package::sha256_hex(b"BX Wealth fixture document")
    );
    assert_eq!(
        response
            .headers()
            .get("etag")
            .and_then(|value| value.to_str().ok()),
        Some(expected_etag.as_str())
    );

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/bx-wealth/tax",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["total"], 1);
    assert_eq!(body["items"][0]["fund_code"], "BREP X");
    assert_eq!(
        body["items"][0]["portfolio_id"],
        fixture.fund_portfolio.to_string()
    );
    assert!(
        body["items"][0]["portfolio_path"]
            .as_array()
            .expect("tax portfolio path")
            .iter()
            .any(|segment| segment["name"] == "BREP X")
    );

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/bx-wealth/tax/{}", fixture.tax),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["lines"].as_array().unwrap().len(), 1);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/bx-wealth/migrations",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["total"], 1);
    assert_eq!(body["items"][0]["package_version"], "bxw-test");

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/bx-wealth/migrations/{}", fixture.migration),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["package_version"], "bxw-test");

    cleanup(&pool, &fixture).await;
}

#[tokio::test]
async fn spreadsheet_documents_preview_as_sheets() {
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let _guard = DB_LOCK.lock().await;
    reset_bx(&pool).await;
    let fixture = seed(&pool).await;
    let bytes: &[u8] = include_bytes!("../../obolargus_core/tests/fixtures/bx_wealth/sample.xlsx");
    sqlx::query("UPDATE bx_document_content SET content = $1, sha256 = $2 WHERE document_id = $3")
        .bind(bytes)
        .bind(obolargus_core::bx_wealth::migrations::package::sha256_hex(
            bytes,
        ))
        .bind(fixture.document)
        .execute(&pool)
        .await
        .expect("xlsx content");
    let (state, token, _actor) = harness(pool.clone());

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/bx-wealth/documents/{}/preview", fixture.document),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["sheets"][0], "Sheet1");
    assert_eq!(body["sheet_index"], 0);
    assert_eq!(body["name"], "Sheet1");
    assert_eq!(body["rows"][1][0], "BREP X");
    assert_eq!(body["offset"], 0);
    assert_eq!(body["limit"], 500);
    assert_eq!(body["column_limit"], 100);
    assert!(body["total_rows"].as_u64().unwrap_or(0) >= 2);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!(
            "/api/bx-wealth/documents/{}/preview?offset=1&limit=1",
            fixture.document
        ),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["rows"].as_array().unwrap().len(), 1);
    assert_eq!(body["rows"][0][0], "BREP X");
    assert_eq!(body["limit"], 1);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!(
            "/api/bx-wealth/documents/{}/preview?sheet=9",
            fixture.document
        ),
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::BAD_REQUEST);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/bx-wealth/documents/00000000-0000-0000-0000-000000000000/preview",
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::NOT_FOUND);

    cleanup(&pool, &fixture).await;
}

#[tokio::test]
async fn non_primary_owner_is_forbidden() {
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let _guard = DB_LOCK.lock().await;
    reset_bx(&pool).await;
    let fixture = seed(&pool).await;
    let (state, _token, _actor) = harness(pool.clone());
    let bob = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let bob_token = common::auth::access_token(&state.auth, &bob);
    assert!(!is_primary_owner(
        &state,
        &obolargus_server::auth::AuthUser {
            actor_id: bob.id.to_string(),
            owner_id: bob.id.to_string(),
            email: bob.email.clone(),
        }
    ));
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/bx-wealth/portfolios",
        None,
        Some(&bob_token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/portfolios",
        None,
        Some(&bob_token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["roots"].as_array().unwrap().len(), 3);
    assert!(
        body["value"].is_null(),
        "bob must not see alice's BX values"
    );
    cleanup(&pool, &fixture).await;
}

#[tokio::test]
async fn final_owner_maps_to_sentinel_only_for_the_primary_owner() {
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let (state, _token, _actor) = harness(pool);
    let alice = common::auth::seed_actor(&state.auth, common::auth::ALICE, None);
    let bob = common::auth::seed_actor(&state.auth, common::auth::BOB, None);
    let alice_user = obolargus_server::auth::AuthUser {
        actor_id: alice.id.to_string(),
        owner_id: alice.id.to_string(),
        email: alice.email.clone(),
    };
    let bob_user = obolargus_server::auth::AuthUser {
        actor_id: bob.id.to_string(),
        owner_id: bob.id.to_string(),
        email: bob.email.clone(),
    };
    assert_eq!(final_owner_id(&state, &alice_user), OWNER);
    assert_eq!(final_owner_id(&state, &bob_user), bob.id.to_string());
}

#[tokio::test]
async fn staged_datasets_and_run_status_are_owner_scoped() {
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let _guard = DB_LOCK.lock().await;
    reset_bx(&pool).await;
    let (state, token, actor_id) = harness(pool.clone());
    let owner = actor_id.to_string();
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO bx_import_runs
             (owner_id, kind, status, phase, inputs, corpus_root, started_at)
         VALUES ($1, 'extract', 'complete', 'report', '{}'::jsonb, 'BX Wealth', NOW())
         RETURNING id",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("run");
    let dataset: Uuid = sqlx::query_scalar(
        "INSERT INTO bx_staged_datasets
             (owner_id, import_run_id, version, status, corpus_fingerprint,
              manifest_key, record_counts, totals)
         VALUES ($1, $2, 1, 'draft', 'sha256:test', 'manifest:test',
                 '{\"contribution\": 1}'::jsonb, '{}'::jsonb)
         RETURNING id",
    )
    .bind(&owner)
    .bind(run)
    .fetch_one(&pool)
    .await
    .expect("dataset");

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/bx-wealth/datasets",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["total"], 1);
    assert_eq!(body["items"][0]["id"], dataset.to_string());

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/bx-wealth/imports/{run}"),
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["status"], "complete");

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/bx-wealth/datasets/{dataset}/decisions"),
        Some(serde_json::json!({
            "subject_type": "record",
            "subject_key": "contribution:test",
            "decision": "defer",
            "reason": "needs review"
        })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert_eq!(body["status"], "recorded");

    let decisions: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM bx_review_decisions WHERE dataset_id = $1")
            .bind(dataset)
            .fetch_one(&pool)
            .await
            .expect("decision count");
    assert_eq!(decisions, 1);
}

async fn wait_for_run(state: &AppState, token: &str, run: &str) -> serde_json::Value {
    for _ in 0..100 {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let response = common::auth::send(
            state,
            axum::http::Method::GET,
            &format!("/api/bx-wealth/imports/{run}"),
            None,
            Some(token),
        )
        .await;
        let response = common::auth::assert_status(response, StatusCode::OK);
        let body = common::auth::json(response).await;
        if body["status"] != "running" && body["status"] != "queued" {
            return body;
        }
    }
    panic!("run {run} did not finish");
}

#[tokio::test]
async fn organize_import_review_and_status_routes() {
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let _guard = DB_LOCK.lock().await;
    reset_bx(&pool).await;
    let (mut state, token, _actor) = harness(pool.clone());
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let corpus = std::env::temp_dir().join(format!("obolargus-server-bx-{stamp}"));
    std::fs::create_dir_all(&corpus).unwrap();
    let fixture = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../obolargus_core/tests/fixtures/bx_wealth/sample.pdf");
    std::fs::copy(&fixture, corpus.join("02-25-26 BREP X - Distribution.pdf")).unwrap();
    state.config.bx_wealth_corpus_dir = corpus.to_string_lossy().into_owned();

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/bx-wealth/organize",
        Some(serde_json::json!({ "mode": "dry_run" })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    let run = body["run_id"].as_str().unwrap().to_string();
    let finished = wait_for_run(&state, &token, &run).await;
    assert_eq!(finished["status"], "complete");

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/bx-wealth/organize",
        Some(serde_json::json!({ "mode": "nonsense" })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/bx-wealth/imports",
        Some(serde_json::json!({})),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    let import_run = body["run_id"].as_str().unwrap().to_string();
    let finished = wait_for_run(&state, &token, &import_run).await;
    assert_eq!(finished["status"], "complete");

    let seeded = seed(&pool).await;
    sqlx::query(
        "UPDATE bx_documents SET canonical_filename = 'M21944143 - BREP X 2.pdf' WHERE id = $1",
    )
    .bind(seeded.document)
    .execute(&pool)
    .await
    .unwrap();
    for path in [
        "/api/bx-wealth/documents".to_string(),
        format!("/api/bx-wealth/documents/{}", seeded.document),
    ] {
        let response =
            common::auth::send(&state, axum::http::Method::GET, &path, None, Some(&token)).await;
        common::auth::assert_status(response, StatusCode::OK);
    }
    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        &format!("/api/bx-wealth/imports/{}", Uuid::new_v4()),
        None,
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let mut no_pool = state.clone();
    no_pool.pool = None;
    for path in [
        "/api/bx-wealth/status",
        "/api/bx-wealth/datasets",
        "/api/bx-wealth/documents",
        "/api/bx-wealth/migrations",
        "/api/portfolios",
        "/api/bx-wealth/tax",
    ] {
        let response =
            common::auth::send(&no_pool, axum::http::Method::GET, path, None, Some(&token)).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
    }

    let response = common::auth::send(
        &state,
        axum::http::Method::PATCH,
        "/api/bx-wealth/corpus-location",
        Some(serde_json::json!({ "path": corpus })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/bx-wealth/status",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    assert!(body["corpus_present"].as_bool().unwrap());
    assert_eq!(body["corpus_root"], corpus.to_string_lossy().as_ref());
    assert!(body["counts"]["documents"].as_i64().unwrap() >= 0);

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/bx-wealth/datasets",
        None,
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    let dataset = body["items"][0]["id"].as_str().unwrap().to_string();

    for path in [
        format!("/api/bx-wealth/datasets/{dataset}"),
        format!("/api/bx-wealth/datasets/{dataset}/documents"),
        format!("/api/bx-wealth/datasets/{dataset}/records"),
    ] {
        let response =
            common::auth::send(&state, axum::http::Method::GET, &path, None, Some(&token)).await;
        common::auth::assert_status(response, StatusCode::OK);
    }

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/bx-wealth/datasets/{dataset}/decisions"),
        Some(serde_json::json!({
            "subject_type": "portfolio",
            "subject_key": "portfolio:test",
            "decision": "approve",
            "reason": "ok"
        })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/bx-wealth/datasets/{dataset}/decisions"),
        Some(serde_json::json!({
            "subject_type": "portfolio",
            "subject_key": "portfolio:test",
            "decision": "nonsense",
            "reason": "ok"
        })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/bx-wealth/datasets/{dataset}/exclude"),
        Some(serde_json::json!({ "reason": "x" })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let document_key: Option<String> = sqlx::query_scalar(
        "SELECT document_key FROM bx_staged_documents WHERE dataset_id = $1 LIMIT 1",
    )
    .bind(Uuid::parse_str(&dataset).unwrap())
    .fetch_optional(&pool)
    .await
    .unwrap();
    let record_id: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM bx_staged_records WHERE dataset_id = $1 LIMIT 1")
            .bind(Uuid::parse_str(&dataset).unwrap())
            .fetch_optional(&pool)
            .await
            .unwrap();
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/bx-wealth/datasets/{dataset}/exclude"),
        Some(serde_json::json!({
            "reason": "owner excluded",
            "document_keys": document_key.into_iter().collect::<Vec<_>>(),
            "record_ids": record_id.map(|id| vec![id.to_string()]).unwrap_or_default()
        })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        &format!("/api/bx-wealth/datasets/{dataset}/approve"),
        Some(serde_json::json!({
            "overrides": ["reconciliation:capital-call-2026-02-23"]
        })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);

    for path in [
        "/api/bx-wealth/datasets/not-a-uuid".to_string(),
        format!("/api/bx-wealth/datasets/{}", Uuid::new_v4()),
        format!("/api/bx-wealth/documents/{}", Uuid::new_v4()),
        format!("/api/bx-wealth/migrations/{}", Uuid::new_v4()),
        format!("/api/bx-wealth/tax/{}", Uuid::new_v4()),
        format!("/api/bx-wealth/portfolios/{}", Uuid::new_v4()),
    ] {
        let response =
            common::auth::send(&state, axum::http::Method::GET, &path, None, Some(&token)).await;
        assert!(
            response.status() == StatusCode::NOT_FOUND
                || response.status() == StatusCode::BAD_REQUEST,
            "{path} returned {}",
            response.status()
        );
    }

    let response = common::auth::send(
        &state,
        axum::http::Method::GET,
        "/api/bx-wealth/migrations",
        None,
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/bx-wealth/imports",
        Some(serde_json::json!({ "corpus_root": "/does/not/exist" })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    let failed_run = body["run_id"].as_str().unwrap().to_string();
    let finished = wait_for_run(&state, &token, &failed_run).await;
    assert_eq!(finished["status"], "failed");

    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/bx-wealth/imports",
        Some(serde_json::json!({ "resume_run_id": Uuid::new_v4() })),
        Some(&token),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let response = common::auth::send(
        &state,
        axum::http::Method::PATCH,
        "/api/bx-wealth/corpus-location",
        Some(serde_json::json!({ "path": null })),
        Some(&token),
    )
    .await;
    common::auth::assert_status(response, StatusCode::OK);
    state.config.bx_wealth_corpus_dir = "/does/not/exist".to_string();
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/bx-wealth/organize",
        Some(serde_json::json!({ "mode": "apply" })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    let failed_organize = body["run_id"].as_str().unwrap().to_string();
    let finished = wait_for_run(&state, &token, &failed_organize).await;
    assert_eq!(finished["status"], "failed");

    let collision = std::env::temp_dir().join(format!("obolargus-server-bx-collision-{stamp}"));
    std::fs::create_dir_all(collision.join("private-equity/distributions/2026")).unwrap();
    std::fs::copy(
        &fixture,
        collision.join("02-25-26 BREP X - Distribution.pdf"),
    )
    .unwrap();
    std::fs::copy(
        &fixture,
        collision.join("private-equity/distributions/2026/2026-02-25 - BREP X - Distribution.pdf"),
    )
    .unwrap();
    state.config.bx_wealth_corpus_dir = collision.to_string_lossy().into_owned();
    let response = common::auth::send(
        &state,
        axum::http::Method::POST,
        "/api/bx-wealth/organize",
        Some(serde_json::json!({ "mode": "apply" })),
        Some(&token),
    )
    .await;
    let response = common::auth::assert_status(response, StatusCode::OK);
    let body = common::auth::json(response).await;
    let collision_run = body["run_id"].as_str().unwrap().to_string();
    let finished = wait_for_run(&state, &token, &collision_run).await;
    assert_eq!(finished["status"], "partial");

    cleanup(&pool, &seeded).await;
    std::fs::remove_dir_all(corpus).unwrap();
    std::fs::remove_dir_all(collision).unwrap();
}
