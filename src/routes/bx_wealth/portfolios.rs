//! BX Wealth portfolio read routes.

use std::collections::HashMap;

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use chrono::{Datelike, NaiveDate};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::FromRow;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::{final_owner_id, require_primary_owner};
use crate::routes::bx_wealth::{ApiErrorBody, api_error, map_bx_error};

type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiErrorBody>)>;

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, Json<ApiErrorBody>)> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })
}

#[derive(Debug, Clone, FromRow)]
struct PortfolioRow {
    id: Uuid,
    name: String,
    parent_id: Option<Uuid>,
    node_kind: String,
    strategy: Option<String>,
    fund_code: Option<String>,
    status: String,
    reported_value: Option<Decimal>,
    remaining_invested_capital: Option<Decimal>,
    as_of_date: Option<NaiveDate>,
}

async fn load_rows(pool: &sqlx::PgPool, owner_id: &str) -> Result<Vec<PortfolioRow>, sqlx::Error> {
    sqlx::query_as::<_, PortfolioRow>(
        r#"
        SELECT p.id, p.name, p.parent_id, w.node_kind, w.strategy,
               f.short_code AS fund_code, w.status,
               COALESCE(
                   latest.total_unrealized_value,
                   (SELECT b.total_value FROM bx_bx_equity_snapshots b
                    WHERE b.portfolio_id = p.id
                    ORDER BY b.as_of_date DESC LIMIT 1)
               ) AS reported_value,
               latest.total_remaining_invested_capital AS remaining_invested_capital,
               COALESCE(
                   latest.as_of_date,
                   (SELECT b.as_of_date FROM bx_bx_equity_snapshots b
                    WHERE b.portfolio_id = p.id
                    ORDER BY b.as_of_date DESC LIMIT 1)
               ) AS as_of_date
        FROM portfolios p
        JOIN bx_wealth_portfolios w ON w.portfolio_id = p.id
        LEFT JOIN bx_funds f ON f.id = w.fund_id
        LEFT JOIN LATERAL (
            SELECT total_unrealized_value, total_remaining_invested_capital, as_of_date
            FROM bx_valuation_snapshots v
            WHERE v.portfolio_id = p.id
            ORDER BY v.as_of_date DESC
            LIMIT 1
        ) latest ON TRUE
        WHERE w.owner_id = $1
        ORDER BY w.sort_order, p.name
        "#,
    )
    .bind(owner_id)
    .fetch_all(pool)
    .await
}

fn node_value(row: &PortfolioRow, children: Vec<Value>, total: Decimal) -> Value {
    let reported = if total.is_zero() {
        row.reported_value
    } else {
        Some(total)
    };
    json!({
        "portfolio_id": row.id,
        "name": row.name,
        "node_kind": row.node_kind,
        "strategy": row.strategy,
        "fund_code": row.fund_code,
        "status": row.status,
        "value_source": if row.fund_code.is_some() {
            "valuation"
        } else if row.node_kind == "corporate_equity" {
            "bx_equity"
        } else {
            "aggregate"
        },
        "reported_value": reported.map(|value| value.to_string()),
        "remaining_invested_capital": row.remaining_invested_capital.map(|value| value.to_string()),
        "as_of_date": row.as_of_date.map(|date| date.to_string()),
        "children": children,
    })
}

fn build_tree(rows: &[PortfolioRow]) -> (Value, Decimal) {
    let mut by_parent: HashMap<Option<Uuid>, Vec<&PortfolioRow>> = HashMap::new();
    for row in rows {
        by_parent.entry(row.parent_id).or_default().push(row);
    }
    let root = rows
        .iter()
        .find(|row| row.parent_id.is_none())
        .or_else(|| rows.first());
    let Some(root) = root else {
        return (json!(null), Decimal::ZERO);
    };
    fn build(
        row: &PortfolioRow,
        by_parent: &HashMap<Option<Uuid>, Vec<&PortfolioRow>>,
    ) -> (Value, Decimal) {
        let mut child_values = Vec::new();
        let mut total = Decimal::ZERO;
        for child in by_parent.get(&Some(row.id)).into_iter().flatten() {
            let (value, child_total) = build(child, by_parent);
            child_values.push(value);
            total += child_total;
        }
        let own = row.reported_value.unwrap_or(Decimal::ZERO);
        let total = if child_values.is_empty() { own } else { total };
        (node_value(row, child_values, total), total)
    }
    let (value, total) = build(root, &by_parent);
    (value, total)
}

/// `GET /api/bx-wealth/portfolios`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/portfolios",
    tag = "bx-wealth",
    summary = "Read the portfolio hierarchy",

    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn hierarchy(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let rows = load_rows(pool, &final_owner_id(&state, &auth))
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    let (root, total) = build_tree(&rows);
    let as_of = rows.iter().filter_map(|row| row.as_of_date).max();
    Ok(Json(json!({
        "root": root,
        "reported_value": total.to_string(),
        "as_of_date": as_of.map(|date| date.to_string()),
        "currency": "USD",
    })))
}

/// `GET /api/bx-wealth/portfolios/{portfolio_id}`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/portfolios/{portfolio_id}",
    tag = "bx-wealth",
    summary = "Read portfolio detail",
    params(("portfolio_id" = Uuid, Path, description = "Portfolio id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn detail(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(portfolio_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let rows = load_rows(pool, &final_owner_id(&state, &auth))
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    let Some(row) = rows.iter().find(|row| row.id == portfolio_id) else {
        return Err(api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "portfolio not found",
        ));
    };
    let contributions: Vec<Value> = sqlx::query_as::<
        _,
        (
            Uuid,
            NaiveDate,
            String,
            String,
            Option<NaiveDate>,
            Option<String>,
            String,
            Uuid,
            i32,
        ),
    >(
        r#"SELECT id, effective_date, amount::text, amount_type,
                  investment_date, election_period, investment_name,
                  source_document_id, source_page
           FROM bx_contributions WHERE portfolio_id = $1
           ORDER BY effective_date"#,
    )
    .bind(portfolio_id)
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?
    .into_iter()
    .map(
        |(
            id,
            date,
            amount,
            amount_type,
            investment_date,
            election_period,
            investment_name,
            doc,
            page,
        )| {
            json!({
                "id": id,
                "effective_date": date,
                "amount": amount,
                "amount_type": amount_type,
                "investment_date": investment_date,
                "election_period": election_period,
                "investment_name": investment_name,
                "source_document_id": doc,
                "source_page": page,
            })
        },
    )
    .collect();

    let distributions: Vec<Value> = sqlx::query_as::<
        _,
        (
            Uuid,
            NaiveDate,
            String,
            String,
            String,
            String,
            String,
            Uuid,
            i32,
        ),
    >(
        r#"SELECT id, effective_date, total_net_distribution::text,
                  return_of_capital::text, gain_on_investment::text,
                  current_income::text, investment_name,
                  source_document_id, source_page
           FROM bx_distributions WHERE portfolio_id = $1
           ORDER BY effective_date"#,
    )
    .bind(portfolio_id)
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?
    .into_iter()
    .map(
        |(id, date, net, roc, gain, income, investment_name, doc, page)| {
            json!({
                "id": id,
                "effective_date": date,
                "total_net_distribution": net,
                "return_of_capital": roc,
                "gain_on_investment": gain,
                "current_income": income,
                "investment_name": investment_name,
                "source_document_id": doc,
                "source_page": page,
            })
        },
    )
    .collect();

    let valuations: Vec<Value> = sqlx::query_as::<_, (NaiveDate, String, String, Uuid, i32)>(
        r#"SELECT as_of_date, total_unrealized_value::text,
                  total_remaining_invested_capital::text,
                  source_document_id, source_page
           FROM bx_valuation_snapshots WHERE portfolio_id = $1
           ORDER BY as_of_date"#,
    )
    .bind(portfolio_id)
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?
    .into_iter()
    .map(|(date, value, remaining, doc, page)| {
        json!({
            "as_of_date": date,
            "total_unrealized_value": value,
            "total_remaining_invested_capital": remaining,
            "source_document_id": doc,
            "source_page": page,
        })
    })
    .collect();

    let valuation_dates: Vec<NaiveDate> = sqlx::query_scalar(
        "SELECT as_of_date FROM bx_valuation_snapshots WHERE portfolio_id = $1 ORDER BY as_of_date",
    )
    .bind(portfolio_id)
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
    let missing_periods = missing_quarters(&valuation_dates);
    let derivation = json!({
        "reported_value": if row.fund_code.is_some() { "latest valuation" } else if row.node_kind == "corporate_equity" { "latest BX equity snapshot" } else { "sum of child portfolios" },
        "remaining_invested_capital": "latest valuation",
        "missing_periods": "quarter-end dates without a valuation snapshot",
    });

    let children: Vec<Value> = rows
        .iter()
        .filter(|candidate| candidate.parent_id == Some(portfolio_id))
        .map(|child| {
            node_value(
                child,
                Vec::new(),
                child.reported_value.unwrap_or(Decimal::ZERO),
            )
        })
        .collect();

    Ok(Json(json!({
        "portfolio": {
            "portfolio_id": row.id,
            "name": row.name,
            "node_kind": row.node_kind,
            "fund_code": row.fund_code,
            "status": row.status,
        },
        "summary": {
            "reported_value": row.reported_value.map(|value| value.to_string()),
            "remaining_invested_capital": row.remaining_invested_capital.map(|value| value.to_string()),
            "as_of_date": row.as_of_date.map(|date| date.to_string()),
            "currency": "USD",
        },
        "contributions": contributions,
        "distributions": distributions,
        "valuations": valuations,
        "missing_periods": missing_periods,
        "derivation": derivation,
        "investment_details": [],
        "children": children,
    })))
}

fn missing_quarters(dates: &[NaiveDate]) -> Vec<String> {
    let Some(first) = dates.first().copied() else {
        return Vec::new();
    };
    let Some(last) = dates.last().copied() else {
        return Vec::new();
    };
    let mut present = std::collections::BTreeSet::new();
    for date in dates {
        present.insert(*date);
    }
    let mut cursor = quarter_end(first.year(), first.month());
    let mut missing = Vec::new();
    while cursor <= last {
        if !present.contains(&cursor) {
            missing.push(cursor.to_string());
        }
        let (year, month) = if cursor.month() == 3 {
            (cursor.year(), 6)
        } else if cursor.month() == 6 {
            (cursor.year(), 9)
        } else if cursor.month() == 9 {
            (cursor.year(), 12)
        } else {
            (cursor.year() + 1, 3)
        };
        cursor = quarter_end(year, month);
    }
    missing
}

fn quarter_end(year: i32, month: u32) -> NaiveDate {
    let (year, month, day) = match month {
        1..=3 => (year, 3, 31),
        4..=6 => (year, 6, 30),
        7..=9 => (year, 9, 30),
        _ => (year, 12, 31),
    };
    NaiveDate::from_ymd_opt(year, month, day)
        .unwrap_or_else(|| NaiveDate::from_ymd_opt(year, 12, 31).unwrap())
}
