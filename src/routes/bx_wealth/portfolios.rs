//! BX Wealth portfolio read routes.
//!
//! The portfolio value is resolved at a selected effective date and optional
//! knowledge cutoff. There is one value per portfolio; reported statement
//! values and market closes are datapoints in the same timeline.

use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::{final_owner_id, require_primary_owner};
use crate::routes::bx_wealth::{ApiErrorBody, api_error, map_bx_error};

use crate::routes::ApiResult;
use obolargus_core::bx_wealth::valuation::bx_wealth_tree_at;
use obolargus_core::temporal::error::TemporalError;
use obolargus_core::temporal::instant::{KnownAt, ValidAt};
use obolargus_core::temporal::positions::ResolvedPortfolio;

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, Json<ApiErrorBody>)> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })
}

fn map_temporal_error(error: TemporalError) -> (StatusCode, Json<ApiErrorBody>) {
    match error {
        TemporalError::InvalidTime { detail } => {
            api_error(StatusCode::BAD_REQUEST, "invalid_time", detail)
        }
        TemporalError::UnknownSubject { subject, id } => api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("{subject} {id}"),
        ),
        other => {
            tracing::error!(error = %other, "BX temporal valuation failed");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "infrastructure",
                "The portfolio valuation could not be completed.",
            )
        }
    }
}

/// Time-travel query parameters.
#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
pub struct PortfolioQuery {
    /// Effective date or RFC 3339 instant. A date means end of that day in UTC.
    pub as_of: Option<String>,
    /// Optional knowledge cutoff date or RFC 3339 instant.
    pub known_as_of: Option<String>,
}

fn parse_valid(raw: Option<&str>) -> Result<ValidAt, TemporalError> {
    let Some(raw) = raw else {
        let date = Utc::now().date_naive();
        let instant = date
            .and_hms_micro_opt(23, 59, 59, 999_999)
            .ok_or_else(|| TemporalError::invalid_time("invalid current date"))?;
        return ValidAt::new(instant.and_utc());
    };
    if let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
        let instant = date
            .and_hms_micro_opt(23, 59, 59, 999_999)
            .ok_or_else(|| TemporalError::invalid_time(format!("invalid date {raw}")))?;
        return ValidAt::new(instant.and_utc());
    }
    let instant = raw
        .parse::<DateTime<Utc>>()
        .map_err(|error| TemporalError::invalid_time(format!("{raw}: {error}")))?;
    ValidAt::new(instant)
}

fn parse_known(raw: Option<&str>) -> Result<Option<KnownAt>, TemporalError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    if let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
        let instant = date
            .and_hms_micro_opt(23, 59, 59, 999_999)
            .ok_or_else(|| TemporalError::invalid_time(format!("invalid date {raw}")))?;
        return Ok(Some(KnownAt::new(instant.and_utc())?));
    }
    let instant = raw
        .parse::<DateTime<Utc>>()
        .map_err(|error| TemporalError::invalid_time(format!("{raw}: {error}")))?;
    Ok(Some(KnownAt::new(instant)?))
}

fn node_json(node: &ResolvedPortfolio) -> Value {
    json!({
        "portfolio_id": node.portfolio_id,
        "name": node.name,
        "node_kind": node.node_kind,
        "strategy": node.strategy,
        "fund_code": node.fund_code,
        "status": node.status,
        "value": node.value.map(|value| value.to_string()),
        "value_source": node.value_source,
        "value_as_of": node.value_as_of.map(|at| at.to_rfc3339()),
        "known_at": node.known_at.map(|at| at.to_rfc3339()),
        "remaining_invested_capital": node.remaining_capital.map(|value| value.to_string()),
        "coverage": node.coverage.as_str(),
        "unpriced_children": node.unpriced_children,
        "unpriced_names": node.unpriced_names,
        "children": node.children.iter().map(node_json).collect::<Vec<_>>(),
    })
}

fn find_node(node: &ResolvedPortfolio, id: Uuid) -> Option<&ResolvedPortfolio> {
    if node.portfolio_id == id {
        return Some(node);
    }
    node.children.iter().find_map(|child| find_node(child, id))
}

fn component_json(component: &obolargus_core::temporal::positions::ValuationComponent) -> Value {
    json!({
        "asset_id": component.asset_id,
        "quantity": component.quantity.to_string(),
        "quantity_as_of": component.quantity_as_of,
        "price": component.price.to_string(),
        "price_source": component.price_source,
        "price_source_id": component.price_source_id,
        "price_adjustment": component.price_adjustment,
        "price_as_of": component.price_as_of,
        "value": component.value.to_string(),
    })
}

/// `GET /api/bx-wealth/portfolios`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/portfolios",
    tag = "bx-wealth",
    summary = "Read the portfolio hierarchy at a selected date",
    params(PortfolioQuery),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn hierarchy(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Query(query): Query<PortfolioQuery>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let valid_at = parse_valid(query.as_of.as_deref()).map_err(map_temporal_error)?;
    let known_at = parse_known(query.known_as_of.as_deref()).map_err(map_temporal_error)?;
    let owner = final_owner_id(&state, &auth);
    let root = bx_wealth_tree_at(pool, &owner, valid_at, known_at)
        .await
        .map_err(map_temporal_error)?;
    Ok(Json(json!({
        "as_of": valid_at.as_datetime().to_rfc3339(),
        "known_as_of": known_at.map(|at| at.as_datetime().to_rfc3339()),
        "currency": "USD",
        "coverage": root.as_ref().map(|root| root.coverage.as_str()).unwrap_or("none"),
        "value": root.as_ref().and_then(|root| root.value).map(|value| value.to_string()),
        "root": root.as_ref().map(node_json),
    })))
}

/// `GET /api/bx-wealth/portfolios/{portfolio_id}`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/portfolios/{portfolio_id}",
    tag = "bx-wealth",
    summary = "Read portfolio detail at a selected date",
    params(("portfolio_id" = Uuid, Path, description = "Portfolio id"), PortfolioQuery),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn detail(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(portfolio_id): Path<Uuid>,
    Query(query): Query<PortfolioQuery>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let valid_at = parse_valid(query.as_of.as_deref()).map_err(map_temporal_error)?;
    let known_at = parse_known(query.known_as_of.as_deref()).map_err(map_temporal_error)?;
    let owner = final_owner_id(&state, &auth);
    let root = bx_wealth_tree_at(pool, &owner, valid_at, known_at)
        .await
        .map_err(map_temporal_error)?
        .ok_or_else(|| {
            api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                "portfolio hierarchy is empty",
            )
        })?;
    let node = find_node(&root, portfolio_id)
        .ok_or_else(|| api_error(StatusCode::NOT_FOUND, "not_found", "portfolio not found"))?;
    let as_of_date = valid_at.as_datetime().date_naive();
    let known_value = known_at.map(|at| at.as_datetime());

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
           FROM bx_contributions
           WHERE portfolio_id = $1 AND effective_date <= $2
             AND ($3::timestamptz IS NULL OR knowledge_at <= $3)
           ORDER BY effective_date"#,
    )
    .bind(portfolio_id)
    .bind(as_of_date)
    .bind(known_value)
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
           FROM bx_distributions
           WHERE portfolio_id = $1 AND effective_date <= $2
             AND ($3::timestamptz IS NULL OR knowledge_at <= $3)
           ORDER BY effective_date"#,
    )
    .bind(portfolio_id)
    .bind(as_of_date)
    .bind(known_value)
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
           FROM bx_valuation_snapshots
           WHERE portfolio_id = $1 AND as_of_date <= $2
             AND ($3::timestamptz IS NULL OR knowledge_at <= $3)
           ORDER BY as_of_date"#,
    )
    .bind(portfolio_id)
    .bind(as_of_date)
    .bind(known_value)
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
        r#"SELECT as_of_date FROM bx_valuation_snapshots
           WHERE portfolio_id = $1 AND as_of_date <= $2
             AND ($3::timestamptz IS NULL OR knowledge_at <= $3)
           ORDER BY as_of_date"#,
    )
    .bind(portfolio_id)
    .bind(as_of_date)
    .bind(known_value)
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
    let missing_periods = missing_quarters(&valuation_dates, as_of_date);

    Ok(Json(json!({
        "as_of": valid_at.as_datetime().to_rfc3339(),
        "known_as_of": known_at.map(|at| at.as_datetime().to_rfc3339()),
        "portfolio": {
            "portfolio_id": node.portfolio_id,
            "name": node.name,
            "node_kind": node.node_kind,
            "fund_code": node.fund_code,
            "status": node.status,
        },
        "summary": {
            "value": node.value.map(|value| value.to_string()),
            "value_source": node.value_source,
            "value_as_of": node.value_as_of.map(|at| at.to_rfc3339()),
            "known_at": node.known_at.map(|at| at.to_rfc3339()),
            "remaining_invested_capital": node.remaining_capital.map(|value| value.to_string()),
            "coverage": node.coverage.as_str(),
            "currency": "USD",
            "components": node.components.iter().map(component_json).collect::<Vec<_>>(),
            "unpriced": node.unpriced_children,
            "unpriced_names": node.unpriced_names,
        },
        "contributions": contributions,
        "distributions": distributions,
        "valuations": valuations,
        "missing_periods": missing_periods,
        "investment_details": [],
        "children": node.children.iter().map(node_json).collect::<Vec<_>>(),
    })))
}

fn missing_quarters(dates: &[NaiveDate], as_of: NaiveDate) -> Vec<String> {
    let Some(first) = dates.first().copied() else {
        return Vec::new();
    };
    let mut present = std::collections::BTreeSet::new();
    for date in dates {
        present.insert(*date);
    }
    let mut cursor = quarter_end(first.year(), first.month());
    let mut missing = Vec::new();
    while cursor <= as_of {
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
        .unwrap_or_else(|| NaiveDate::from_ymd_opt(year, 12, 31).unwrap_or(NaiveDate::MAX))
}
