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
use obolargus_core::bx_wealth::valuation::{
    allocation_fund_totals_at, allocation_trees_at, bx_wealth_tree_at, combine_holdings_tree,
};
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
    let household = bx_wealth_tree_at(pool, &owner, valid_at, known_at)
        .await
        .map_err(map_temporal_error)?;
    let allocation_roots = allocation_trees_at(pool, &auth.owner_id, valid_at, known_at)
        .await
        .map_err(map_temporal_error)?;
    let root = match household {
        Some(household) => {
            let allocation_by_fund =
                allocation_fund_totals_at(pool, &auth.owner_id, valid_at, known_at)
                    .await
                    .map_err(map_temporal_error)?;
            Some(combine_holdings_tree(
                household,
                allocation_roots.clone(),
                &allocation_by_fund,
            ))
        }
        None => None,
    };
    Ok(Json(json!({
        "as_of": valid_at.as_datetime().to_rfc3339(),
        "known_as_of": known_at.map(|at| at.as_datetime().to_rfc3339()),
        "currency": "USD",
        "coverage": root.as_ref().map(|root| root.coverage.as_str()).unwrap_or("none"),
        "value": root.as_ref().and_then(|root| root.value).map(|value| value.to_string()),
        "root": root.as_ref().map(node_json),
        "allocation_roots": allocation_roots.iter().map(node_json).collect::<Vec<_>>(),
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
    let household = bx_wealth_tree_at(pool, &owner, valid_at, known_at)
        .await
        .map_err(map_temporal_error)?
        .ok_or_else(|| {
            api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                "portfolio hierarchy is empty",
            )
        })?;
    let allocation_roots = allocation_trees_at(pool, &auth.owner_id, valid_at, known_at)
        .await
        .map_err(map_temporal_error)?;
    let allocation_by_fund = allocation_fund_totals_at(pool, &auth.owner_id, valid_at, known_at)
        .await
        .map_err(map_temporal_error)?;
    let root = combine_holdings_tree(household, allocation_roots, &allocation_by_fund);
    let found = find_node(&root, portfolio_id)
        .cloned()
        .ok_or_else(|| api_error(StatusCode::NOT_FOUND, "not_found", "portfolio not found"))?;
    let node = &found;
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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use obolargus_core::temporal::positions::{Coverage, ValuationComponent};
    use rust_decimal::Decimal;
    use std::str::FromStr;

    fn dec(value: &str) -> Decimal {
        Decimal::from_str(value).unwrap()
    }

    fn portfolio(
        id: Uuid,
        name: &str,
        value: Option<Decimal>,
        children: Vec<ResolvedPortfolio>,
    ) -> ResolvedPortfolio {
        ResolvedPortfolio {
            portfolio_id: id,
            name: name.to_string(),
            parent_id: None,
            node_kind: "fund".to_string(),
            strategy: Some("real_estate".to_string()),
            fund_code: Some("BREP X".to_string()),
            status: "active".to_string(),
            value,
            value_source: value.map(|_| "snapshot".to_string()),
            value_as_of: value.map(|_| Utc.with_ymd_and_hms(2026, 3, 31, 23, 59, 59).unwrap()),
            known_at: value.map(|_| Utc.with_ymd_and_hms(2026, 4, 1, 0, 0, 0).unwrap()),
            remaining_capital: value.map(|_| dec("12.5")),
            coverage: if value.is_some() {
                Coverage::Complete
            } else {
                Coverage::None
            },
            unpriced_children: Vec::new(),
            unpriced_names: Vec::new(),
            components: Vec::new(),
            children,
        }
    }

    #[test]
    fn parse_valid_and_known_cover_dates_instants_and_errors() {
        let default = parse_valid(None).unwrap();
        assert_eq!(default.as_datetime().date_naive(), Utc::now().date_naive());
        assert_eq!(
            default.as_datetime().time(),
            chrono::NaiveTime::from_hms_micro_opt(23, 59, 59, 999_999).unwrap()
        );

        let date = parse_valid(Some("2026-03-31")).unwrap();
        assert_eq!(
            date.as_datetime().to_rfc3339(),
            "2026-03-31T23:59:59.999999+00:00"
        );
        let instant = parse_valid(Some("2026-03-31T12:00:00Z")).unwrap();
        assert_eq!(
            instant.as_datetime().to_rfc3339(),
            "2026-03-31T12:00:00+00:00"
        );
        assert!(matches!(
            parse_valid(Some("not-a-time")),
            Err(TemporalError::InvalidTime { .. })
        ));

        assert!(parse_known(None).unwrap().is_none());
        let known_date = parse_known(Some("2026-04-01")).unwrap().unwrap();
        assert_eq!(
            known_date.as_datetime().to_rfc3339(),
            "2026-04-01T23:59:59.999999+00:00"
        );
        let known_instant = parse_known(Some("2026-04-01T08:00:00Z")).unwrap().unwrap();
        assert_eq!(
            known_instant.as_datetime().to_rfc3339(),
            "2026-04-01T08:00:00+00:00"
        );
        assert!(matches!(
            parse_known(Some("bad")),
            Err(TemporalError::InvalidTime { .. })
        ));
    }

    #[test]
    fn temporal_errors_map_to_http_responses() {
        let invalid = map_temporal_error(TemporalError::InvalidTime {
            detail: "bad date".to_string(),
        });
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST);
        assert_eq!(invalid.1.0.error.code, "invalid_time");

        let unknown = map_temporal_error(TemporalError::UnknownSubject {
            subject: "portfolio".to_string(),
            id: "abc".to_string(),
        });
        assert_eq!(unknown.0, StatusCode::NOT_FOUND);
        assert_eq!(unknown.1.0.error.code, "not_found");

        let internal = map_temporal_error(TemporalError::NoValue {
            subject: "portfolio".to_string(),
            at: "2026-01-01".to_string(),
        });
        assert_eq!(internal.0, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(internal.1.0.error.code, "infrastructure");
        assert_eq!(
            internal.1.0.error.message,
            "The portfolio valuation could not be completed."
        );
    }

    #[test]
    fn node_and_component_json_serialize_optional_fields() {
        let child_id = Uuid::new_v4();
        let parent_id = Uuid::new_v4();
        let child = portfolio(child_id, "Child", None, Vec::new());
        let parent = portfolio(parent_id, "Parent", Some(dec("100.25")), vec![child]);

        let json = node_json(&parent);
        assert_eq!(json["portfolio_id"], parent_id.to_string());
        assert_eq!(json["value"], "100.25");
        assert_eq!(json["remaining_invested_capital"], "12.5");
        assert_eq!(json["coverage"], "complete");
        assert_eq!(json["children"][0]["value"], Value::Null);
        assert_eq!(json["children"][0]["coverage"], "none");
        assert_eq!(json["children"][0]["value_source"], Value::Null);
        assert_eq!(json["children"][0]["value_as_of"], Value::Null);
        assert_eq!(json["children"][0]["known_at"], Value::Null);

        assert_eq!(find_node(&parent, parent_id).unwrap().name, "Parent");
        assert_eq!(find_node(&parent, child_id).unwrap().name, "Child");
        assert!(find_node(&parent, Uuid::new_v4()).is_none());

        let component = ValuationComponent {
            asset_id: Uuid::new_v4(),
            quantity: dec("2.5"),
            quantity_as_of: NaiveDate::from_ymd_opt(2026, 3, 31).unwrap(),
            price: dec("4"),
            price_source: "market_price".to_string(),
            price_source_id: "test".to_string(),
            price_adjustment: "unadjusted".to_string(),
            price_as_of: NaiveDate::from_ymd_opt(2026, 3, 31).unwrap(),
            price_known_at: Utc.with_ymd_and_hms(2026, 4, 1, 0, 0, 0).unwrap(),
            value: dec("10"),
        };
        let component = component_json(&component);
        assert_eq!(component["quantity"], "2.5");
        assert_eq!(component["price"], "4");
        assert_eq!(component["value"], "10");
        assert_eq!(component["price_source"], "market_price");
    }

    #[test]
    fn missing_quarters_lists_gaps_from_first_through_as_of() {
        assert!(missing_quarters(&[], NaiveDate::from_ymd_opt(2026, 12, 31).unwrap()).is_empty());

        let dates = vec![
            NaiveDate::from_ymd_opt(2026, 3, 31).unwrap(),
            NaiveDate::from_ymd_opt(2026, 9, 30).unwrap(),
        ];
        let missing = missing_quarters(&dates, NaiveDate::from_ymd_opt(2027, 3, 31).unwrap());
        assert_eq!(missing, vec!["2026-06-30", "2026-12-31", "2027-03-31"]);

        let mid_missing = missing_quarters(&dates, NaiveDate::from_ymd_opt(2026, 9, 30).unwrap());
        assert_eq!(mid_missing, vec!["2026-06-30"]);
        let complete = vec![
            NaiveDate::from_ymd_opt(2026, 3, 31).unwrap(),
            NaiveDate::from_ymd_opt(2026, 6, 30).unwrap(),
        ];
        assert!(
            missing_quarters(&complete, NaiveDate::from_ymd_opt(2026, 6, 30).unwrap()).is_empty()
        );

        assert_eq!(
            quarter_end(2026, 2),
            NaiveDate::from_ymd_opt(2026, 3, 31).unwrap()
        );
        assert_eq!(
            quarter_end(2026, 5),
            NaiveDate::from_ymd_opt(2026, 6, 30).unwrap()
        );
        assert_eq!(
            quarter_end(2026, 8),
            NaiveDate::from_ymd_opt(2026, 9, 30).unwrap()
        );
        assert_eq!(
            quarter_end(2026, 11),
            NaiveDate::from_ymd_opt(2026, 12, 31).unwrap()
        );
    }
}
