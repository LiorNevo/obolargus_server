//! BX Wealth portfolio read routes.
//!
//! The portfolio value is resolved at a selected effective date and optional
//! knowledge cutoff. There is one value per portfolio; reported statement
//! values and market closes are datapoints in the same timeline.

use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::{final_owner_id, require_primary_owner};
use crate::bx_wealth::portfolios::{
    PortfolioReadError, detail_json, hierarchy_json, parse_known, parse_valid,
};
use crate::routes::ApiResult;
use crate::routes::bx_wealth::{ApiErrorBody, api_error, map_bx_error};

use obolargus_core::temporal::error::TemporalError;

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

fn map_read_error(error: PortfolioReadError) -> (StatusCode, Json<ApiErrorBody>) {
    match error {
        PortfolioReadError::Temporal(error) => map_temporal_error(error),
        PortfolioReadError::Database(error) => map_bx_error(error.into()),
        PortfolioReadError::EmptyHierarchy => api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "portfolio hierarchy is empty",
        ),
        PortfolioReadError::PortfolioNotFound => {
            api_error(StatusCode::NOT_FOUND, "not_found", "portfolio not found")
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
    let value = hierarchy_json(pool, &owner, &auth.owner_id, valid_at, known_at)
        .await
        .map_err(map_read_error)?;
    Ok(Json(value))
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
    let value = detail_json(
        pool,
        &owner,
        &auth.owner_id,
        portfolio_id,
        valid_at,
        known_at,
    )
    .await
    .map_err(map_read_error)?;
    Ok(Json(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bx_wealth::portfolios::{
        component_json, find_node, missing_quarters, node_json, quarter_end,
    };
    use chrono::{TimeZone, Utc};
    use obolargus_core::temporal::positions::{Coverage, ResolvedPortfolio, ValuationComponent};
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
            quantity_as_of: chrono::NaiveDate::from_ymd_opt(2026, 3, 31).unwrap(),
            price: dec("4"),
            price_source: "market_price".to_string(),
            price_source_id: "test".to_string(),
            price_adjustment: "unadjusted".to_string(),
            price_as_of: chrono::NaiveDate::from_ymd_opt(2026, 3, 31).unwrap(),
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
        assert!(
            missing_quarters(&[], chrono::NaiveDate::from_ymd_opt(2026, 12, 31).unwrap())
                .is_empty()
        );

        let dates = vec![
            chrono::NaiveDate::from_ymd_opt(2026, 3, 31).unwrap(),
            chrono::NaiveDate::from_ymd_opt(2026, 9, 30).unwrap(),
        ];
        let missing = missing_quarters(
            &dates,
            chrono::NaiveDate::from_ymd_opt(2027, 3, 31).unwrap(),
        );
        assert_eq!(missing, vec!["2026-06-30", "2026-12-31", "2027-03-31"]);

        let mid_missing = missing_quarters(
            &dates,
            chrono::NaiveDate::from_ymd_opt(2026, 9, 30).unwrap(),
        );
        assert_eq!(mid_missing, vec!["2026-06-30"]);
        let complete = vec![
            chrono::NaiveDate::from_ymd_opt(2026, 3, 31).unwrap(),
            chrono::NaiveDate::from_ymd_opt(2026, 6, 30).unwrap(),
        ];
        assert!(
            missing_quarters(
                &complete,
                chrono::NaiveDate::from_ymd_opt(2026, 6, 30).unwrap()
            )
            .is_empty()
        );

        assert_eq!(
            quarter_end(2026, 2),
            chrono::NaiveDate::from_ymd_opt(2026, 3, 31).unwrap()
        );
        assert_eq!(
            quarter_end(2026, 5),
            chrono::NaiveDate::from_ymd_opt(2026, 6, 30).unwrap()
        );
        assert_eq!(
            quarter_end(2026, 8),
            chrono::NaiveDate::from_ymd_opt(2026, 9, 30).unwrap()
        );
        assert_eq!(
            quarter_end(2026, 11),
            chrono::NaiveDate::from_ymd_opt(2026, 12, 31).unwrap()
        );
    }
}
