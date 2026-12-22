//! Shared BX Wealth portfolio read service.
//!
//! Used by the REST handlers and the MCP tools so valuation and projection
//! logic has a single implementation.

use chrono::{DateTime, Datelike, NaiveDate, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use obolargus_core::bx_wealth::valuation::{
    allocation_fund_totals_at, allocation_trees_at, bx_wealth_tree_at, combine_holdings_tree,
};
use obolargus_core::temporal::error::TemporalError;
use obolargus_core::temporal::instant::{KnownAt, ValidAt};
use obolargus_core::temporal::positions::ResolvedPortfolio;

/// Error from a shared BX Wealth portfolio read.
#[derive(Debug)]
pub enum PortfolioReadError {
    /// Time parsing or core temporal failure.
    Temporal(TemporalError),
    /// Database query failure.
    Database(sqlx::Error),
    /// No household hierarchy exists at the requested date.
    EmptyHierarchy,
    /// The requested portfolio id is not in the combined hierarchy.
    PortfolioNotFound,
}

impl From<TemporalError> for PortfolioReadError {
    fn from(value: TemporalError) -> Self {
        Self::Temporal(value)
    }
}

impl From<sqlx::Error> for PortfolioReadError {
    fn from(value: sqlx::Error) -> Self {
        Self::Database(value)
    }
}

/// Parses an effective date or RFC 3339 instant. A date means end of that day
/// in UTC.
pub fn parse_valid(raw: Option<&str>) -> Result<ValidAt, TemporalError> {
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

/// Parses an optional knowledge cutoff date or RFC 3339 instant.
pub fn parse_known(raw: Option<&str>) -> Result<Option<KnownAt>, TemporalError> {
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

/// Projection of a resolved portfolio node.
pub(crate) fn node_json(node: &ResolvedPortfolio) -> Value {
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

/// Finds a node by portfolio id.
pub(crate) fn find_node(node: &ResolvedPortfolio, id: Uuid) -> Option<&ResolvedPortfolio> {
    if node.portfolio_id == id {
        return Some(node);
    }
    node.children.iter().find_map(|child| find_node(child, id))
}

/// Projection of one valuation component.
pub(crate) fn component_json(
    component: &obolargus_core::temporal::positions::ValuationComponent,
) -> Value {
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

/// Builds the hierarchy response value.
pub async fn hierarchy_json(
    pool: &PgPool,
    final_owner: &str,
    actor_owner: &str,
    valid_at: ValidAt,
    known_at: Option<KnownAt>,
) -> Result<Value, PortfolioReadError> {
    let household = bx_wealth_tree_at(pool, final_owner, valid_at, known_at).await?;
    let allocation_roots = allocation_trees_at(pool, actor_owner, valid_at, known_at).await?;
    let root = match household {
        Some(household) => {
            let allocation_by_fund =
                allocation_fund_totals_at(pool, actor_owner, valid_at, known_at).await?;
            Some(combine_holdings_tree(
                household,
                allocation_roots.clone(),
                &allocation_by_fund,
            ))
        }
        None => None,
    };
    Ok(json!({
        "as_of": valid_at.as_datetime().to_rfc3339(),
        "known_as_of": known_at.map(|at| at.as_datetime().to_rfc3339()),
        "currency": "USD",
        "coverage": root.as_ref().map(|root| root.coverage.as_str()).unwrap_or("none"),
        "value": root.as_ref().and_then(|root| root.value).map(|value| value.to_string()),
        "root": root.as_ref().map(node_json),
        "allocation_roots": allocation_roots.iter().map(node_json).collect::<Vec<_>>(),
    }))
}

/// Builds one portfolio detail response value.
pub async fn detail_json(
    pool: &PgPool,
    final_owner: &str,
    actor_owner: &str,
    portfolio_id: Uuid,
    valid_at: ValidAt,
    known_at: Option<KnownAt>,
) -> Result<Value, PortfolioReadError> {
    let household = bx_wealth_tree_at(pool, final_owner, valid_at, known_at)
        .await?
        .ok_or(PortfolioReadError::EmptyHierarchy)?;
    let allocation_roots = allocation_trees_at(pool, actor_owner, valid_at, known_at).await?;
    let allocation_by_fund =
        allocation_fund_totals_at(pool, actor_owner, valid_at, known_at).await?;
    let root = combine_holdings_tree(household, allocation_roots, &allocation_by_fund);
    let found = find_node(&root, portfolio_id)
        .cloned()
        .ok_or(PortfolioReadError::PortfolioNotFound)?;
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
    .await?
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
    .await?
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
    .await?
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
    .await?;
    let missing_periods = missing_quarters(&valuation_dates, as_of_date);

    Ok(json!({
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
    }))
}

/// Lists missing quarter-end dates from the first snapshot through `as_of`.
pub(crate) fn missing_quarters(dates: &[NaiveDate], as_of: NaiveDate) -> Vec<String> {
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

/// Returns the quarter-end date containing `month`.
pub(crate) fn quarter_end(year: i32, month: u32) -> NaiveDate {
    let (year, month, day) = match month {
        1..=3 => (year, 3, 31),
        4..=6 => (year, 6, 30),
        7..=9 => (year, 9, 30),
        _ => (year, 12, 31),
    };
    NaiveDate::from_ymd_opt(year, month, day)
        .unwrap_or_else(|| NaiveDate::from_ymd_opt(year, 12, 31).unwrap_or(NaiveDate::MAX))
}
