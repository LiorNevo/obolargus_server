//! Tool execution adapters.
//!
//! Handlers call existing core services directly; they never call the app's
//! HTTP API or execute arbitrary code. Unimplemented catalog entries fail
//! clearly instead of pretending to run.

use serde_json::{Value, json};

use obolargus_core::domain::asset::entity::AssetSearchQuery;
use obolargus_core::domain::asset::search_asset_options;
use obolargus_core::market_data::audit::LoadRunContext;
use obolargus_core::market_data::data_domain::DataDomain;
use obolargus_core::market_data::history::{HistoryFilter, list_history};
use obolargus_core::market_data::load::{
    DEFAULT_ASSET_CURRENCY, IdentifierLoadConfig, run_identifier_load_with_snapshot,
};
use obolargus_core::market_data::types::{LatestBarRequest, TypedIdentifier};
use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};

use crate::AppState;

/// One tool result.
#[derive(Debug, Clone)]
pub struct ToolOutcome {
    /// Bounded, user-facing summary.
    pub summary: String,
    /// Structured data added to the model context.
    pub data: Value,
    /// Whether the data was truncated.
    pub truncated: bool,
}

/// Executes one validated tool call.
pub async fn execute(
    state: &AppState,
    pool: &sqlx::PgPool,
    owner_id: &str,
    tool_id: &str,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let mut outcome = match tool_id {
        "assets.search" => assets_search(pool, arguments).await?,
        "market_data.lookup" => market_lookup(state, arguments).await?,
        "market_data.load" => market_load(state, pool, owner_id, arguments).await?,
        "data_load.history" => data_load_history(state, pool, owner_id, arguments).await?,
        other => {
            return Err(MorpheusError::tool(
                ErrorCode::ToolFailed,
                format!("tool is not implemented: {other}"),
            ));
        }
    };
    let max = state.config.morpheus_tool_max_result_bytes;
    if max > 0 {
        let text = serde_json::to_string(&outcome.data).unwrap_or_default();
        if text.len() > max {
            let mut end = max;
            while end > 0 && !text.is_char_boundary(end) {
                end -= 1;
            }
            outcome.data = json!({ "truncated": true, "preview": &text[..end] });
            outcome.truncated = true;
        }
    }
    Ok(outcome)
}

async fn assets_search(
    pool: &sqlx::PgPool,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let query = arguments
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(10)
        .clamp(1, 50) as u32;
    let options = search_asset_options(
        pool,
        AssetSearchQuery {
            q: Some(query.to_string()),
            limit,
        },
    )
    .await
    .map_err(|error| {
        MorpheusError::tool(ErrorCode::ToolFailed, format!("asset search: {error}"))
    })?;
    let items: Vec<Value> = options
        .iter()
        .map(|option| {
            json!({
                "id": option.id,
                "display_name": option.display_name,
                "asset_type": option.asset_type,
                "currency": option.currency,
                "primary_identifier": option.primary_identifier,
            })
        })
        .collect();
    Ok(ToolOutcome {
        summary: format!("Found {} instruments.", items.len()),
        data: json!({ "items": items }),
        truncated: false,
    })
}

async fn market_load(
    state: &AppState,
    pool: &sqlx::PgPool,
    owner_id: &str,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let identifier = string_argument(arguments, "identifier").ok_or_else(|| {
        MorpheusError::tool(ErrorCode::ToolInvalidArguments, "identifier is required")
    })?;
    let date = date_argument(arguments, "date")?
        .ok_or_else(|| MorpheusError::tool(ErrorCode::ToolInvalidArguments, "date is required"))?;
    let snapshot = state.market_data.snapshot();
    let report = run_identifier_load_with_snapshot(
        Some(pool),
        &snapshot,
        IdentifierLoadConfig {
            identifiers: vec![TypedIdentifier::new("TICKER", identifier.clone())],
            as_of_date: date,
            preferred_source: None,
            trigger: "morpheus".to_string(),
            dry_run: false,
            create_missing_assets: false,
            default_currency: DEFAULT_ASSET_CURRENCY.to_string(),
        },
        &LoadRunContext {
            data_domain: DataDomain::MarketData,
            as_of_date: Some(date),
            range_group_id: None,
            range_from: None,
            range_to: None,
            range_concurrency: None,
            owner_id: owner_id.to_string(),
        },
    )
    .await
    .map_err(|error| MorpheusError::tool(ErrorCode::ToolFailed, format!("market load: {error}")))?;
    let summary = format!(
        "Loaded {} row(s) for {identifier} on {date} (status {}).",
        report.loaded,
        report.status.as_str()
    );
    Ok(ToolOutcome {
        summary,
        data: json!({
            "identifier": identifier,
            "date": date.to_string(),
            "status": report.status.as_str(),
            "loaded": report.loaded,
            "no_op": report.no_op,
            "not_resolved": report.not_resolved,
            "no_data_for_date": report.no_data_for_date,
        }),
        truncated: false,
    })
}

async fn data_load_history(
    state: &AppState,
    pool: &sqlx::PgPool,
    owner_id: &str,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(10)
        .clamp(1, 50) as i64;
    let filter = HistoryFilter {
        from: date_argument(arguments, "from")?,
        to: date_argument(arguments, "to")?,
        domain: string_argument(arguments, "domain"),
        source: string_argument(arguments, "source"),
        status: string_argument(arguments, "status"),
        entry_type: string_argument(arguments, "entry_type"),
        owner_id: Some(owner_id.to_string()),
        limit,
        offset: 0,
    };
    let page = list_history(pool, &filter, state.config.data_load_stale_after_seconds)
        .await
        .map_err(|error| {
            MorpheusError::tool(ErrorCode::ToolFailed, format!("load history: {error}"))
        })?;
    let items: Vec<Value> = page
        .entries
        .iter()
        .map(|entry| {
            json!({
                "entry_id": entry.entry_id,
                "entry_type": entry.entry_type,
                "status": entry.status,
                "started_at": entry.started_at,
                "ended_at": entry.ended_at,
                "duration_ms": entry.duration_ms,
                "domain": entry.data_domain,
                "requested_source": entry.requested_source,
                "answering_sources": entry.answering_sources,
                "identifiers_attempted": entry.identifiers_attempted,
                "loaded": entry.loaded,
                "no_op": entry.no_op,
                "not_resolved": entry.not_resolved,
                "no_data_for_date": entry.no_data_for_date,
                "rejected": entry.rejected,
                "source_unavailable": entry.source_unavailable,
                "rate_limited": entry.rate_limited,
                "storage_failure": entry.storage_failure,
                "date_from": entry.date_from.map(|value| value.to_string()),
                "date_to": entry.date_to.map(|value| value.to_string()),
                "stale": entry.stale,
            })
        })
        .collect();
    let truncated = page.total > items.len() as i64;
    let summary = if page.total == 0 {
        "No load runs match that filter.".to_string()
    } else {
        format!("Found {} of {} load runs.", items.len(), page.total)
    };
    Ok(ToolOutcome {
        summary,
        data: json!({ "items": items, "total": page.total, "truncated": truncated }),
        truncated,
    })
}

fn string_argument(arguments: &Value, key: &str) -> Option<String> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn date_argument(arguments: &Value, key: &str) -> Result<Option<chrono::NaiveDate>, MorpheusError> {
    let Some(value) = string_argument(arguments, key) else {
        return Ok(None);
    };
    chrono::NaiveDate::parse_from_str(&value, "%Y-%m-%d")
        .map(Some)
        .map_err(|error| {
            MorpheusError::tool(
                ErrorCode::ToolInvalidArguments,
                format!("{key} must be YYYY-MM-DD: {error}"),
            )
        })
}

async fn market_lookup(state: &AppState, arguments: &Value) -> Result<ToolOutcome, MorpheusError> {
    let identifier = arguments
        .get("identifier")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let latest = state
        .market_data
        .get_latest_bar(LatestBarRequest::now(TypedIdentifier::new(
            "TICKER", identifier,
        )))
        .await
        .map_err(|error| {
            MorpheusError::tool(ErrorCode::ToolFailed, format!("market lookup: {error}"))
        })?;
    let summary = format!(
        "{identifier} closed at {} on {}.",
        latest.bar.close, latest.bar.as_of_date
    );
    Ok(ToolOutcome {
        summary,
        data: json!({
            "identifier": identifier,
            "as_of_date": latest.bar.as_of_date.to_string(),
            "close": latest.bar.close.to_string(),
            "source_id": latest.source_id,
        }),
        truncated: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn string_arguments_trim_and_reject_empty_values() {
        let arguments = json!({ "query": "  Apple  ", "empty": "   " });
        assert_eq!(
            string_argument(&arguments, "query"),
            Some("Apple".to_string())
        );
        assert_eq!(string_argument(&arguments, "empty"), None);
        assert_eq!(string_argument(&arguments, "missing"), None);
    }

    #[test]
    fn date_arguments_parse_and_reject_invalid_values() {
        let arguments = json!({ "from": "2024-01-02", "bad": "2024-13-40" });
        assert_eq!(
            date_argument(&arguments, "from").expect("date"),
            Some(chrono::NaiveDate::from_ymd_opt(2024, 1, 2).expect("date"))
        );
        assert!(date_argument(&arguments, "bad").is_err());
        assert_eq!(date_argument(&arguments, "missing").expect("missing"), None);
    }

    #[tokio::test]
    async fn market_lookup_returns_a_latest_bar() {
        use crate::market_data_provider::mock::{MockMarketDataProvider, make_bar};
        use chrono::NaiveDate;
        use obolargus_core::market_data::registry::DataSourceRegistry;
        use std::sync::Arc;

        let provider = MockMarketDataProvider::new("mock", &["TICKER"], 1).with_latest(
            "TICKER",
            "AAPL",
            Ok(make_bar(
                "mock",
                NaiveDate::from_ymd_opt(2024, 1, 2).expect("date"),
                100,
            )),
        );
        let mut state =
            crate::AppState::new(crate::config::AppConfig::default(), None).expect("state builds");
        state.market_data =
            Arc::new(DataSourceRegistry::new(vec![Arc::new(provider)]).expect("registry"));

        let outcome = market_lookup(&state, &json!({ "identifier": "AAPL" }))
            .await
            .expect("lookup");
        assert!(outcome.summary.contains("AAPL"));
        assert_eq!(outcome.data["close"], "100");
    }

    #[tokio::test]
    async fn unknown_tools_fail_clearly() {
        let state =
            crate::AppState::new(crate::config::AppConfig::default(), None).expect("state builds");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://user:pass@127.0.0.1:1/db")
            .expect("lazy pool");
        let error = execute(&state, &pool, "dev-user", "unknown.tool", &json!({}))
            .await
            .expect_err("unknown tool fails");
        assert_eq!(error.code(), ErrorCode::ToolFailed);
        assert!(format!("{error}").contains("not implemented"));
    }

    #[tokio::test]
    async fn market_load_validates_arguments_and_runs_with_a_registry() {
        use crate::market_data_provider::mock::MockMarketDataProvider;
        use obolargus_core::market_data::registry::DataSourceRegistry;
        use std::sync::Arc;

        let Some((pool, _guard)) = obolargus_core::common::tx_pool().await else {
            return;
        };
        let provider = MockMarketDataProvider::new("mock", &["TICKER"], 1);
        let mut state =
            crate::AppState::new(crate::config::AppConfig::default(), None).expect("state builds");
        state.market_data =
            Arc::new(DataSourceRegistry::new(vec![Arc::new(provider)]).expect("registry"));

        assert!(
            market_load(&state, &pool, "dev-user", &json!({}))
                .await
                .is_err()
        );
        assert!(
            market_load(&state, &pool, "dev-user", &json!({ "identifier": "AAPL" }))
                .await
                .is_err()
        );

        let outcome = market_load(
            &state,
            &pool,
            "dev-user",
            &json!({ "identifier": "AAPL", "date": "2024-01-02" }),
        )
        .await
        .expect("load report");
        assert!(!outcome.summary.is_empty());
    }
}
