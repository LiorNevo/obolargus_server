//! Market-data MCP tools.

use chrono::NaiveDate;
use obolargus_core::market_data::history::{HistoryFilter, list_history};
use obolargus_core::market_data::provider::SourceConnectionState;
use obolargus_core::market_data::types::TickerLookupRequest;
use serde_json::{Value, json};

use crate::market_data_provider::schwab_accounts;
use crate::market_data_provider::schwab_oauth::{PROVIDER_TYPE, SchwabConnectionService};
use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::{Pagination, ToolContext, optional_str, require_str};

pub async fn market_data_sources_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let sources = ctx.state.market_data.enumerate_sources();
    Ok(json!({ "items": error::to_json("market data sources", &sources)? }))
}

pub async fn market_data_history_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let pagination = Pagination::from_args(ctx.args)?;
    let filter = HistoryFilter {
        owner_id: Some(ctx.auth.owner_id.clone()),
        limit: pagination.limit,
        offset: pagination.offset,
        ..HistoryFilter::default()
    };
    let page = list_history(
        pool,
        &filter,
        ctx.state.config.data_load_stale_after_seconds,
    )
    .await
    .map_err(error::market_data)?;
    Ok(json!({
        "items": error::to_json("market history", &page.entries)?,
        "total": page.total,
        "limit": page.limit,
        "offset": page.offset,
    }))
}

pub async fn market_data_lookup(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let query = require_str(ctx.args, "query")?.trim();
    if query.is_empty() {
        return Err(ToolError::invalid("query must be non-empty"));
    }
    if query.chars().count() > 200 {
        return Err(ToolError::invalid("query must be at most 200 characters"));
    }
    let limit = ctx.args.get("limit").and_then(Value::as_u64).unwrap_or(20);
    if !(1..=50).contains(&limit) {
        return Err(ToolError::invalid("limit must be between 1 and 50"));
    }
    let (map, skipped) = ctx
        .state
        .market_data
        .every_source_lookup_ticker_detailed(TickerLookupRequest {
            query: query.to_string(),
        })
        .await;
    let mut hits = Vec::new();
    for (_, outcome) in map {
        match outcome {
            Ok(result) => hits.extend(result.hits),
            Err(error) => {
                tracing::info!(error = %error, "mcp market-data lookup source failed");
            }
        }
    }
    hits.sort_by(|a, b| {
        b.relevance
            .unwrap_or(f64::NEG_INFINITY)
            .total_cmp(&a.relevance.unwrap_or(f64::NEG_INFINITY))
            .then_with(|| a.symbol.cmp(&b.symbol))
    });
    hits.truncate(limit as usize);
    let notices: Vec<Value> = skipped
        .iter()
        .map(|skip| {
            let code = match skip.state {
                SourceConnectionState::NotConnected => "authorization_required",
                SourceConnectionState::ReconnectRequired => "reconnect_required",
                SourceConnectionState::Connected => "authorization_required",
            };
            json!({
                "source_id": skip.source_id,
                "code": code,
                "message": skip.message,
            })
        })
        .collect();
    Ok(json!({
        "items": error::to_json("market lookup", &hits)?,
        "limit": limit,
        "notices": notices,
    }))
}

fn require_provider(ctx: &ToolContext<'_>) -> Result<(), ToolError> {
    let provider = require_str(ctx.args, "provider")?;
    if provider != PROVIDER_TYPE {
        return Err(ToolError::invalid("provider must be charles_schwab"));
    }
    Ok(())
}

fn service<'a>(
    ctx: &'a ToolContext<'_>,
) -> Result<&'a std::sync::Arc<SchwabConnectionService>, ToolError> {
    ctx.state.schwab_connection.as_ref().ok_or_else(|| {
        ToolError::service_unavailable(
            "Charles Schwab credentials are not configured on the MCP service.",
        )
    })
}

fn map_connection_error(
    error: obolargus_core::market_data::error::MarketDataProviderError,
) -> ToolError {
    use obolargus_core::market_data::error::MarketDataProviderError;
    match error {
        MarketDataProviderError::Validation(message)
        | MarketDataProviderError::InvalidInput(message) => ToolError::validation(message),
        MarketDataProviderError::Unauthorized(_)
        | MarketDataProviderError::Transient(_)
        | MarketDataProviderError::RateLimited { .. }
        | MarketDataProviderError::Infrastructure(_) => ToolError::service_unavailable(
            "Charles Schwab connection operation failed; retry or reconnect.",
        ),
        MarketDataProviderError::NotFound(_) | MarketDataProviderError::Unsupported(_) => {
            ToolError::invalid("invalid Charles Schwab connection request")
        }
        _ => ToolError::service_unavailable("Charles Schwab connection operation failed."),
    }
}

/// Start the Charles Schwab OAuth flow for the primary owner.
pub async fn market_data_source_connect_start(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    ctx.require_primary()?;
    require_provider(ctx)?;
    let service = service(ctx)?;
    let start = service
        .start(&ctx.auth.actor_id)
        .map_err(map_connection_error)?;
    error::to_json("connection start", &start)
}

/// Complete the Charles Schwab OAuth flow with the pasted redirect URL.
pub async fn market_data_source_connect_complete(
    ctx: &ToolContext<'_>,
) -> Result<Value, ToolError> {
    ctx.require_primary()?;
    require_provider(ctx)?;
    let redirect_url = require_str(ctx.args, "redirect_url")?;
    if redirect_url.trim().is_empty() {
        return Err(ToolError::invalid("redirect_url must be non-empty"));
    }
    let service = service(ctx)?;
    let status = service
        .complete(&ctx.auth.actor_id, redirect_url)
        .await
        .map_err(map_connection_error)?;
    error::to_json("connection status", &status)
}

/// Disconnect stored Charles Schwab authorization.
pub async fn market_data_source_disconnect(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    ctx.require_primary()?;
    require_provider(ctx)?;
    let service = service(ctx)?;
    let status = service.disconnect().map_err(map_connection_error)?;
    error::to_json("connection status", &status)
}

/// List linked Charles Schwab brokerage accounts with balances and positions.
pub async fn charles_schwab_accounts_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    ctx.require_primary()?;
    let service = service(ctx)?;
    let accounts = schwab_accounts::list_accounts(service)
        .await
        .map_err(map_connection_error)?;
    Ok(json!({ "items": accounts }))
}

/// List Charles Schwab transactions for all linked accounts or one account.
pub async fn charles_schwab_transactions_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    ctx.require_primary()?;
    let account_number = optional_str(ctx.args, "account_number")?;
    if account_number.is_some_and(|value| {
        value.is_empty() || value.len() > 32 || !value.bytes().all(|byte| byte.is_ascii_digit())
    }) {
        return Err(ToolError::invalid(
            "account_number must contain only digits (max 32)",
        ));
    }
    let start = NaiveDate::parse_from_str(require_str(ctx.args, "start_date")?, "%Y-%m-%d")
        .map_err(|_| ToolError::invalid("start_date must be YYYY-MM-DD"))?;
    let end = NaiveDate::parse_from_str(require_str(ctx.args, "end_date")?, "%Y-%m-%d")
        .map_err(|_| ToolError::invalid("end_date must be YYYY-MM-DD"))?;
    if end < start {
        return Err(ToolError::invalid(
            "end_date must be on or after start_date",
        ));
    }
    if (end - start).num_days() > 366 {
        return Err(ToolError::invalid(
            "date range must be 366 days or less for Charles Schwab",
        ));
    }
    let service = service(ctx)?;
    let transactions = schwab_accounts::list_transactions(service, account_number, start, end)
        .await
        .map_err(map_connection_error)?;
    Ok(json!({ "items": transactions }))
}
