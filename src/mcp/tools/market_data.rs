//! Market-data MCP tools.

use obolargus_core::market_data::history::{HistoryFilter, list_history};
use obolargus_core::market_data::types::TickerLookupRequest;
use serde_json::{Value, json};

use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::{Pagination, ToolContext, require_str};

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
    let map = ctx
        .state
        .market_data
        .every_source_lookup_ticker(TickerLookupRequest {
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
    Ok(json!({
        "items": error::to_json("market lookup", &hits)?,
        "limit": limit,
    }))
}
