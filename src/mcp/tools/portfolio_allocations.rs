//! Portfolio-allocation MCP tools.

use serde_json::{Value, json};

use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::ToolContext;

pub async fn portfolio_allocation_targets_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let targets = obolargus_core::portfolio_allocations::list_targets(pool, &ctx.auth.owner_id)
        .await
        .map_err(error::imports)?;
    Ok(json!({ "items": error::to_json("allocation targets", &targets)? }))
}
