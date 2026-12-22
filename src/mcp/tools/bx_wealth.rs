//! BX Wealth portfolio MCP tools.

use serde_json::Value;
use uuid::Uuid;

use crate::bx_wealth::owner::final_owner_id;
use crate::bx_wealth::portfolios::{
    PortfolioReadError, detail_json, hierarchy_json, parse_known, parse_valid,
};
use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::{ToolContext, optional_str, require_uuid};

fn map_read_error(error: PortfolioReadError) -> ToolError {
    match error {
        PortfolioReadError::Temporal(temporal_error) => error::temporal(temporal_error),
        PortfolioReadError::Database(database_error) => {
            error::database("bx wealth portfolios", database_error)
        }
        PortfolioReadError::EmptyHierarchy => ToolError::not_found("portfolio hierarchy is empty"),
        PortfolioReadError::PortfolioNotFound => ToolError::not_found("portfolio not found"),
    }
}

pub async fn bx_wealth_portfolio_hierarchy(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    ctx.require_primary()?;
    let pool = ctx.pool()?;
    let valid_at = parse_valid(optional_str(ctx.args, "as_of")?).map_err(error::temporal)?;
    let known_at = parse_known(optional_str(ctx.args, "known_as_of")?).map_err(error::temporal)?;
    let owner = final_owner_id(ctx.state, ctx.auth);
    hierarchy_json(pool, &owner, &ctx.auth.owner_id, valid_at, known_at)
        .await
        .map_err(map_read_error)
}

pub async fn bx_wealth_portfolio_detail(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    ctx.require_primary()?;
    let pool = ctx.pool()?;
    let portfolio_id: Uuid = require_uuid(ctx.args, "portfolio_id")?;
    let valid_at = parse_valid(optional_str(ctx.args, "as_of")?).map_err(error::temporal)?;
    let known_at = parse_known(optional_str(ctx.args, "known_as_of")?).map_err(error::temporal)?;
    let owner = final_owner_id(ctx.state, ctx.auth);
    detail_json(
        pool,
        &owner,
        &ctx.auth.owner_id,
        portfolio_id,
        valid_at,
        known_at,
    )
    .await
    .map_err(map_read_error)
}
