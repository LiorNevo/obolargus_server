//! Unified portfolio tree MCP tools (legacy BX Wealth tool names).

use chrono::Utc;
use obolargus_core::portfolio_tree::{
    PortfolioTreeError, ensure_portfolio_tree, parse_known, parse_valid, resolve_portfolio_at,
    resolve_tree_at,
};
use serde_json::Value;
use uuid::Uuid;

use crate::bx_wealth::owner::is_primary_owner;
use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::{ToolContext, optional_str, require_uuid};

fn map_tree_error(error: PortfolioTreeError) -> ToolError {
    match error {
        PortfolioTreeError::Validation(message) => ToolError::validation(message),
        PortfolioTreeError::NotFound(_) => ToolError::not_found("portfolio not found"),
        PortfolioTreeError::Forbidden(_) => ToolError::forbidden("portfolio access denied"),
        PortfolioTreeError::Conflict(message) => ToolError::conflict(message),
        PortfolioTreeError::Temporal(temporal) => error::temporal(temporal),
        PortfolioTreeError::Database(database) => error::database("portfolio tree", database),
    }
}

async fn ensure_tree(ctx: &ToolContext<'_>, pool: &sqlx::PgPool) -> Result<(), ToolError> {
    let owner = ctx.auth.owner_id.as_str();
    let adopt = is_primary_owner(ctx.state, ctx.auth);
    ensure_portfolio_tree(pool, owner, adopt, Utc::now())
        .await
        .map(|_| ())
        .map_err(map_tree_error)
}

/// Read the unified three-root portfolio tree at a date.
pub async fn bx_wealth_portfolio_hierarchy(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let valid_at = parse_valid(optional_str(ctx.args, "as_of")?).map_err(error::temporal)?;
    let known_at = parse_known(optional_str(ctx.args, "known_as_of")?).map_err(error::temporal)?;
    ensure_tree(ctx, pool).await?;
    let response = resolve_tree_at(pool, &ctx.auth.owner_id, valid_at, known_at)
        .await
        .map_err(map_tree_error)?;
    error::to_json("portfolio tree", &response)
}

/// Read one portfolio node, its descendant subtree, and BX activity.
pub async fn bx_wealth_portfolio_detail(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let portfolio_id: Uuid = require_uuid(ctx.args, "portfolio_id")?;
    let valid_at = parse_valid(optional_str(ctx.args, "as_of")?).map_err(error::temporal)?;
    let known_at = parse_known(optional_str(ctx.args, "known_as_of")?).map_err(error::temporal)?;
    ensure_tree(ctx, pool).await?;
    let response = resolve_portfolio_at(pool, &ctx.auth.owner_id, portfolio_id, valid_at, known_at)
        .await
        .map_err(map_tree_error)?;
    error::to_json("portfolio detail", &response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_tree_error_covers_core_variants() {
        assert_eq!(
            map_tree_error(PortfolioTreeError::Validation("bad".to_string())).code,
            "validation_error"
        );
        assert_eq!(
            map_tree_error(PortfolioTreeError::NotFound("missing".to_string())).code,
            "not_found"
        );
        assert_eq!(
            map_tree_error(PortfolioTreeError::Forbidden("denied".to_string())).code,
            "forbidden"
        );
        assert_eq!(
            map_tree_error(PortfolioTreeError::Conflict("busy".to_string())).code,
            "conflict"
        );
        assert_eq!(
            map_tree_error(PortfolioTreeError::Temporal(
                obolargus_core::temporal::TemporalError::InvalidTime {
                    detail: "bad date".to_string(),
                },
            ))
            .code,
            "invalid_arguments"
        );
        assert_eq!(
            map_tree_error(PortfolioTreeError::Database(sqlx::Error::RowNotFound)).code,
            "service_unavailable"
        );
    }
}
