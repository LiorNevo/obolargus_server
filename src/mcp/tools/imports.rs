//! Import-session MCP tools.

use obolargus_core::imports::commit::{commit_session, discard_session};
use obolargus_core::imports::review::preview;
use obolargus_core::imports::session::{get_session, list_sessions};
use serde_json::{Value, json};

use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::{Pagination, ToolContext, require_uuid};

pub async fn imports_session_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let pagination = Pagination::from_args(ctx.args)?;
    let sessions = list_sessions(
        pool,
        &ctx.auth.owner_id,
        pagination.limit,
        pagination.offset,
    )
    .await
    .map_err(error::imports)?;
    Ok(json!({
        "items": error::to_json("import sessions", &sessions)?,
        "total": sessions.len(),
        "limit": pagination.limit,
        "offset": pagination.offset,
    }))
}

pub async fn imports_session_preview(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let session_id = require_uuid(ctx.args, "session_id")?;
    let preview = preview(pool, &ctx.auth.owner_id, session_id)
        .await
        .map_err(error::imports)?;
    error::to_json("import preview", &preview)
}

pub async fn imports_session_commit(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let session_id = require_uuid(ctx.args, "session_id")?;
    let session = get_session(pool, &ctx.auth.owner_id, session_id)
        .await
        .map_err(error::imports)?;
    if session.status == "complete" {
        return Ok(json!({
            "session_id": session_id,
            "status": "complete",
            "already_committed": true,
        }));
    }
    let report = commit_session(pool, &ctx.auth.owner_id, session_id)
        .await
        .map_err(error::imports)?;
    error::to_json("import commit", &report)
}

pub async fn imports_session_discard(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let session_id = require_uuid(ctx.args, "session_id")?;
    let session = get_session(pool, &ctx.auth.owner_id, session_id)
        .await
        .map_err(error::imports)?;
    if session.status == "discarded" {
        return Ok(json!({
            "session_id": session_id,
            "status": "discarded",
            "already_discarded": true,
        }));
    }
    discard_session(pool, &ctx.auth.owner_id, session_id)
        .await
        .map_err(error::imports)?;
    Ok(json!({
        "session_id": session_id,
        "status": "discarded",
        "already_discarded": false,
    }))
}
