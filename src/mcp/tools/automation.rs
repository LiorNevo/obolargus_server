//! Automation flow/run MCP tools.

use obolargus_core::automation::flow::document::FlowDocument;
use obolargus_core::automation::runtime::persistence;
use serde_json::{Value, json};

use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::{
    Pagination, ToolContext, optional_str, optional_string_array, require_str, require_uuid,
};

fn require_enabled(ctx: &ToolContext<'_>) -> Result<(), ToolError> {
    if ctx.state.config.automation_enabled {
        Ok(())
    } else {
        Err(ToolError::service_unavailable("automation is disabled"))
    }
}

pub async fn automation_flow_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    require_enabled(ctx)?;
    let pool = ctx.pool()?;
    let pagination = Pagination::from_args(ctx.args)?;
    let status = optional_str(ctx.args, "status")?;
    let search = optional_str(ctx.args, "search")?;
    if status.is_some_and(|value| value.chars().count() > 50) {
        return Err(ToolError::invalid("status must be at most 50 characters"));
    }
    if search.is_some_and(|value| value.chars().count() > 200) {
        return Err(ToolError::invalid("search must be at most 200 characters"));
    }
    let flows = persistence::list_flows_for_owner(
        pool,
        &ctx.auth.owner_id,
        status,
        search,
        pagination.limit,
        pagination.offset,
    )
    .await
    .map_err(error::automation)?;
    Ok(json!({
        "items": error::to_json("automation flows", &flows)?,
        "total": flows.len(),
        "limit": pagination.limit,
        "offset": pagination.offset,
    }))
}

pub async fn automation_flow_get(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    require_enabled(ctx)?;
    let pool = ctx.pool()?;
    let flow_id = require_uuid(ctx.args, "flow_id")?;
    let (flow, draft) = persistence::get_owned_flow(pool, &ctx.auth.owner_id, flow_id)
        .await
        .map_err(error::automation)?;
    Ok(json!({
        "flow": error::to_json("automation flow", &flow)?,
        "draft": error::to_json("automation draft", &draft)?,
    }))
}

pub async fn automation_run_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    require_enabled(ctx)?;
    let pool = ctx.pool()?;
    let pagination = Pagination::from_args(ctx.args)?;
    let runs = persistence::list_runs_for_owner(
        pool,
        &ctx.auth.owner_id,
        None,
        None,
        None,
        pagination.limit,
        pagination.offset,
    )
    .await
    .map_err(error::automation)?;
    Ok(json!({
        "items": error::to_json("automation runs", &runs)?,
        "total": runs.len(),
        "limit": pagination.limit,
        "offset": pagination.offset,
    }))
}

pub async fn automation_flow_create(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    require_enabled(ctx)?;
    let pool = ctx.pool()?;
    let name = require_str(ctx.args, "name")?.trim();
    if name.is_empty() || name.chars().count() > 200 {
        return Err(ToolError::validation(
            "flow.name_empty: name must be 1-200 characters",
        ));
    }
    let description = optional_str(ctx.args, "description")?.unwrap_or("");
    if description.chars().count() > 4_000 {
        return Err(ToolError::validation("flow.description_too_long"));
    }
    let tags = optional_string_array(ctx.args, "tags")?;
    if tags.iter().any(|tag| tag.chars().count() > 50) {
        return Err(ToolError::validation("flow.tag_too_long"));
    }
    let flow_json = serde_json::to_value(FlowDocument::empty(name)).map_err(|error| {
        tracing::error!(error = %error, "mcp automation flow encode failed");
        ToolError::service_unavailable("the automation flow could not be prepared")
    })?;
    let flow = persistence::create_flow(
        pool,
        &ctx.auth.owner_id,
        name,
        description,
        &tags,
        &flow_json,
    )
    .await
    .map_err(error::automation)?;
    error::to_json("automation flow", &flow)
}
