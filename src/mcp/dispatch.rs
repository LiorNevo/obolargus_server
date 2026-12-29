//! MCP tool validation, authorization, audit, and dispatch.

use std::sync::Arc;

use rmcp::RoleServer;
use rmcp::model::{CallToolRequestParams, CallToolResult};
use rmcp::service::RequestContext;
use serde_json::{Map, Value};

use crate::auth::AuthUser;
use crate::mcp::catalog::{self, Scope, ToolSpec};
use crate::mcp::error::{self, ToolError};
use crate::mcp::state::McpState;
use crate::mcp::tools::{
    ToolContext, automation, bx_wealth, documents, domain, imports, market_data,
    portfolio_allocations, temporal,
};

/// Validates arguments against a tool's closed JSON schema.
pub fn validate_arguments(spec: &ToolSpec, args: &Map<String, Value>) -> Result<(), ToolError> {
    let validator = jsonschema::validator_for(&spec.input_schema).map_err(|error| {
        tracing::error!(error = %error, tool = spec.name, "mcp tool schema invalid");
        ToolError::service_unavailable("the tool schema is unavailable")
    })?;
    let value = Value::Object(args.clone());
    if validator.is_valid(&value) {
        return Ok(());
    }
    let message = validator
        .iter_errors(&value)
        .next()
        .map(|error| error.to_string())
        .unwrap_or_else(|| "arguments do not match the schema".to_string());
    Err(ToolError::invalid(message))
}

/// Extracts the authenticated actor from the current HTTP request extensions.
pub fn request_auth(context: &RequestContext<RoleServer>) -> Option<AuthUser> {
    if let Some(auth) = context.extensions.get::<AuthUser>() {
        return Some(auth.clone());
    }
    context
        .extensions
        .get::<axum::http::request::Parts>()
        .and_then(|parts| parts.extensions.get::<AuthUser>())
        .cloned()
}

fn check_scope(state: &McpState, auth: &AuthUser, spec: &ToolSpec) -> Result<(), ToolError> {
    match spec.scope {
        Scope::Authenticated | Scope::Owner => Ok(()),
        Scope::PrimaryOwner if state.auth.is_primary_owner(auth) => Ok(()),
        Scope::PrimaryOwner => Err(ToolError::forbidden("primary owner required")),
    }
}

async fn execute_handler(spec: &ToolSpec, ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    match spec.name {
        // Read tools.
        "data_dictionary_schema_get" => domain::data_dictionary_schema_get(ctx).await,
        "data_dictionary_fact_types_list" => domain::data_dictionary_fact_types_list(ctx).await,
        "asset_search" => domain::asset_search(ctx).await,
        "asset_get" => domain::asset_get(ctx).await,
        "portfolio_get" => domain::portfolio_get(ctx).await,
        "position_list" => domain::position_list(ctx).await,
        "portfolio_events_list" => domain::portfolio_events_list(ctx).await,
        "issuer_list" => domain::issuer_list(ctx).await,
        "rule_list" => domain::rule_list(ctx).await,
        "market_data_sources_list" => market_data::market_data_sources_list(ctx).await,
        "market_data_history_list" => market_data::market_data_history_list(ctx).await,
        "market_data_lookup" => market_data::market_data_lookup(ctx).await,
        "market_data_source_connect_start" => {
            market_data::market_data_source_connect_start(ctx).await
        }
        "market_data_source_connect_complete" => {
            market_data::market_data_source_connect_complete(ctx).await
        }
        "market_data_source_disconnect" => market_data::market_data_source_disconnect(ctx).await,
        "charles_schwab_accounts_list" => market_data::charles_schwab_accounts_list(ctx).await,
        "charles_schwab_transactions_list" => {
            market_data::charles_schwab_transactions_list(ctx).await
        }
        "temporal_fact_get" => temporal::temporal_fact_get(ctx).await,
        "temporal_fact_history" => temporal::temporal_fact_history(ctx).await,
        "documents_search" => documents::documents_search(ctx).await,
        "imports_session_list" => imports::imports_session_list(ctx).await,
        "imports_session_preview" => imports::imports_session_preview(ctx).await,
        "bx_wealth_portfolio_hierarchy" => bx_wealth::bx_wealth_portfolio_hierarchy(ctx).await,
        "bx_wealth_portfolio_detail" => bx_wealth::bx_wealth_portfolio_detail(ctx).await,
        "portfolio_allocation_targets_list" => {
            portfolio_allocations::portfolio_allocation_targets_list(ctx).await
        }
        "automation_flow_list" => automation::automation_flow_list(ctx).await,
        "automation_flow_get" => automation::automation_flow_get(ctx).await,
        "automation_run_list" => automation::automation_run_list(ctx).await,
        // Write tools.
        "portfolio_transfer_create" => domain::portfolio_transfer_create(ctx).await,
        "temporal_fact_append" => temporal::temporal_fact_append(ctx).await,
        "temporal_fact_retract" => temporal::temporal_fact_retract(ctx).await,
        "imports_session_commit" => imports::imports_session_commit(ctx).await,
        "imports_session_discard" => imports::imports_session_discard(ctx).await,
        "automation_flow_create" => automation::automation_flow_create(ctx).await,
        other => Err(ToolError::unknown_tool(other)),
    }
}

/// Handles one `tools/call` request end to end.
pub async fn call_tool(
    state: &Arc<McpState>,
    request: CallToolRequestParams,
    context: &RequestContext<RoleServer>,
) -> CallToolResult {
    let tool_name = request.name.to_string();
    let Some(auth) = request_auth(context) else {
        return error::error_result(&ToolError::forbidden("authentication required"));
    };
    let Some(pool) = state.pool.as_ref() else {
        return error::error_result(&ToolError::audit_unavailable());
    };
    let started = match crate::mcp::audit::start(pool, &auth, &tool_name).await {
        Ok(started) => started,
        Err(error) => {
            audit_failure(None, &tool_name);
            return error::error_result(&error);
        }
    };
    let (audit_id, instant) = started;

    let Some(spec) = catalog::get(&tool_name) else {
        let error = ToolError::unknown_tool(&tool_name);
        crate::mcp::audit::finish_error(pool, audit_id, &tool_name, &error, instant).await;
        return error::error_result(&error);
    };
    let args = request.arguments.unwrap_or_default();
    if let Err(error) = validate_arguments(spec, &args) {
        crate::mcp::audit::finish_error(pool, audit_id, &tool_name, &error, instant).await;
        return error::error_result(&error);
    }
    if let Err(error) = check_scope(state, &auth, spec) {
        crate::mcp::audit::finish_error(pool, audit_id, &tool_name, &error, instant).await;
        return error::error_result(&error);
    }

    let ctx = ToolContext {
        state: state.as_ref(),
        auth: &auth,
        args: &args,
    };
    match execute_handler(spec, &ctx).await {
        Ok(value) => {
            crate::mcp::audit::finish_success(pool, audit_id, &tool_name, instant).await;
            error::success_result(value)
        }
        Err(error) => {
            crate::mcp::audit::finish_error(pool, audit_id, &tool_name, &error, instant).await;
            error::error_result(&error)
        }
    }
}

fn audit_failure(audit_id: Option<uuid::Uuid>, tool_name: &str) {
    tracing::error!(
        ?audit_id,
        tool_name,
        "mcp tool call rejected before execution"
    );
}
