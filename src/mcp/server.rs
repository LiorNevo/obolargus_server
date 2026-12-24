//! `rmcp` server handler backed by the Obolargus catalog and dispatcher.

use std::sync::Arc;

use rmcp::model::{
    CallToolRequestParams, CallToolResponse, Implementation, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData as McpError, RoleServer, ServerHandler};

use crate::mcp::state::McpState;
use crate::mcp::{catalog, dispatch};

/// MCP server implementation bound to one application state.
#[derive(Clone)]
pub struct ObolargusMcp {
    state: Arc<McpState>,
}

impl ObolargusMcp {
    /// Builds a handler bound to `state`.
    pub fn new(state: Arc<McpState>) -> Self {
        Self { state }
    }
}

impl ServerHandler for ObolargusMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("obolargus", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "Obolargus core domain tools. Call tools/list to discover the catalog.",
            )
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(catalog::mcp_tools()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        Ok(dispatch::call_tool(&self.state, request, &context)
            .await
            .into())
    }
}
