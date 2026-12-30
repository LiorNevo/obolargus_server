//! `rmcp` server handler backed by the Obolargus catalog and dispatcher.

use std::sync::Arc;

use obolargus_core::morpheus::context::system_prompt;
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
    // MCP `initialize` instructions expose the same safety preamble and
    // MORPHEUS_SYSTEM_PROMPT injected into Morpheus provider calls.
    fn get_info(&self) -> ServerConfig {
        let instructions = system_prompt(&self.state.config.morpheus_system_prompt);
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("obolargus", env!("CARGO_PKG_VERSION")))
            .with_instructions(instructions)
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

#[cfg(test)]
mod tests {
    use super::*;

    use obolargus_core::morpheus::context::SAFETY_PREAMBLE;

    use crate::auth::AuthState;
    use crate::config::AppConfig;
    use crate::mcp::config::McpConfig;

    fn instructions_with(prompt: &str) -> String {
        let config = AppConfig {
            morpheus_system_prompt: prompt.to_string(),
            ..AppConfig::default()
        };
        let state = McpState::for_tests(
            config,
            McpConfig::default(),
            None,
            Arc::new(AuthState::dev()),
        );
        ServerHandler::get_info(&ObolargusMcp::new(state))
            .instructions
            .expect("instructions")
    }

    #[test]
    fn initialize_instructions_use_shared_morpheus_prompt() {
        assert_eq!(instructions_with(""), SAFETY_PREAMBLE);
        let custom = instructions_with("Prefer structured answers.");
        assert!(custom.starts_with(SAFETY_PREAMBLE));
        assert!(custom.ends_with("Prefer structured answers."));
    }
}
