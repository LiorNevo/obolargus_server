//! Streamable HTTP MCP surface served by `obolargus_server`.
//!
//! The endpoint lives at `/api/mcp` (through the gateway at
//! `/obolargus/api/mcp`) and is mounted outside `api_router()` so the REST
//! OpenAPI inventory stays unchanged. The existing JWT auth middleware wraps
//! it, and each tool call reads the current request's `AuthUser` from the
//! HTTP request parts in the MCP request context.

pub mod audit;
pub mod catalog;
pub mod dispatch;
pub mod error;
pub mod server;
pub mod tools;

use std::sync::Arc;

use axum::Router;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};

use crate::AppState;
use crate::config::AppConfig;

/// Collects allowed MCP Host authorities from configured CORS origins plus
/// loopback names.
fn allowed_hosts(config: &AppConfig) -> Vec<String> {
    let mut hosts = vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ];
    for origin in config.cors_origins() {
        if let Some(authority) = origin.split("://").nth(1) {
            let authority = authority.split('/').next().unwrap_or(authority);
            if !authority.is_empty() {
                hosts.push(authority.to_string());
                if let Some((host, _)) = authority.rsplit_once(':') {
                    hosts.push(host.to_string());
                }
            }
        }
    }
    hosts.sort();
    hosts.dedup();
    hosts
}

/// Builds the MCP endpoint router to merge into the main application router.
pub fn router(state: AppState) -> Router<AppState> {
    let mcp_state = Arc::new(state);
    let config =
        StreamableHttpServerConfig::default().with_allowed_hosts(allowed_hosts(&mcp_state.config));
    let service = StreamableHttpService::new(
        move || Ok(server::ObolargusMcp::new(mcp_state.clone())),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    Router::<AppState>::new().route_service("/api/mcp", service)
}
