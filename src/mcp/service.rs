//! HTTP surface of the standalone MCP service.
//!
//! Serves the unchanged spec-046 Streamable HTTP MCP endpoint at `/api/mcp`
//! directly on the loopback listener, plus unauthenticated `/health` and
//! authenticated `/status` for operational visibility
//! (`specs/048-extract-mcp-service/contracts/mcp-service-http.md`). Every
//! request except `/health` passes through the mandatory authorization
//! middleware in [`crate::mcp::auth`].

use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::Method;
use axum::routing::get;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use serde::Serialize;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::trace::TraceLayer;

use crate::config::AppConfig;

use crate::mcp::auth::require_authorization;
use crate::mcp::server::ObolargusMcp;
use crate::mcp::state::McpState;

/// Environment variable carrying the supervisor-assigned build identifier
/// reported by `/health` and `/status` (`data-model.md`
/// `MCP Service Instance.build_id`).
pub const BUILD_ID_ENV: &str = "OBOLARGUS_MCP_BUILD_ID";

/// The active build identifier (`dev` outside the supervisor).
pub fn build_id() -> String {
    std::env::var(BUILD_ID_ENV).unwrap_or_else(|_| "dev".to_string())
}

/// Collects allowed MCP Host authorities from configured CORS origins plus
/// loopback names (unchanged from the embedded server implementation).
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

/// Readiness payload for `GET /health` (`data-model.md`
/// `MCP Service Instance` fields; no secrets).
#[derive(Debug, Serialize)]
pub struct HealthStatus {
    /// Always `ready` while the listener is serving.
    pub status: &'static str,
    /// Package version of the running service.
    pub version: &'static str,
    /// Supervisor-assigned build identifier.
    pub build_id: String,
    /// Process id of the service.
    pub pid: u32,
    /// Database readiness (`ready` | `unavailable` | `unknown`).
    pub database: &'static str,
}

/// `GET /health`: unauthenticated loopback readiness/version probe.
pub async fn health(State(state): State<Arc<McpState>>) -> Json<HealthStatus> {
    Json(HealthStatus {
        status: "ready",
        version: env!("CARGO_PKG_VERSION"),
        build_id: build_id(),
        pid: std::process::id(),
        database: state.database_label().await,
    })
}

/// Authenticated `GET /status` payload: the service's non-secret view of
/// active version, readiness, and database state.
#[derive(Debug, Serialize)]
pub struct ServiceStatus {
    /// Service status (`ready` while serving).
    pub status: &'static str,
    /// Package version.
    pub version: &'static str,
    /// Active build identifier.
    pub build_id: String,
    /// Process id.
    pub pid: u32,
    /// Database readiness label.
    pub database: &'static str,
    /// Configured loopback listener address.
    pub listener: String,
    /// Whether the local token credential is configured (value never exposed).
    pub local_token_configured: bool,
}

/// `GET /status`: requires the same authorization as `/api/mcp`.
pub async fn status(State(state): State<Arc<McpState>>) -> Json<ServiceStatus> {
    Json(ServiceStatus {
        status: "ready",
        version: env!("CARGO_PKG_VERSION"),
        build_id: build_id(),
        pid: std::process::id(),
        database: state.database_label().await,
        listener: format!("{}:{}", state.mcp.host, state.mcp.port),
        local_token_configured: state.mcp.local_token.chars().count() >= 32,
    })
}

/// Builds the standalone MCP router: `/api/mcp` (spec 046 contract) plus
/// `/health` and `/status`, all behind mandatory authorization except
/// `/health`.
pub fn router(state: Arc<McpState>) -> Router {
    let mcp_state = Arc::clone(&state);
    let config =
        StreamableHttpServerConfig::default().with_allowed_hosts(allowed_hosts(&state.config));
    let service = StreamableHttpService::new(
        move || Ok(ObolargusMcp::new(mcp_state.clone())),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    let origins: Vec<axum::http::HeaderValue> = state
        .config
        .cors_origins()
        .into_iter()
        .filter_map(|origin| axum::http::HeaderValue::try_from(origin).ok())
        .collect();
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(origins))
        .allow_methods([Method::GET, Method::POST, Method::DELETE, Method::OPTIONS])
        .allow_headers([
            axum::http::header::AUTHORIZATION,
            axum::http::header::CONTENT_TYPE,
            axum::http::header::ACCEPT,
            axum::http::HeaderName::from_static("mcp-protocol-version"),
            axum::http::HeaderName::from_static("mcp-session-id"),
            axum::http::HeaderName::from_static("last-event-id"),
        ]);

    Router::<Arc<McpState>>::new()
        .route("/health", get(health))
        .route("/status", get(status))
        .route_service("/api/mcp", service)
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_authorization,
        ))
        .layer(TraceLayer::new_for_http())
        .layer(cors)
        .with_state(state)
}
