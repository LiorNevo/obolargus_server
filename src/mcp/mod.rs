//! Standalone, authorized Obolargus MCP service (spec 046 + spec 048).
//!
//! This module owns the MCP process surface extracted from the REST API:
//! the single-source tool catalog, dispatch, durable audit, and the
//! Streamable HTTP transport at `/api/mcp`, plus the mandatory local-token
//! authorization middleware, health/status endpoints, and the development
//! supervisor that hot-reloads the service on source changes.
//!
//! It is served by the dedicated `obolargus-mcp` binary (not the REST
//! server binary), reuses this crate's shared infrastructure (`AppConfig`,
//! `auth`, market-data registry construction), and keeps its own lifecycle,
//! so it stays available while the API server or gateway is down. The
//! `obolargus-mcp-supervisor` binary provides watch/build/swap hot reload.

pub mod audit;
pub mod auth;
pub mod catalog;
pub mod config;
pub mod dispatch;
pub mod error;
pub mod server;
pub mod service;
pub mod state;
pub mod supervisor;
pub mod tools;

pub use state::McpState;
