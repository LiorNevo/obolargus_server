//! Morpheus agent runtime: provider, durable turn engine, queue, recovery.

/// Context compaction orchestration.
pub mod compaction;
/// Durable turn executor.
pub mod engine;

/// HTTP client for the `mcp.call` Morpheus tool.
pub mod mcp_client;

/// Startup and periodic cleanup.
pub mod recovery;
/// Rig failure classification.
pub mod rig_errors;
/// Rig stream adapter.
pub mod rig_stream;
/// Rig-backed agent runtime.
pub mod runtime;
/// Per-conversation queue dispatch.
pub mod scheduler;
/// Shared runtime state.
pub mod state;

/// Presentation-only surface tools.
pub mod surfaces;
/// Tool execution adapters.
pub mod tools;
