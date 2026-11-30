//! Morpheus agent runtime: provider, durable turn engine, queue, recovery.

/// Context compaction orchestration.
pub mod compaction;
/// Durable turn executor.
pub mod engine;
/// OmniRoute provider client.
pub mod provider;
/// Startup and periodic cleanup.
pub mod recovery;
/// Per-conversation queue dispatch.
pub mod scheduler;
/// Shared runtime state.
pub mod state;
/// OpenAI-compatible SSE parser.
pub mod stream;
/// Presentation-only surface tools.
pub mod surfaces;
/// Tool execution adapters.
pub mod tools;
