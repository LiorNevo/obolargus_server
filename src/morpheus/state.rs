//! Shared Morpheus runtime state.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use obolargus_core::morpheus::error::MorpheusError;
use obolargus_core::morpheus::surfaces::{SurfaceCatalog, SurfaceLimits};
use obolargus_core::morpheus::tools::ToolCatalog;

use crate::auth::rate_limit::RateLimiter;
use crate::config::AppConfig;
use crate::morpheus::runtime::RigRuntime;

/// Cached provider availability.
#[derive(Debug, Clone)]
pub struct HealthSnapshot {
    /// Whether the last probe succeeded.
    pub available: bool,
    /// Probe instant.
    pub checked_at: DateTime<Utc>,
    /// User-safe failure code/message.
    pub last_error: Option<(String, String)>,
}

/// Shared state for the agent runtime.
pub struct MorpheusState {
    /// Active tool catalog.
    pub catalog: Arc<ToolCatalog>,
    /// Active surface catalog.
    pub surfaces: Arc<SurfaceCatalog>,
    /// Global generation slots.
    pub semaphore: Arc<Semaphore>,
    /// Per-turn cancellation handles.
    cancellations: Arc<Mutex<HashMap<Uuid, CancellationToken>>>,
    /// Per-compaction cancellation handles.
    compaction_cancellations: Arc<Mutex<HashMap<Uuid, CancellationToken>>>,
    /// Last completed automatic/overflow compaction per conversation.
    recent_compactions: Arc<Mutex<HashMap<Uuid, std::time::Instant>>>,
    /// Concurrent SSE viewers.
    pub sse_streams: AtomicU32,
    /// Cached provider health.
    pub health: Mutex<Option<HealthSnapshot>>,
    /// Rig-backed agent runtime.
    pub provider: RigRuntime,
    /// Per-actor message send limiter.
    pub send_limiter: RateLimiter,
    /// Endpoint of the standalone MCP service used by the `mcp.call` tool.
    pub mcp_url: String,
}

/// Default MCP service endpoint used when `MCP_URL` is not set.
pub const DEFAULT_MCP_URL: &str = "http://127.0.0.1:8090/api/mcp";

impl MorpheusState {
    /// Builds the state from configuration.
    pub fn new(config: &AppConfig) -> Result<Self, MorpheusError> {
        let mcp_url = std::env::var("MCP_URL")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| DEFAULT_MCP_URL.to_string());
        Self::new_with_mcp_url(config, mcp_url)
    }

    /// Builds the state with an explicit MCP service endpoint (tests and
    /// non-default local ports).
    pub fn new_with_mcp_url(
        config: &AppConfig,
        mcp_url: impl Into<String>,
    ) -> Result<Self, MorpheusError> {
        let catalog = build_catalog(&config.morpheus_tool_catalog)?;
        let surfaces = SurfaceCatalog::load(
            &config.morpheus_surface_excluded,
            &config.morpheus_surface_adapters,
            SurfaceLimits {
                max_per_turn: config.morpheus_surface_max_per_turn,
                max_components: config.morpheus_surface_max_components,
                max_depth: config.morpheus_surface_max_depth,
                max_data_bytes: config.morpheus_surface_max_data_bytes,
                max_text_chars: config.morpheus_surface_max_text_chars,
                max_actions: config.morpheus_surface_max_actions,
                max_action_bytes: config.morpheus_surface_action_max_bytes,
                max_heavy: config.morpheus_surface_max_heavy,
            },
        )?;
        Ok(Self {
            catalog: Arc::new(catalog),
            surfaces: Arc::new(surfaces),
            semaphore: Arc::new(Semaphore::new(
                config.morpheus_max_concurrent_turns.max(1) as usize
            )),
            cancellations: Arc::new(Mutex::new(HashMap::new())),
            compaction_cancellations: Arc::new(Mutex::new(HashMap::new())),
            recent_compactions: Arc::new(Mutex::new(HashMap::new())),
            sse_streams: AtomicU32::new(0),
            health: Mutex::new(None),
            send_limiter: RateLimiter::new(
                config.morpheus_send_rate_limit_per_minute,
                Duration::from_secs(60),
            ),
            provider: RigRuntime::new(config)?,
            mcp_url: mcp_url.into(),
        })
    }

    /// Registers a cancellation handle for a turn.
    pub fn register_cancellation(&self, turn_id: Uuid) -> CancellationToken {
        let token = CancellationToken::new();
        if let Ok(mut map) = self.cancellations.lock() {
            map.insert(turn_id, token.clone());
        }
        token
    }

    /// Cancels a turn if it is live.
    pub fn cancel(&self, turn_id: Uuid) {
        if let Ok(map) = self.cancellations.lock()
            && let Some(token) = map.get(&turn_id)
        {
            token.cancel();
        }
    }

    /// Removes a finished turn's cancellation handle.
    pub fn remove_cancellation(&self, turn_id: Uuid) {
        if let Ok(mut map) = self.cancellations.lock() {
            map.remove(&turn_id);
        }
    }

    /// Registers a cancellation handle for a manual compaction.
    pub fn register_compaction(&self, compaction_id: Uuid) -> CancellationToken {
        if let Ok(map) = self.compaction_cancellations.lock()
            && let Some(token) = map.get(&compaction_id)
        {
            return token.clone();
        }
        let token = CancellationToken::new();
        if let Ok(mut map) = self.compaction_cancellations.lock() {
            map.insert(compaction_id, token.clone());
        }
        token
    }

    /// Cancels a manual compaction if it is live.
    pub fn cancel_compaction(&self, compaction_id: Uuid) {
        if let Ok(map) = self.compaction_cancellations.lock()
            && let Some(token) = map.get(&compaction_id)
        {
            token.cancel();
        }
    }

    /// Marks a compaction as recently completed for this conversation.
    pub fn mark_recent_compaction(&self, conversation_id: Uuid) {
        if let Ok(mut map) = self.recent_compactions.lock() {
            map.insert(conversation_id, std::time::Instant::now());
        }
    }

    /// True when an automatic compaction ran recently for this conversation.
    pub fn compacted_recently(&self, conversation_id: Uuid) -> bool {
        self.recent_compactions
            .lock()
            .ok()
            .and_then(|map| map.get(&conversation_id).copied())
            .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(30))
    }

    /// Removes a finished compaction's cancellation handle.
    pub fn remove_compaction(&self, compaction_id: Uuid) {
        if let Ok(mut map) = self.compaction_cancellations.lock() {
            map.remove(&compaction_id);
        }
    }

    /// Reserves an SSE slot.
    pub fn acquire_stream(&self, limit: u32) -> bool {
        let current = self.sse_streams.fetch_add(1, Ordering::SeqCst) + 1;
        if current > limit {
            self.sse_streams.fetch_sub(1, Ordering::SeqCst);
            false
        } else {
            true
        }
    }

    /// Releases an SSE slot.
    pub fn release_stream(&self) {
        self.sse_streams.fetch_sub(1, Ordering::SeqCst);
    }

    /// Records a provider observation.
    pub fn set_health(&self, available: bool, last_error: Option<(String, String)>) {
        if let Ok(mut health) = self.health.lock() {
            *health = Some(HealthSnapshot {
                available,
                checked_at: Utc::now(),
                last_error,
            });
        }
    }
}

fn build_catalog(value: &str) -> Result<ToolCatalog, MorpheusError> {
    if value.trim() == "all" || value.trim().is_empty() {
        return ToolCatalog::new(&[]);
    }
    let ids: Vec<String> = value
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .collect();
    ToolCatalog::new(&ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_builds_all_empty_and_selected() {
        assert_eq!(build_catalog("all").expect("all").specs().len(), 5);
        assert_eq!(build_catalog("  ").expect("empty").specs().len(), 5);
        assert_eq!(
            build_catalog("assets.search,market_data.lookup")
                .expect("selected")
                .specs()
                .len(),
            2
        );
        assert!(build_catalog("nope").is_err());
    }

    #[test]
    fn cancellation_registry_registers_cancels_and_removes() {
        let state = MorpheusState::new(&crate::config::AppConfig::default()).expect("state");
        let turn = Uuid::new_v4();
        let token = state.register_cancellation(turn);
        assert!(!token.is_cancelled());
        state.cancel(turn);
        assert!(token.is_cancelled());
        state.remove_cancellation(turn);
        state.cancel(turn);
    }

    #[test]
    fn stream_slots_are_bounded_and_released() {
        let state = MorpheusState::new(&crate::config::AppConfig::default()).expect("state");
        assert!(state.acquire_stream(1));
        assert!(!state.acquire_stream(1));
        state.release_stream();
        assert!(state.acquire_stream(1));
        state.release_stream();
    }

    #[test]
    fn health_snapshots_are_recorded() {
        let state = MorpheusState::new(&crate::config::AppConfig::default()).expect("state");
        state.set_health(true, None);
        let health = state.health.lock().expect("health");
        assert!(health.as_ref().expect("snapshot").available);
        assert!(health.as_ref().expect("snapshot").last_error.is_none());
    }
}
