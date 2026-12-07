//! Status and catalog routes.

use axum::Json;
use axum::extract::State;
use serde::Serialize;
use utoipa::ToSchema;

use super::{ApiError, ApiResult, require_enabled};
use crate::AppState;

/// Status response.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StatusResponse {
    /// Feature enabled.
    pub enabled: bool,
    /// Provider label.
    pub provider: String,
    /// Text model.
    pub model: String,
    /// Vision model.
    pub vision_model: String,
    /// Provider reachable.
    pub available: bool,
    /// Vision configured.
    pub vision_available: bool,
    /// Probe instant.
    pub checked_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Last user-safe failure.
    pub last_error: Option<super::ErrorBody>,
    /// Catalog summary.
    pub catalog: CatalogSummary,
    /// Surface capability summary.
    pub surfaces: SurfaceStatusSummary,
    /// Compaction capability summary.
    pub compaction: CompactionStatusSummary,
    /// Skill capability summary.
    pub skills: SkillStatusSummary,
    /// Limits.
    pub limits: StatusLimits,
}

/// Compaction capability summary.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CompactionStatusSummary {
    /// Feature enabled.
    pub enabled: bool,
    /// Automatic threshold/overflow enabled.
    pub auto: bool,
    /// A context window is configured.
    pub window_known: bool,
    /// Retained-tail budget.
    pub retained_tail_tokens: usize,
}

/// Skill capability summary.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SkillStatusSummary {
    /// Skill support enabled.
    pub enabled: bool,
    /// Maximum catalog entries.
    pub max_catalog_entries: usize,
    /// Maximum body characters.
    pub max_body_chars: usize,
}

/// Surface capability summary.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SurfaceStatusSummary {
    /// Surfaces enabled.
    pub enabled: bool,
    /// Catalog version.
    pub catalog_version: String,
    /// Catalog fingerprint.
    pub fingerprint: String,
    /// Enabled component count.
    pub component_count: usize,
    /// Excluded component count.
    pub excluded_count: usize,
}

/// Catalog summary.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CatalogSummary {
    /// Fingerprint.
    pub fingerprint: String,
    /// Tool count.
    pub tool_count: usize,
}

/// User-relevant limits.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StatusLimits {
    /// Message characters.
    pub max_message_chars: usize,
    /// Context messages.
    pub max_context_messages: usize,
    /// ReACT steps.
    pub max_react_steps: u32,
    /// Observations.
    pub max_observations_per_turn: u32,
    /// Queue.
    pub max_queued_messages: u32,
    /// Approval timeout.
    pub approval_timeout_seconds: u64,
}

/// Reads status and probes the provider when the cache is stale.
#[utoipa::path(
    get,
    path = "/api/morpheus/status",
    responses((status = 200, body = StatusResponse), (status = 503, body = super::ErrorEnvelope)),
    tag = "morpheus"
)]
pub async fn get_status(State(state): State<AppState>) -> ApiResult<StatusResponse> {
    let config = &state.config;
    let mut checked_at = None;
    let mut available = false;
    let mut last_error = None;
    if config.morpheus_enabled {
        let stale = match state.morpheus.health.lock() {
            Ok(health) => health.as_ref().is_none_or(|snapshot| {
                chrono::Utc::now()
                    .signed_duration_since(snapshot.checked_at)
                    .num_seconds()
                    >= config.morpheus_status_probe_seconds as i64
            }),
            Err(_) => true,
        };
        if stale {
            match state.morpheus.provider.list_models().await {
                Ok(_) => state.morpheus.set_health(true, None),
                Err(error) => state.morpheus.set_health(
                    false,
                    Some((error.code().as_str().to_string(), error.user_message())),
                ),
            }
        }
        if let Ok(health) = state.morpheus.health.lock()
            && let Some(snapshot) = health.as_ref()
        {
            available = snapshot.available;
            checked_at = Some(snapshot.checked_at);
            last_error = snapshot
                .last_error
                .as_ref()
                .map(|(code, message)| super::ErrorBody {
                    code: code.clone(),
                    message: message.clone(),
                    details: None,
                });
        }
    }
    Ok(Json(StatusResponse {
        enabled: config.morpheus_enabled,
        provider: config.morpheus_provider_label.clone(),
        model: config.morpheus_model.clone(),
        vision_model: if config.morpheus_vision_model.trim().is_empty() {
            config.morpheus_model.clone()
        } else {
            config.morpheus_vision_model.clone()
        },
        available,
        // The vision implementation is not present in this build; do not
        // advertise a capability the model cannot use.
        vision_available: false,
        checked_at,
        last_error,
        catalog: CatalogSummary {
            fingerprint: state.morpheus.catalog.fingerprint(),
            tool_count: state.morpheus.catalog.specs().len(),
        },
        surfaces: SurfaceStatusSummary {
            enabled: config.morpheus_enabled && config.morpheus_surfaces_enabled,
            catalog_version: state.morpheus.surfaces.version().to_string(),
            fingerprint: state.morpheus.surfaces.fingerprint().to_string(),
            component_count: state.morpheus.surfaces.enabled_count(),
            excluded_count: state.morpheus.surfaces.excluded_profiles().len(),
        },
        compaction: CompactionStatusSummary {
            enabled: config.morpheus_enabled && config.morpheus_compaction_enabled,
            auto: config.morpheus_compaction_auto,
            window_known: config.morpheus_context_window_tokens > 0,
            retained_tail_tokens: config.morpheus_compaction_keep_tokens,
        },
        skills: SkillStatusSummary {
            enabled: config.morpheus_enabled,
            max_catalog_entries: config.morpheus_skill_max_catalog_entries,
            max_body_chars: config.morpheus_skill_max_body_chars,
        },
        limits: StatusLimits {
            max_message_chars: config.morpheus_max_message_chars,
            max_context_messages: config.morpheus_max_context_messages,
            max_react_steps: config.morpheus_max_react_steps,
            max_observations_per_turn: config.morpheus_max_observations_per_turn,
            max_queued_messages: config.morpheus_queue_max_per_conversation,
            approval_timeout_seconds: config.morpheus_approval_timeout_seconds,
        },
    }))
}

/// Ensures the UI can hide the launcher when disabled.
pub fn enabled_or_error(state: &AppState) -> Result<(), ApiError> {
    require_enabled(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enabled_or_error_checks_the_feature_flag() {
        let enabled = crate::AppState::new(
            crate::config::AppConfig {
                morpheus_enabled: true,
                omniroute_api_key: "test-key".to_string(),
                ..crate::config::AppConfig::default()
            },
            None,
        )
        .expect("state builds");
        assert!(enabled_or_error(&enabled).is_ok());

        let disabled = crate::AppState::new(
            crate::config::AppConfig {
                morpheus_enabled: false,
                ..crate::config::AppConfig::default()
            },
            None,
        )
        .expect("state builds");
        assert!(enabled_or_error(&disabled).is_err());
    }
}
