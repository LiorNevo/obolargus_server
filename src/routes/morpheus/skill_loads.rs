//! Browser responses for turn-scoped skill loads.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};
use obolargus_core::morpheus::persistence;
use obolargus_core::morpheus::skill;

use super::{ApiError, require_enabled, require_pool};
use crate::AppState;
use crate::auth::AuthUser;

/// Browser response for a pending skill load.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SkillLoadResponseRequest {
    /// Whether the browser has the skill.
    #[serde(default = "default_available")]
    pub available: bool,
    /// Body fingerprint, required when available.
    pub fingerprint: Option<String>,
    /// Skill body, required when available.
    pub content: Option<String>,
    /// User-safe reason when unavailable.
    pub message: Option<String>,
}

fn default_available() -> bool {
    true
}

/// Accepted load response.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SkillLoadResponse {
    /// Load id.
    pub load_id: Uuid,
    /// Terminal or current status.
    pub status: String,
}

/// Answers one pending skill load and resumes the turn.
#[utoipa::path(
    post,
    path = "/api/morpheus/turns/{turn_id}/skill-loads/{load_id}",
    request_body = SkillLoadResponseRequest,
    params(
        ("turn_id" = Uuid, Path, description = "Turn id"),
        ("load_id" = Uuid, Path, description = "Skill load id")
    ),
    responses(
        (status = 200, body = SkillLoadResponse),
        (status = 400, body = super::ErrorEnvelope),
        (status = 404, body = super::ErrorEnvelope),
        (status = 409, body = super::ErrorEnvelope),
        (status = 413, body = super::ErrorEnvelope),
        (status = 422, body = super::ErrorEnvelope)
    ),
    tag = "morpheus"
)]
pub async fn respond(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path((turn_id, load_id)): Path<(Uuid, Uuid)>,
    Json(body): Json<SkillLoadResponseRequest>,
) -> Result<Json<SkillLoadResponse>, ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    let turn = persistence::get_owned_turn(&pool, &auth.owner_id, turn_id).await?;
    let load = persistence::get_skill_load(&pool, turn_id, load_id).await?;

    if load.status != "requested" {
        if body.available
            && body
                .content
                .as_deref()
                .is_some_and(|content| load.content.as_deref() == Some(content))
        {
            if turn.status == "awaiting_skill" {
                crate::morpheus::engine::resume(state, turn_id);
            }
            return Ok(Json(SkillLoadResponse {
                load_id,
                status: load.status,
            }));
        }
        return Err(MorpheusError::provider(
            ErrorCode::SkillLoadConflict,
            "skill load is no longer pending",
        )
        .into());
    }
    if !matches!(turn.status.as_str(), "awaiting_skill" | "running") {
        return Err(MorpheusError::provider(
            ErrorCode::SkillLoadConflict,
            "turn is not awaiting a skill",
        )
        .into());
    }

    if !body.available {
        let message = body
            .message
            .as_deref()
            .map(str::trim)
            .filter(|message| !message.is_empty())
            .unwrap_or("The skill is not available in this browser.");
        persistence::fail_skill_load(
            &pool,
            turn_id,
            load_id,
            "unavailable",
            ErrorCode::SkillUnavailable.as_str(),
            message,
        )
        .await?;
        crate::morpheus::engine::resume(state, turn_id);
        return Ok(Json(SkillLoadResponse {
            load_id,
            status: "unavailable".to_string(),
        }));
    }

    let fingerprint = body
        .fingerprint
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| MorpheusError::validation("fingerprint is required."))?;
    if !skill::valid_fingerprint(fingerprint) {
        return Err(MorpheusError::validation("fingerprint must be sha256:<hex>.").into());
    }
    let content = body
        .content
        .as_deref()
        .filter(|content| !content.trim().is_empty())
        .ok_or_else(|| MorpheusError::validation("content is required."))?;
    if content.chars().count() > state.config.morpheus_skill_max_body_chars {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            ErrorCode::SkillTooLarge.as_str(),
            ErrorCode::SkillTooLarge.message(),
        ));
    }
    if fingerprint != load.fingerprint {
        persistence::fail_skill_load(
            &pool,
            turn_id,
            load_id,
            "failed",
            ErrorCode::SkillChanged.as_str(),
            ErrorCode::SkillChanged.message(),
        )
        .await?;
        crate::morpheus::engine::resume(state, turn_id);
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::SkillChanged.as_str(),
            ErrorCode::SkillChanged.message(),
        ));
    }
    if skill::verify_body(content, fingerprint).is_err() {
        persistence::fail_skill_load(
            &pool,
            turn_id,
            load_id,
            "failed",
            ErrorCode::SkillChanged.as_str(),
            ErrorCode::SkillChanged.message(),
        )
        .await?;
        crate::morpheus::engine::resume(state, turn_id);
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::SkillChanged.as_str(),
            ErrorCode::SkillChanged.message(),
        ));
    }
    if !persistence::complete_skill_load(&pool, turn_id, load_id, content).await? {
        return Err(MorpheusError::provider(
            ErrorCode::SkillLoadConflict,
            "skill load is no longer pending",
        )
        .into());
    }
    crate::morpheus::engine::resume(state, turn_id);
    Ok(Json(SkillLoadResponse {
        load_id,
        status: "loaded".to_string(),
    }))
}
