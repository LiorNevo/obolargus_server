//! Surface capability summary and action submission.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use utoipa::ToSchema;
use uuid::Uuid;

use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};
use obolargus_core::morpheus::model::{SurfaceActionMode, SurfaceStatus};
use obolargus_core::morpheus::{persistence, surface_persistence};

use super::{
    ApiError, MessageView, SurfaceActionView, SurfaceCatalogView, SurfaceComponentView,
    SurfaceExcludedView, TurnSummaryView, require_enabled, require_pool,
};
use crate::AppState;
use crate::auth::AuthUser;
use crate::morpheus::scheduler;

/// Surface action request.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SurfaceActionRequest {
    /// Idempotency key.
    pub client_action_id: String,
    /// Revision the user saw.
    pub revision: i32,
    /// Originating component.
    pub component_id: String,
    /// Declared action name.
    pub action: String,
    /// Resolved values.
    #[serde(default)]
    pub values: Value,
    /// `action` or `continue`.
    #[serde(default)]
    pub mode: Option<String>,
}

/// Surface action response.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SurfaceActionResponse {
    /// Persisted action.
    pub action: SurfaceActionView,
    /// User action message.
    pub message: MessageView,
    /// Created turn.
    pub turn: TurnSummaryView,
    /// Queue position (always 0 for surface actions).
    pub queue_position: i64,
}

/// Returns the enabled/excluded component summary.
#[utoipa::path(
    get,
    path = "/api/morpheus/surfaces/catalog",
    responses((status = 200, body = SurfaceCatalogView), (status = 503, body = super::ErrorEnvelope)),
    tag = "morpheus"
)]
pub async fn get_catalog(
    State(state): State<AppState>,
) -> Result<Json<SurfaceCatalogView>, ApiError> {
    require_enabled(&state)?;
    let catalog = &state.morpheus.surfaces;
    let enabled = catalog
        .enabled_types()
        .filter_map(|name| catalog.profile(name))
        .map(SurfaceComponentView::from)
        .collect();
    let excluded = catalog
        .excluded_profiles()
        .into_iter()
        .map(|(name, reason)| SurfaceExcludedView {
            component_type: name.to_string(),
            reason: reason.to_string(),
        })
        .collect();
    let adapters = state
        .config
        .morpheus_surface_adapters
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect();
    Ok(Json(SurfaceCatalogView {
        version: catalog.version().to_string(),
        fingerprint: catalog.fingerprint().to_string(),
        adapters,
        enabled,
        excluded,
    }))
}

/// Submits a user action from a surface.
#[utoipa::path(
    post,
    path = "/api/morpheus/surfaces/{surface_id}/actions",
    request_body = SurfaceActionRequest,
    params(("surface_id" = Uuid, Path, description = "Surface id")),
    responses(
        (status = 202, body = SurfaceActionResponse),
        (status = 400, body = super::ErrorEnvelope),
        (status = 404, body = super::ErrorEnvelope),
        (status = 409, body = super::ErrorEnvelope)
    ),
    tag = "morpheus"
)]
#[allow(clippy::too_many_lines)]
pub async fn submit_action(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(surface_id): Path<Uuid>,
    Json(body): Json<SurfaceActionRequest>,
) -> Result<(StatusCode, Json<SurfaceActionResponse>), ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    let owner = &auth.owner_id;
    let surface = surface_persistence::get_owned_surface(&pool, owner, surface_id).await?;
    if surface.status != SurfaceStatus::Complete.as_str() {
        return Err(
            MorpheusError::surface(ErrorCode::SurfaceUnavailable, "surface is not active").into(),
        );
    }
    if body.client_action_id.trim().is_empty() {
        return Err(MorpheusError::validation("client_action_id is required.").into());
    }
    let mode = match body.mode.as_deref().unwrap_or("action") {
        "continue" => SurfaceActionMode::Continue,
        "action" => SurfaceActionMode::Action,
        _ => {
            return Err(MorpheusError::surface(
                ErrorCode::InvalidAction,
                "mode must be action or continue",
            )
            .into());
        }
    };
    if mode == SurfaceActionMode::Action && body.revision != surface.current_revision {
        return Err(
            MorpheusError::surface(ErrorCode::StaleSurface, "surface revision is stale").into(),
        );
    }
    let latest = surface_persistence::latest_completed_turn(&pool, surface.conversation_id).await?;
    let effective_turn = surface.updated_by_turn_id.unwrap_or(surface.turn_id);
    if mode == SurfaceActionMode::Action && latest.is_some_and(|latest| latest != effective_turn) {
        return Err(
            MorpheusError::surface(ErrorCode::ContinueRequired, "surface is historical").into(),
        );
    }
    if let Some(existing) = surface_persistence::get_surface_action_by_client_id(
        &pool,
        surface.conversation_id,
        body.client_action_id.trim(),
    )
    .await?
    {
        if existing.action_name != body.action
            || existing.surface_revision != body.revision
            || existing.mode != mode.as_str()
        {
            return Err(MorpheusError::surface(
                ErrorCode::IdempotencyConflict,
                "client_action_id was reused with different values",
            )
            .into());
        }
        let action = SurfaceActionView::from(existing.clone());
        let message =
            persistence::get_message(&pool, surface.conversation_id, existing.message_id).await?;
        let turn = if let Some(turn_id) = existing.turn_id {
            persistence::get_turn(&pool, turn_id).await?
        } else {
            return Err(MorpheusError::Conflict("The action has no turn.".to_string()).into());
        };
        return Ok((
            StatusCode::ACCEPTED,
            Json(SurfaceActionResponse {
                action,
                message: message.into(),
                turn: turn.into(),
                queue_position: 0,
            }),
        ));
    }
    if persistence::has_active_turn(&pool, surface.conversation_id).await?
        || persistence::queued_turn_count(&pool, surface.conversation_id).await? > 0
    {
        return Err(MorpheusError::Conflict(
            "Wait for Morpheus to finish the current turn.".to_string(),
        )
        .into());
    }
    if mode == SurfaceActionMode::Action {
        validate_action(&state, &pool, &surface, &body).await?;
    }
    let values = if mode == SurfaceActionMode::Continue {
        json!({})
    } else {
        redact_values(&body.values)
    };
    let values_bytes = serde_json::to_vec(&values)
        .map_err(|error| MorpheusError::validation(error.to_string()))?
        .len();
    if values_bytes > state.config.morpheus_surface_action_max_bytes {
        return Err(MorpheusError::surface(
            ErrorCode::SurfaceTooLarge,
            "action values exceed the configured limit",
        )
        .into());
    }
    let summary = summarize(&values);
    let message_content = if mode == SurfaceActionMode::Continue {
        format!("Continue from “{}” using current data.", surface.title)
    } else {
        format!(
            "Submitted “{}” from “{}”: {}",
            body.action, surface.title, summary
        )
    };
    let (user, _agent, turn) = persistence::create_turn(
        &pool,
        owner,
        surface.conversation_id,
        &message_content,
        body.client_action_id.trim(),
    )
    .await?;
    let metadata = json!({
        "surface_id": surface.id,
        "surface_title": surface.title,
        "component_id": body.component_id,
        "action": body.action,
        "revision": body.revision,
        "mode": mode.as_str(),
        "values_summary": summary,
    });
    surface_persistence::mark_message_surface_action(&pool, user.id, metadata).await?;
    let user = persistence::get_message(&pool, surface.conversation_id, user.id).await?;
    let action = surface_persistence::insert_surface_action(
        &pool,
        surface.id,
        body.revision,
        surface.conversation_id,
        user.id,
        Some(turn.id),
        &body.component_id,
        &body.action,
        mode.as_str(),
        values,
        &summary,
        "accepted",
        body.client_action_id.trim(),
    )
    .await?;
    scheduler::kick(state.clone(), surface.conversation_id);
    Ok((
        StatusCode::ACCEPTED,
        Json(SurfaceActionResponse {
            action: action.into(),
            message: user.into(),
            turn: turn.into(),
            queue_position: 0,
        }),
    ))
}

async fn validate_action(
    state: &AppState,
    pool: &sqlx::PgPool,
    surface: &obolargus_core::morpheus::model::SurfaceRecord,
    body: &SurfaceActionRequest,
) -> Result<(), MorpheusError> {
    let revision =
        surface_persistence::get_surface_revision(pool, surface.id, surface.current_revision)
            .await?;
    let components = revision.components.as_array().ok_or_else(|| {
        MorpheusError::surface(ErrorCode::InvalidAction, "surface components are invalid")
    })?;
    let component = components
        .iter()
        .find(|component| {
            component.get("id").and_then(Value::as_str) == Some(body.component_id.as_str())
        })
        .ok_or_else(|| {
            MorpheusError::surface(
                ErrorCode::InvalidAction,
                format!("component not found: {}", body.component_id),
            )
        })?;
    let component_type = component
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            MorpheusError::surface(ErrorCode::InvalidAction, "component type is missing")
        })?;
    let profile = state
        .morpheus
        .surfaces
        .profile(component_type)
        .ok_or_else(|| {
            MorpheusError::surface(
                ErrorCode::InvalidAction,
                format!("component is not enabled: {component_type}"),
            )
        })?;
    if !profile
        .agent_actions
        .iter()
        .any(|name| name == "*" || name == &body.action)
    {
        return Err(MorpheusError::surface(
            ErrorCode::InvalidAction,
            format!("{component_type} does not declare action {}", body.action),
        ));
    }
    Ok(())
}

fn redact_values(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut next = serde_json::Map::new();
            for (key, value) in map {
                let lower = key.to_ascii_lowercase();
                if lower.contains("password")
                    || lower.contains("secret")
                    || lower.contains("token")
                    || lower.contains("credential")
                    || lower.contains("api_key")
                {
                    next.insert(key.clone(), Value::String("***".to_string()));
                } else {
                    next.insert(key.clone(), redact_values(value));
                }
            }
            Value::Object(next)
        }
        Value::Array(items) => Value::Array(items.iter().map(redact_values).collect()),
        other => other.clone(),
    }
}

fn summarize(value: &Value) -> String {
    let text = serde_json::to_string(value).unwrap_or_default();
    text.chars().take(480).collect()
}
