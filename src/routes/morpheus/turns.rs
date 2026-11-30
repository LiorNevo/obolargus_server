//! Turn detail and stop routes.

use axum::Json;
use axum::extract::{Extension, Path, State};
use serde::Serialize;
use utoipa::ToSchema;
use uuid::Uuid;

use obolargus_core::morpheus::model::{MessageStatus, TurnStatus};
use obolargus_core::morpheus::{persistence, surface_persistence};

use super::{
    ApiError, CompactionView, ContextUsageView, MessageView, SkillLoadView, SkillView, StepView,
    SurfaceActionView, SurfaceView, ToolCallView, TurnSummaryView, UiActionView,
    context_usage_view, require_enabled, require_pool,
};
use crate::AppState;
use crate::auth::AuthUser;

/// Full turn projection.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TurnDetail {
    /// Turn summary.
    pub turn: TurnSummaryView,
    /// Agent message.
    pub agent_message: MessageView,
    /// Steps.
    pub steps: Vec<StepView>,
    /// Tool calls.
    pub tool_calls: Vec<ToolCallView>,
    /// Rendered surfaces.
    pub surfaces: Vec<SurfaceView>,
    /// Surface actions.
    pub surface_actions: Vec<SurfaceActionView>,
    /// UI actions.
    pub ui_actions: Vec<UiActionView>,
    /// Enabled skill metadata snapshot.
    pub skills: Vec<SkillView>,
    /// Turn-scoped skill loads.
    pub skill_loads: Vec<SkillLoadView>,
    /// Conversation checkpoints.
    pub compactions: Vec<CompactionView>,
    /// Current context usage.
    pub context_usage: ContextUsageView,
}

/// Reads a turn.
#[utoipa::path(
    get,
    path = "/api/morpheus/turns/{turn_id}",
    params(("turn_id" = Uuid, Path, description = "Turn id")),
    responses((status = 200, body = TurnDetail), (status = 404, body = super::ErrorEnvelope)),
    tag = "morpheus"
)]
pub async fn get_turn(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(turn_id): Path<Uuid>,
) -> Result<Json<TurnDetail>, ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    let turn = persistence::get_owned_turn(&pool, &auth.owner_id, turn_id).await?;
    let agent = persistence::get_turn_agent_message(&pool, turn_id).await?;
    let steps = persistence::list_steps(&pool, turn_id).await?;
    let tool_calls = persistence::list_tool_calls(&pool, turn_id).await?;
    let ui_actions = persistence::list_ui_actions(&pool, turn_id).await?;
    let skills = persistence::list_turn_skills(&pool, turn_id).await?;
    let skill_loads = persistence::list_skill_loads(&pool, turn_id).await?;
    let compactions =
        persistence::list_compactions(&pool, &auth.owner_id, turn.conversation_id, 20)
            .await?
            .into_iter()
            .map(Into::into)
            .collect::<Vec<CompactionView>>();
    let (messages, _) = persistence::list_messages(&pool, turn.conversation_id, 200).await?;
    let context_usage = context_usage_view(&state, &pool, turn.conversation_id, &messages).await?;
    let surfaces = surface_views(&pool, turn_id).await;
    let surface_actions = surface_persistence::list_surface_actions_for_turn(&pool, turn_id)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(SurfaceActionView::from)
        .collect();
    Ok(Json(TurnDetail {
        turn: turn.into(),
        agent_message: agent.into(),
        steps: steps.into_iter().map(Into::into).collect(),
        tool_calls: tool_calls.into_iter().map(Into::into).collect(),
        surfaces,
        surface_actions,
        ui_actions: ui_actions.into_iter().map(Into::into).collect(),
        skills: skills.into_iter().map(Into::into).collect(),
        skill_loads: skill_loads.into_iter().map(Into::into).collect(),
        compactions,
        context_usage,
    }))
}

async fn surface_views(pool: &sqlx::PgPool, turn_id: Uuid) -> Vec<SurfaceView> {
    let Ok(surfaces) = surface_persistence::list_surfaces_for_turn(pool, turn_id).await else {
        return Vec::new();
    };
    let mut views = Vec::new();
    for surface in surfaces {
        if let Ok(revision) =
            surface_persistence::get_surface_revision(pool, surface.id, surface.current_revision)
                .await
        {
            views.push(SurfaceView::from((surface, revision)));
        }
    }
    views
}

/// Stop response.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StopResponse {
    /// Turn id.
    pub turn_id: Uuid,
    /// Current status.
    pub status: String,
}

/// Stops a turn idempotently.
#[utoipa::path(
    post,
    path = "/api/morpheus/turns/{turn_id}/stop",
    params(("turn_id" = Uuid, Path, description = "Turn id")),
    responses((status = 200, body = StopResponse), (status = 404, body = super::ErrorEnvelope)),
    tag = "morpheus"
)]
pub async fn stop_turn(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(turn_id): Path<Uuid>,
) -> Result<Json<StopResponse>, ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    let turn = persistence::get_owned_turn(&pool, &auth.owner_id, turn_id).await?;
    if matches!(turn.status.as_str(), "completed" | "stopped" | "failed") {
        return Ok(Json(StopResponse {
            turn_id,
            status: turn.status,
        }));
    }
    state.morpheus.cancel(turn_id);
    persistence::set_message_status(
        &pool,
        turn.agent_message_id,
        MessageStatus::Stopped.as_str(),
        None,
        None,
    )
    .await?;
    persistence::set_turn_status(
        &pool,
        turn_id,
        TurnStatus::Stopped.as_str(),
        None,
        None,
        None,
    )
    .await?;
    Ok(Json(StopResponse {
        turn_id,
        status: TurnStatus::Stopped.as_str().to_string(),
    }))
}

/// Retry response.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RetryResponse {
    /// New turn.
    pub turn: TurnSummaryView,
    /// New agent message.
    pub agent_message: MessageView,
}

/// Creates a retry attempt for a failed or stopped turn.
#[utoipa::path(
    post,
    path = "/api/morpheus/turns/{turn_id}/retry",
    params(("turn_id" = Uuid, Path, description = "Turn id")),
    responses((status = 202, body = RetryResponse), (status = 409, body = super::ErrorEnvelope)),
    tag = "morpheus"
)]
pub async fn retry_turn(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(turn_id): Path<Uuid>,
) -> Result<(axum::http::StatusCode, Json<RetryResponse>), ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    let (turn, agent) = persistence::retry_turn(&pool, &auth.owner_id, turn_id).await?;
    crate::morpheus::scheduler::kick(state.clone(), turn.conversation_id);
    Ok((
        axum::http::StatusCode::ACCEPTED,
        Json(RetryResponse {
            turn: turn.into(),
            agent_message: agent.into(),
        }),
    ))
}
