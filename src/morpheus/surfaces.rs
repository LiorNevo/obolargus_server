//! Presentation-only surface tools handled inside the ReACT loop.
//!
//! `ui.render_surface`, `ui.describe_component`, and `ui.remove_surface` are
//! dispatched before the workspace tool approval path. They never read or write
//! workspace data and never require approval.

use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use obolargus_core::morpheus::error::MorpheusError;
use obolargus_core::morpheus::model::{StepKind, StepStatus, ToolCallKind, TurnRecord};
use obolargus_core::morpheus::{surface_persistence, surfaces::SurfaceCatalog};

use crate::AppState;

/// Presentation tool kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SurfaceTool {
    /// Render or update a surface.
    Render,
    /// Describe one component.
    Describe,
    /// Withdraw a surface.
    Remove,
}

/// Recognizes a surface tool by its decoded name.
pub fn classify(name: &str) -> Option<SurfaceTool> {
    match name {
        "ui.render_surface" => Some(SurfaceTool::Render),
        "ui.describe_component" => Some(SurfaceTool::Describe),
        "ui.remove_surface" => Some(SurfaceTool::Remove),
        _ => None,
    }
}

/// Handles one surface tool call and returns the bounded tool-result string.
pub async fn handle(
    state: &AppState,
    pool: &PgPool,
    turn: &TurnRecord,
    provider_call_id: &str,
    name: &str,
    arguments: &Value,
) -> Result<String, MorpheusError> {
    if !state.config.morpheus_surfaces_enabled {
        return Ok(error_result(
            pool,
            turn,
            provider_call_id,
            name,
            ToolCallKind::SurfaceRender,
            "surfaces are disabled",
            "surfaces_disabled",
        )
        .await);
    }
    let Some(tool) = classify(name) else {
        return Ok(error_result(
            pool,
            turn,
            provider_call_id,
            name,
            ToolCallKind::SurfaceRender,
            "unknown surface tool",
            "invalid_surface",
        )
        .await);
    };
    match tool {
        SurfaceTool::Render => render(state, pool, turn, provider_call_id, arguments).await,
        SurfaceTool::Describe => describe(state, pool, turn, provider_call_id, arguments).await,
        SurfaceTool::Remove => remove(pool, turn, provider_call_id, arguments).await,
    }
}

async fn render(
    state: &AppState,
    pool: &PgPool,
    turn: &TurnRecord,
    provider_call_id: &str,
    arguments: &Value,
) -> Result<String, MorpheusError> {
    let validated = match state.morpheus.surfaces.validate_render(arguments) {
        Ok(value) => value,
        Err(error) => {
            return Ok(error_result(
                pool,
                turn,
                provider_call_id,
                "ui.render_surface",
                ToolCallKind::SurfaceRender,
                &error.to_string(),
                error.code().as_str(),
            )
            .await);
        }
    };
    let updating = arguments
        .get("surface_id")
        .and_then(Value::as_str)
        .and_then(|value| Uuid::parse_str(value).ok());
    let (surface, revision) = if let Some(surface_id) = updating {
        let existing = match surface_persistence::get_surface(pool, surface_id).await {
            Ok(existing) if existing.conversation_id == turn.conversation_id => existing,
            _ => {
                return Ok(error_result(
                    pool,
                    turn,
                    provider_call_id,
                    "ui.render_surface",
                    ToolCallKind::SurfaceRender,
                    "surface is not available for update",
                    "surface_unavailable",
                )
                .await);
            }
        };
        if existing.status != "complete" {
            return Ok(error_result(
                pool,
                turn,
                provider_call_id,
                "ui.render_surface",
                ToolCallKind::SurfaceRender,
                "surface is not available for update",
                "surface_unavailable",
            )
            .await);
        }
        surface_persistence::update_surface(
            pool,
            existing.id,
            turn.id,
            validated.components,
            validated.data,
            validated.component_count,
            validated.data_bytes,
        )
        .await?
    } else {
        let existing = surface_persistence::list_surfaces_for_turn(pool, turn.id).await?;
        if existing.len() >= state.morpheus.surfaces.limits().max_per_turn {
            return Ok(error_result(
                pool,
                turn,
                provider_call_id,
                "ui.render_surface",
                ToolCallKind::SurfaceRender,
                "surface limit reached",
                "too_large",
            )
            .await);
        }
        surface_persistence::create_surface(
            pool,
            turn.conversation_id,
            turn.agent_message_id,
            turn.id,
            state.morpheus.surfaces.version(),
            state.morpheus.surfaces.fingerprint(),
            &validated.title,
            validated.key.as_deref(),
            validated.components,
            validated.data,
            validated.component_count,
            validated.data_bytes,
        )
        .await?
    };
    let result = json!({
        "ok": true,
        "surface_id": surface.id,
        "revision": surface.current_revision,
        "key": surface.provider_key,
        "component_count": revision.component_count,
        "status": surface.status,
    })
    .to_string();
    let summary = format!(
        "Rendered “{}” ({} components, revision {}).",
        surface.title, revision.component_count, surface.current_revision
    );
    surface_persistence::insert_surface_tool_call(
        pool,
        turn.id,
        provider_call_id,
        "ui.render_surface",
        ToolCallKind::SurfaceRender,
        json!({"key": surface.provider_key, "title": surface.title}),
        &format!("surface: {}", surface.title),
        &result,
        Some(surface.id),
    )
    .await?;
    let _ = obolargus_core::morpheus::persistence::insert_step(
        pool,
        turn.id,
        StepKind::Surface.as_str(),
        StepStatus::Completed.as_str(),
        &summary,
        Some(surface.id),
        json!({"surface_id": surface.id, "revision": surface.current_revision}),
    )
    .await;
    Ok(result)
}

async fn describe(
    state: &AppState,
    pool: &PgPool,
    turn: &TurnRecord,
    provider_call_id: &str,
    arguments: &Value,
) -> Result<String, MorpheusError> {
    let component_type = arguments
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    match state.morpheus.surfaces.describe(component_type) {
        Ok(mut value) => {
            if let Some(text) = value.as_object_mut() {
                text.insert("ok".to_string(), Value::Bool(true));
            }
            let result = truncate(&value.to_string(), 8_000);
            surface_persistence::insert_surface_tool_call(
                pool,
                turn.id,
                provider_call_id,
                "ui.describe_component",
                ToolCallKind::SurfaceDescribe,
                json!({"type": component_type}),
                &format!("component: {component_type}"),
                &result,
                None,
            )
            .await?;
            Ok(result)
        }
        Err(error) => Ok(error_result(
            pool,
            turn,
            provider_call_id,
            "ui.describe_component",
            ToolCallKind::SurfaceDescribe,
            &error.to_string(),
            error.code().as_str(),
        )
        .await),
    }
}

async fn remove(
    pool: &PgPool,
    turn: &TurnRecord,
    provider_call_id: &str,
    arguments: &Value,
) -> Result<String, MorpheusError> {
    let Some(surface_id) = arguments
        .get("surface_id")
        .and_then(Value::as_str)
        .and_then(|value| Uuid::parse_str(value).ok())
    else {
        return Ok(error_result(
            pool,
            turn,
            provider_call_id,
            "ui.remove_surface",
            ToolCallKind::SurfaceRemove,
            "surface_id is required",
            "invalid_surface",
        )
        .await);
    };
    let existing = match surface_persistence::get_surface(pool, surface_id).await {
        Ok(value) if value.conversation_id == turn.conversation_id => value,
        _ => {
            return Ok(error_result(
                pool,
                turn,
                provider_call_id,
                "ui.remove_surface",
                ToolCallKind::SurfaceRemove,
                "surface not found",
                "surface_not_found",
            )
            .await);
        }
    };
    let withdrawn = surface_persistence::withdraw_surface(pool, existing.id).await?;
    let result = json!({"ok": true, "surface_id": withdrawn.id}).to_string();
    surface_persistence::insert_surface_tool_call(
        pool,
        turn.id,
        provider_call_id,
        "ui.remove_surface",
        ToolCallKind::SurfaceRemove,
        json!({"surface_id": withdrawn.id}),
        &format!("surface: {}", withdrawn.title),
        &result,
        Some(withdrawn.id),
    )
    .await?;
    let _ = obolargus_core::morpheus::persistence::insert_step(
        pool,
        turn.id,
        StepKind::Surface.as_str(),
        StepStatus::Completed.as_str(),
        &format!("Withdrew “{}”.", withdrawn.title),
        Some(withdrawn.id),
        json!({"surface_id": withdrawn.id}),
    )
    .await;
    Ok(result)
}

async fn error_result(
    pool: &PgPool,
    turn: &TurnRecord,
    provider_call_id: &str,
    tool_name: &str,
    kind: ToolCallKind,
    message: &str,
    code: &str,
) -> String {
    let _ = surface_persistence::fail_surface_tool_call(
        pool,
        turn.id,
        provider_call_id,
        tool_name,
        kind,
        "surface request",
        message,
    )
    .await;
    let _ = obolargus_core::morpheus::persistence::insert_step(
        pool,
        turn.id,
        StepKind::Notice.as_str(),
        StepStatus::Failed.as_str(),
        "A part of the answer could not be displayed.",
        None,
        json!({"code": code}),
    )
    .await;
    json!({"ok": false, "error": code, "message": message}).to_string()
}

fn truncate(value: &str, max: usize) -> String {
    value.chars().take(max).collect()
}

/// The catalog prompt block for the fixed system prompt.
pub fn prompt_block(catalog: &SurfaceCatalog) -> String {
    let index = catalog.prompt_index();
    if index.is_empty() {
        return String::new();
    }
    format!(
        "You can answer with an interactive surface using `ui.render_surface`. \
Surfaces are presentation only and never require approval. Available components:\n{index}\n\
Call `ui.describe_component` for a component's props before using an unfamiliar component. \
Write the anchor `{{{{surface:<key>}}}}` on its own line where the surface should appear. \
The `ui.*` tools are presentation-only and do not require approval; the approval rule applies to \
workspace tools and screen-control actions. Never invent component types, never supply callbacks/endpoints, \
and never use a surface to request approval. Native component controls are user actions; you cannot \
make them write. Tool calls remain approval-gated."
    )
}
