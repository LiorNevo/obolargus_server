//! Manual compaction routes.

use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};
use obolargus_core::morpheus::persistence;

use super::{ApiError, CompactionView, require_enabled, require_pool};
use crate::AppState;
use crate::auth::AuthUser;

/// Manual compaction request.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CompactRequest {
    /// Client idempotency key.
    pub client_compaction_id: String,
}

/// Compaction list.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CompactionList {
    /// Items.
    pub items: Vec<CompactionView>,
    /// Total in this page.
    pub total: usize,
    /// Requested limit.
    pub limit: i64,
}

/// Compaction list query.
#[derive(Debug, Clone, Deserialize)]
pub struct CompactionQuery {
    /// Page size.
    #[serde(default)]
    pub limit: Option<i64>,
}

/// Stop response.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StopCompactionResponse {
    /// Compaction id.
    pub compaction_id: Uuid,
    /// Current status.
    pub status: String,
}

/// Starts a manual compaction.
#[utoipa::path(
    post,
    path = "/api/morpheus/conversations/{conversation_id}/compact",
    request_body = CompactRequest,
    params(("conversation_id" = Uuid, Path, description = "Conversation id")),
    responses(
        (status = 202, body = CompactionView),
        (status = 400, body = super::ErrorEnvelope),
        (status = 404, body = super::ErrorEnvelope),
        (status = 409, body = super::ErrorEnvelope),
        (status = 503, body = super::ErrorEnvelope)
    ),
    tag = "morpheus"
)]
pub async fn compact(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(conversation_id): Path<Uuid>,
    Json(body): Json<CompactRequest>,
) -> Result<(StatusCode, Json<CompactionView>), ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    let client_id = body.client_compaction_id.trim();
    if client_id.is_empty() {
        return Err(MorpheusError::validation("client_compaction_id is required.").into());
    }
    if !state.config.morpheus_compaction_enabled {
        return Err(MorpheusError::provider(
            ErrorCode::CompactionUnavailable,
            "compaction disabled",
        )
        .into());
    }
    let record = crate::morpheus::compaction::run_manual(
        &state,
        &pool,
        &auth.owner_id,
        conversation_id,
        client_id,
    )
    .await?;
    Ok((StatusCode::ACCEPTED, Json(record.into())))
}

/// Lists compactions for an owned conversation.
#[utoipa::path(
    get,
    path = "/api/morpheus/conversations/{conversation_id}/compactions",
    params(
        ("conversation_id" = Uuid, Path, description = "Conversation id"),
        ("limit" = Option<i64>, Query, description = "Page size")
    ),
    responses((status = 200, body = CompactionList), (status = 404, body = super::ErrorEnvelope)),
    tag = "morpheus"
)]
pub async fn list(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(conversation_id): Path<Uuid>,
    Query(query): Query<CompactionQuery>,
) -> Result<Json<CompactionList>, ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    persistence::get_conversation(&pool, &auth.owner_id, conversation_id).await?;
    let limit = query.limit.unwrap_or(20).clamp(1, 100);
    let items =
        persistence::list_compactions(&pool, &auth.owner_id, conversation_id, limit).await?;
    Ok(Json(CompactionList {
        total: items.len(),
        items: items.into_iter().map(Into::into).collect(),
        limit,
    }))
}

/// Reads one owned compaction.
#[utoipa::path(
    get,
    path = "/api/morpheus/compactions/{compaction_id}",
    params(("compaction_id" = Uuid, Path, description = "Compaction id")),
    responses((status = 200, body = CompactionView), (status = 404, body = super::ErrorEnvelope)),
    tag = "morpheus"
)]
pub async fn get(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(compaction_id): Path<Uuid>,
) -> Result<Json<CompactionView>, ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    let record = persistence::get_owned_compaction(&pool, &auth.owner_id, compaction_id).await?;
    Ok(Json(record.into()))
}

/// Stops an owned compaction idempotently.
#[utoipa::path(
    post,
    path = "/api/morpheus/compactions/{compaction_id}/stop",
    params(("compaction_id" = Uuid, Path, description = "Compaction id")),
    responses((status = 200, body = StopCompactionResponse), (status = 404, body = super::ErrorEnvelope)),
    tag = "morpheus"
)]
pub async fn stop(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(compaction_id): Path<Uuid>,
) -> Result<Json<StopCompactionResponse>, ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    let record = persistence::get_owned_compaction(&pool, &auth.owner_id, compaction_id).await?;
    if matches!(record.status.as_str(), "completed" | "failed" | "cancelled") {
        return Ok(Json(StopCompactionResponse {
            compaction_id,
            status: record.status,
        }));
    }
    state.morpheus.cancel_compaction(compaction_id);
    persistence::set_compaction_status(&pool, compaction_id, "cancelled", None, None).await?;
    state.morpheus.remove_compaction(compaction_id);
    Ok(Json(StopCompactionResponse {
        compaction_id,
        status: "cancelled".to_string(),
    }))
}
