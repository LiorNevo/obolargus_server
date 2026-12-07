//! Message enqueue route.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use obolargus_core::morpheus::error::MorpheusError;
use obolargus_core::morpheus::model::{AttachedSkill, SkillCatalogEntry};
use obolargus_core::morpheus::persistence::{self, SkillSnapshot};
use obolargus_core::morpheus::skill;

use super::{ApiError, MessageView, TurnSummaryView, require_enabled, require_pool};
use crate::AppState;
use crate::auth::AuthUser;
use crate::morpheus::scheduler;

/// Send-message body.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SendMessageRequest {
    /// User content.
    pub content: String,
    /// Client-generated idempotency id.
    pub client_message_id: String,
    /// Built-in or library command that produced this message.
    pub command_name: Option<String>,
    /// Enabled skill metadata; never includes bodies.
    #[serde(default)]
    pub skill_catalog: Vec<SkillCatalogInput>,
    /// Explicitly attached skills, including turn-scoped bodies.
    #[serde(default)]
    pub attached_skills: Vec<AttachedSkillInput>,
}

/// One catalog entry in a send request.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SkillCatalogInput {
    /// Client skill id.
    pub id: String,
    /// Lowercase hyphenated name.
    pub name: String,
    /// Selection description.
    pub description: String,
    /// Body fingerprint.
    pub fingerprint: String,
}

/// One explicitly attached skill in a send request.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct AttachedSkillInput {
    /// Client skill id.
    pub id: String,
    /// Lowercase hyphenated name.
    pub name: String,
    /// Body fingerprint.
    pub fingerprint: String,
    /// Turn-scoped body.
    pub body: String,
}

impl From<&SkillCatalogInput> for SkillCatalogEntry {
    fn from(value: &SkillCatalogInput) -> Self {
        Self {
            id: value.id.clone(),
            name: value.name.clone(),
            description: value.description.clone(),
            fingerprint: value.fingerprint.clone(),
        }
    }
}

impl From<&AttachedSkillInput> for AttachedSkill {
    fn from(value: &AttachedSkillInput) -> Self {
        Self {
            id: value.id.clone(),
            name: value.name.clone(),
            fingerprint: value.fingerprint.clone(),
            body: value.body.clone(),
        }
    }
}

/// Accepted send response.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SendMessageResponse {
    /// Persisted user message.
    pub message: MessageView,
    /// Created turn.
    pub turn: TurnSummaryView,
    /// Position when queued, otherwise 0.
    pub queue_position: i64,
}

/// Enqueues a user message and starts the turn when possible.
#[utoipa::path(
    post,
    path = "/api/morpheus/conversations/{conversation_id}/messages",
    request_body = SendMessageRequest,
    params(("conversation_id" = Uuid, Path, description = "Conversation id")),
    responses(
        (status = 202, body = SendMessageResponse),
        (status = 400, body = super::ErrorEnvelope),
        (status = 409, body = super::ErrorEnvelope),
        (status = 413, body = super::ErrorEnvelope)
    ),
    tag = "morpheus"
)]
pub async fn send_message(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(conversation_id): Path<Uuid>,
    Json(body): Json<SendMessageRequest>,
) -> Result<(StatusCode, Json<SendMessageResponse>), ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    let owner = &auth.owner_id;

    if let Some(retry_after) = state.morpheus.send_limiter.check_and_record(owner) {
        return Err(ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            format!(
                "Too many messages; retry in {} seconds.",
                retry_after.as_secs().max(1)
            ),
        ));
    }

    let content = body.content.trim();
    if content.is_empty() {
        return Err(MorpheusError::validation("A message is required.").into());
    }
    if content.chars().count() > state.config.morpheus_max_message_chars
        || content.len() > state.config.morpheus_max_message_bytes
    {
        return Err(MorpheusError::Validation {
            message: "That message is too long.".to_string(),
        }
        .into());
    }
    if body.client_message_id.trim().is_empty() {
        return Err(MorpheusError::validation("client_message_id is required.").into());
    }

    let command_name = body
        .command_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty());
    if let Some(name) = command_name
        && (name.chars().count() > 64
            || name.starts_with('-')
            || !name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'))
    {
        return Err(MorpheusError::validation(
            "Command names must be 1-64 lowercase letters, digits, or hyphens.",
        )
        .into());
    }
    let catalog: Vec<SkillCatalogEntry> = body.skill_catalog.iter().map(Into::into).collect();
    let attached: Vec<AttachedSkill> = body.attached_skills.iter().map(Into::into).collect();
    skill::validate_catalog(&catalog, state.config.morpheus_skill_max_catalog_entries)?;
    skill::validate_attached(&attached, state.config.morpheus_skill_max_catalog_entries)?;
    for entry in &attached {
        skill::validate_body(&entry.body, state.config.morpheus_skill_max_body_chars)?;
        skill::verify_body(&entry.body, &entry.fingerprint)?;
    }

    persistence::get_conversation(&pool, owner, conversation_id).await?;
    let queued = persistence::queued_turn_count(&pool, conversation_id).await?;
    if queued >= i64::from(state.config.morpheus_queue_max_per_conversation) {
        return Err(
            MorpheusError::Conflict("There are too many queued messages.".to_string()).into(),
        );
    }

    let attached_names: std::collections::HashSet<&str> =
        attached.iter().map(|skill| skill.name.as_str()).collect();
    let mut snapshots: Vec<SkillSnapshot> = catalog
        .iter()
        .map(|entry| SkillSnapshot {
            name: entry.name.clone(),
            description: entry.description.clone(),
            fingerprint: entry.fingerprint.clone(),
            attached: attached_names.contains(entry.name.as_str()),
        })
        .collect();
    for entry in &attached {
        if !snapshots.iter().any(|snapshot| snapshot.name == entry.name) {
            snapshots.push(SkillSnapshot {
                name: entry.name.clone(),
                description: "Explicitly attached skill".to_string(),
                fingerprint: entry.fingerprint.clone(),
                attached: true,
            });
        }
    }

    let (user, _agent, turn) = persistence::create_turn_with_metadata(
        &pool,
        owner,
        conversation_id,
        content,
        body.client_message_id.trim(),
        command_name,
        &snapshots,
    )
    .await?;

    for entry in &attached {
        let provider_call_id = format!("attached:{}", entry.name);
        if let Ok(load) = persistence::create_skill_load(
            &pool,
            turn.id,
            &provider_call_id,
            &entry.name,
            &entry.fingerprint,
            "attached",
            state.config.morpheus_skill_request_timeout_seconds,
        )
        .await
        {
            let _ = persistence::complete_skill_load(&pool, turn.id, load.id, &entry.body).await;
        }
    }

    scheduler::kick(state.clone(), conversation_id);

    let queue_position = if turn.status == "queued" {
        queued + 1
    } else {
        0
    };
    Ok((
        StatusCode::ACCEPTED,
        Json(SendMessageResponse {
            message: user.into(),
            turn: turn.into(),
            queue_position,
        }),
    ))
}
