//! Morpheus HTTP routes.

pub mod approvals;
pub mod catalog;
pub mod compactions;
pub mod conversations;
pub mod events;
pub mod messages;
pub mod skill_loads;
pub mod status;
pub mod surfaces;
pub mod turns;

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use utoipa::ToSchema;
use uuid::Uuid;

use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};
use obolargus_core::morpheus::model::{
    ApprovalRecord, CompactionRecord, ConversationRecord, ConversationSummaryRecord, MessageRecord,
    ObservationRecord, SkillLoadRecord, StepRecord, SurfaceActionRecord, SurfaceRecord,
    SurfaceRevisionRecord, ToolCallRecord, TurnRecord, TurnSkillRecord, UiActionRecord,
    UsageRecord,
};
use obolargus_core::morpheus::persistence;
use obolargus_core::morpheus::surfaces::SurfaceProfile;
use obolargus_core::morpheus::usage::{context_ceiling, estimate_text};

use crate::AppState;

/// API result alias.
pub type ApiResult<T> = Result<Json<T>, ApiError>;

pub use crate::routes::{ApiError as ErrorBody, ErrorEnvelope};

/// API failure.
#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: String,
    message: String,
}

impl ApiError {
    /// Builds an API failure.
    pub fn new(status: StatusCode, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
        }
    }

    /// Feature disabled.
    pub fn disabled() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "morpheus_disabled",
            "Morpheus is not enabled for this deployment.",
        )
    }

    /// Missing database.
    pub fn no_pool() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "internal_error",
            "The workspace database is not available.",
        )
    }
}

impl From<MorpheusError> for ApiError {
    fn from(error: MorpheusError) -> Self {
        let status = match error.code() {
            ErrorCode::Validation => StatusCode::BAD_REQUEST,
            ErrorCode::NotFound => StatusCode::NOT_FOUND,
            ErrorCode::Conflict => StatusCode::CONFLICT,
            ErrorCode::Limit | ErrorCode::QueueFull => StatusCode::CONFLICT,
            ErrorCode::ProviderRateLimited => StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::ProviderUnavailable
            | ErrorCode::ProviderAuth
            | ErrorCode::ProviderCapability => StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::ProviderTimeout => StatusCode::GATEWAY_TIMEOUT,
            ErrorCode::ApprovalExpired | ErrorCode::ApprovalDenied => StatusCode::CONFLICT,
            ErrorCode::InvalidSurface
            | ErrorCode::InvalidAction
            | ErrorCode::SurfaceTooLarge
            | ErrorCode::SurfaceUnsafe => StatusCode::BAD_REQUEST,
            ErrorCode::StaleSurface
            | ErrorCode::ContinueRequired
            | ErrorCode::SurfaceUnavailable
            | ErrorCode::IdempotencyConflict
            | ErrorCode::CompactionUnavailable
            | ErrorCode::CompactionBusy
            | ErrorCode::ContextOverflow
            | ErrorCode::ContextWindowUnknown
            | ErrorCode::SkillLoadConflict => StatusCode::CONFLICT,
            ErrorCode::SkillTooLarge | ErrorCode::SkillCatalogTooLarge => {
                StatusCode::PAYLOAD_TOO_LARGE
            }
            ErrorCode::SkillChanged => StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::SkillUnavailable
            | ErrorCode::SkillLoadNotFound
            | ErrorCode::ToolInvalidArguments
            | ErrorCode::CaptureDenied
            | ErrorCode::CaptureWrongSurface
            | ErrorCode::ObservationRejected
            | ErrorCode::ActionRejected => StatusCode::BAD_REQUEST,
            ErrorCode::TurnLimit => StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::Interrupted => StatusCode::CONFLICT,
            ErrorCode::ProviderBadResponse => StatusCode::BAD_GATEWAY,
            ErrorCode::ToolTimeout => StatusCode::GATEWAY_TIMEOUT,
            ErrorCode::CompactionFailed | ErrorCode::AnswerTruncated => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
            ErrorCode::Infrastructure => StatusCode::INTERNAL_SERVER_ERROR,
            // Unknown future variants are server-side unless explicitly
            // classified above; never silently downgrade them to a 4xx.
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self::new(status, error.code().as_str(), error.user_message())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ErrorEnvelope {
                error: ErrorBody {
                    code: self.code,
                    message: self.message,
                    details: None,
                },
            }),
        )
            .into_response()
    }
}

/// Rejects requests when the feature is disabled.
pub fn require_enabled(state: &AppState) -> Result<(), ApiError> {
    if state.config.morpheus_enabled {
        Ok(())
    } else {
        Err(ApiError::disabled())
    }
}

/// Returns the database pool or a 503.
pub fn require_pool(state: &AppState) -> Result<sqlx::PgPool, ApiError> {
    state.pool.clone().ok_or_else(ApiError::no_pool)
}

/// Conversation summary view.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ConversationSummaryView {
    /// Id.
    pub id: Uuid,
    /// Title.
    pub title: String,
    /// Preview.
    pub preview: String,
    /// Message count.
    pub message_count: i64,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Last activity.
    pub updated_at: DateTime<Utc>,
}

impl From<ConversationSummaryRecord> for ConversationSummaryView {
    fn from(record: ConversationSummaryRecord) -> Self {
        Self {
            id: record.id,
            title: record.title,
            preview: record.preview,
            message_count: record.message_count,
            created_at: record.created_at,
            updated_at: record.updated_at,
        }
    }
}

/// Builds a summary from a fresh conversation.
pub fn conversation_summary(record: &ConversationRecord) -> ConversationSummaryView {
    ConversationSummaryView {
        id: record.id,
        title: record.title.clone(),
        preview: String::new(),
        message_count: 0,
        created_at: record.created_at,
        updated_at: record.updated_at,
    }
}

/// Message view.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct MessageView {
    /// Id.
    pub id: Uuid,
    /// Conversation id.
    pub conversation_id: Uuid,
    /// Transcript sequence.
    pub seq: i64,
    /// Role.
    pub role: String,
    /// Status.
    pub status: String,
    /// Content.
    pub content: String,
    /// Message kind (`text` or `surface_action`).
    pub kind: String,
    /// Redacted public metadata.
    #[schema(value_type = Object)]
    pub metadata: Value,
    /// Whether context was trimmed.
    pub context_trimmed: bool,
    /// Error.
    pub error: Option<ErrorBody>,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Updated.
    pub updated_at: DateTime<Utc>,
    /// Completed.
    pub completed_at: Option<DateTime<Utc>>,
}

impl From<MessageRecord> for MessageView {
    fn from(record: MessageRecord) -> Self {
        let error = record.error_code.clone().map(|code| ErrorBody {
            code,
            message: record
                .error_message
                .clone()
                .unwrap_or_else(|| "Something went wrong.".to_string()),
            details: None,
        });
        Self {
            id: record.id,
            conversation_id: record.conversation_id,
            seq: record.seq,
            role: record.role,
            status: record.status,
            content: record.content,
            kind: record.kind,
            metadata: record.metadata,
            context_trimmed: record.context_trimmed,
            error,
            created_at: record.created_at,
            updated_at: record.updated_at,
            completed_at: record.completed_at,
        }
    }
}

/// Turn summary view.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TurnSummaryView {
    /// Id.
    pub id: Uuid,
    /// Conversation id.
    pub conversation_id: Uuid,
    /// Status.
    pub status: String,
    /// Attempt.
    pub attempt: i32,
    /// Retry parent.
    pub retry_of: Option<Uuid>,
    /// User message.
    pub user_message_id: Uuid,
    /// Agent message.
    pub agent_message_id: Uuid,
    /// Steps used.
    pub step_count: i32,
    /// Limit reached.
    pub limit_reached: Option<String>,
    /// Error.
    pub error: Option<ErrorBody>,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Started.
    pub started_at: Option<DateTime<Utc>>,
    /// Ended.
    pub ended_at: Option<DateTime<Utc>>,
}

impl From<TurnRecord> for TurnSummaryView {
    fn from(record: TurnRecord) -> Self {
        let error = record.error_code.clone().map(|code| ErrorBody {
            code,
            message: record
                .error_message
                .clone()
                .unwrap_or_else(|| "Something went wrong.".to_string()),
            details: None,
        });
        Self {
            id: record.id,
            conversation_id: record.conversation_id,
            status: record.status,
            attempt: record.attempt,
            retry_of: record.retry_of,
            user_message_id: record.user_message_id,
            agent_message_id: record.agent_message_id,
            step_count: record.step_count,
            limit_reached: record.limit_reached,
            error,
            created_at: record.created_at,
            started_at: record.started_at,
            ended_at: record.ended_at,
        }
    }
}

/// Checkpoint projection.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CompactionView {
    /// Compaction id.
    pub id: Uuid,
    /// Conversation id.
    pub conversation_id: Uuid,
    /// Triggering turn.
    pub turn_id: Option<Uuid>,
    /// `automatic`, `manual`, or `overflow`.
    pub trigger: String,
    /// Lifecycle state.
    pub status: String,
    /// Summary model.
    pub model: String,
    /// Structured summary.
    pub summary: Option<String>,
    /// First retained user-message sequence.
    pub boundary_seq: Option<i64>,
    /// Last covered sequence.
    pub covered_through_seq: Option<i64>,
    /// Estimate before.
    pub estimated_tokens_before: Option<i32>,
    /// Estimate after.
    pub estimated_tokens_after: Option<i32>,
    /// Summary input tokens.
    pub provider_input_tokens: Option<i32>,
    /// Summary output tokens.
    pub provider_output_tokens: Option<i32>,
    /// Failure.
    pub error: Option<ErrorBody>,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Started.
    pub started_at: Option<DateTime<Utc>>,
    /// Completed.
    pub completed_at: Option<DateTime<Utc>>,
}

impl From<CompactionRecord> for CompactionView {
    fn from(record: CompactionRecord) -> Self {
        let error = record.error_code.clone().map(|code| ErrorBody {
            code,
            message: record
                .error_message
                .clone()
                .unwrap_or_else(|| "Compaction failed.".to_string()),
            details: None,
        });
        Self {
            id: record.id,
            conversation_id: record.conversation_id,
            turn_id: record.turn_id,
            trigger: record.trigger,
            status: record.status,
            model: record.model,
            summary: record.summary,
            boundary_seq: record.boundary_seq,
            covered_through_seq: record.covered_through_seq,
            estimated_tokens_before: record.estimated_tokens_before,
            estimated_tokens_after: record.estimated_tokens_after,
            provider_input_tokens: record.provider_input_tokens,
            provider_output_tokens: record.provider_output_tokens,
            error,
            created_at: record.created_at,
            started_at: record.started_at,
            completed_at: record.completed_at,
        }
    }
}

/// Context-usage projection.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ContextUsageView {
    /// Provider-reported prompt footprint.
    pub measured_tokens: i64,
    /// Estimated content since the anchor.
    pub estimated_tokens: i64,
    /// Total estimate.
    pub total_tokens: i64,
    /// Known window.
    pub window_tokens: Option<usize>,
    /// Usable ceiling.
    pub ceiling_tokens: Option<usize>,
    /// Reserved headroom.
    pub reserve_tokens: usize,
    /// Percentage of the ceiling.
    pub percentage: Option<f64>,
    /// Whether the window is known.
    pub known_window: bool,
    /// `provider` or `estimate`.
    pub source: String,
}

/// Builds the context-usage view for a conversation projection.
pub async fn context_usage_view(
    state: &AppState,
    pool: &sqlx::PgPool,
    conversation_id: Uuid,
    messages: &[MessageRecord],
) -> Result<ContextUsageView, MorpheusError> {
    let usage =
        persistence::latest_usage(pool, conversation_id, &state.config.morpheus_model).await?;
    build_context_usage_view(state, usage.as_ref(), messages)
}

fn build_context_usage_view(
    state: &AppState,
    usage: Option<&UsageRecord>,
    messages: &[MessageRecord],
) -> Result<ContextUsageView, MorpheusError> {
    let measured = usage
        .map(|record| {
            let reported = record.total_tokens as i64;
            if reported > 0 {
                reported
            } else {
                record.input_tokens as i64
                    + record.output_tokens as i64
                    + record.reasoning_tokens as i64
            }
        })
        .unwrap_or(0)
        .max(0);
    let estimated_content: i64 = messages
        .iter()
        .filter(|message| usage.is_none_or(|record| message.created_at > record.created_at))
        .map(|message| estimate_text(&message.content) as i64)
        .sum();
    let total = measured.saturating_add(estimated_content);
    let window = state.config.morpheus_context_window_tokens;
    let ceiling = context_ceiling(
        window,
        state.config.morpheus_context_reserve_share,
        state.config.morpheus_context_reserve_min_tokens,
        state.config.morpheus_max_tokens as usize,
    );
    let reserve = window.saturating_sub(ceiling.unwrap_or(window));
    let percentage = ceiling.map(|ceiling| {
        if ceiling == 0 {
            0.0
        } else {
            ((total as f64 / ceiling as f64) * 100.0 * 100.0).round() / 100.0
        }
    });
    Ok(ContextUsageView {
        measured_tokens: measured,
        estimated_tokens: estimated_content,
        total_tokens: total,
        window_tokens: (window > 0).then_some(window),
        ceiling_tokens: ceiling,
        reserve_tokens: reserve,
        percentage,
        known_window: ceiling.is_some(),
        source: if measured > 0 { "provider" } else { "estimate" }.to_string(),
    })
}

/// Turn-skill metadata view.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SkillView {
    /// Lowercase hyphenated name.
    pub name: String,
    /// Catalog description.
    pub description: String,
    /// Body fingerprint.
    pub fingerprint: String,
    /// Explicitly attached.
    pub attached: bool,
}

impl From<TurnSkillRecord> for SkillView {
    fn from(record: TurnSkillRecord) -> Self {
        Self {
            name: record.skill_name,
            description: record.description,
            fingerprint: record.fingerprint,
            attached: record.attached,
        }
    }
}

/// Turn-scoped skill load view; never includes the body.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SkillLoadView {
    /// Load id.
    pub id: Uuid,
    /// Turn id.
    pub turn_id: Uuid,
    /// Skill name.
    pub skill_name: String,
    /// Expected body fingerprint.
    pub fingerprint: String,
    /// `automatic` or `attached`.
    pub trigger: String,
    /// Lifecycle state.
    pub status: String,
    /// Failure.
    pub error: Option<ErrorBody>,
    /// Request instant.
    pub requested_at: DateTime<Utc>,
    /// Browser response instant.
    pub responded_at: Option<DateTime<Utc>>,
    /// Terminal instant.
    pub completed_at: Option<DateTime<Utc>>,
}

impl From<SkillLoadRecord> for SkillLoadView {
    fn from(record: SkillLoadRecord) -> Self {
        Self {
            id: record.id,
            turn_id: record.turn_id,
            skill_name: record.skill_name,
            fingerprint: record.fingerprint,
            trigger: record.trigger,
            status: record.status,
            error: record.error_code.map(|code| ErrorBody {
                code,
                message: record
                    .error_message
                    .unwrap_or_else(|| "The skill is not available.".to_string()),
                details: None,
            }),
            requested_at: record.requested_at,
            responded_at: record.responded_at,
            completed_at: record.completed_at,
        }
    }
}

/// Step view.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StepView {
    /// Id.
    pub id: Uuid,
    /// Sequence.
    pub seq: i32,
    /// Kind.
    pub kind: String,
    /// Status.
    pub status: String,
    /// Summary.
    pub summary: String,
    /// Related id.
    pub ref_id: Option<Uuid>,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Completed.
    pub completed_at: Option<DateTime<Utc>>,
}

impl From<StepRecord> for StepView {
    fn from(record: StepRecord) -> Self {
        Self {
            id: record.id,
            seq: record.seq,
            kind: record.kind,
            status: record.status,
            summary: record.summary,
            ref_id: record.ref_id,
            created_at: record.created_at,
            completed_at: record.completed_at,
        }
    }
}

/// Tool call view.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ToolCallView {
    /// Id.
    pub id: Uuid,
    /// Tool id.
    pub tool_id: String,
    /// Risk.
    pub risk: String,
    /// Redacted arguments summary.
    pub arguments_summary: String,
    /// Status.
    pub status: String,
    /// Tool-call kind.
    pub kind: String,
    /// Surface id for surface tool calls.
    pub surface_id: Option<Uuid>,
    /// Result summary.
    pub result_summary: Option<String>,
    /// Truncated.
    pub result_truncated: bool,
    /// Error.
    pub error: Option<ErrorBody>,
    /// Approval id.
    pub approval_id: Option<Uuid>,
    /// Started.
    pub started_at: Option<DateTime<Utc>>,
    /// Completed.
    pub completed_at: Option<DateTime<Utc>>,
}

impl From<ToolCallRecord> for ToolCallView {
    fn from(record: ToolCallRecord) -> Self {
        let error = record.error_code.clone().map(|code| ErrorBody {
            code,
            message: record.error_message.clone().unwrap_or_default(),
            details: None,
        });
        Self {
            id: record.id,
            tool_id: record.tool_id,
            risk: record.risk,
            arguments_summary: record.arguments_summary,
            status: record.status,
            kind: record.kind,
            surface_id: record.surface_id,
            result_summary: record.result_summary,
            result_truncated: record.result_truncated,
            error,
            approval_id: record.approval_id,
            started_at: record.started_at,
            completed_at: record.completed_at,
        }
    }
}

/// A rendered surface with its current revision.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SurfaceView {
    /// Id.
    pub id: Uuid,
    /// Conversation id.
    pub conversation_id: Uuid,
    /// Owning message.
    pub message_id: Uuid,
    /// Producing turn.
    pub turn_id: Uuid,
    /// Last updating turn.
    pub updated_by_turn_id: Option<Uuid>,
    /// Catalog version.
    pub catalog_version: String,
    /// Catalog fingerprint.
    pub catalog_fingerprint: String,
    /// Title.
    pub title: String,
    /// Order within the message.
    pub position: i32,
    /// Anchor key.
    pub key: Option<String>,
    /// Lifecycle status.
    pub status: String,
    /// Current revision.
    pub revision: i32,
    /// Validated component tree.
    #[schema(value_type = Object)]
    pub components: Value,
    /// Agent-authored data model.
    #[schema(value_type = Object)]
    pub data: Value,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Updated.
    pub updated_at: DateTime<Utc>,
}

impl From<(SurfaceRecord, SurfaceRevisionRecord)> for SurfaceView {
    fn from((surface, revision): (SurfaceRecord, SurfaceRevisionRecord)) -> Self {
        Self {
            id: surface.id,
            conversation_id: surface.conversation_id,
            message_id: surface.message_id,
            turn_id: surface.turn_id,
            updated_by_turn_id: surface.updated_by_turn_id,
            catalog_version: surface.catalog_version,
            catalog_fingerprint: surface.catalog_fingerprint,
            title: surface.title,
            position: surface.position,
            key: surface.provider_key,
            status: surface.status,
            revision: surface.current_revision,
            components: revision.components,
            data: revision.data,
            created_at: surface.created_at,
            updated_at: surface.updated_at,
        }
    }
}

/// A user action submitted from a surface.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SurfaceActionView {
    /// Id.
    pub id: Uuid,
    /// Surface id.
    pub surface_id: Uuid,
    /// Conversation id.
    pub conversation_id: Uuid,
    /// Revision seen by the user.
    pub surface_revision: i32,
    /// User message created for the action.
    pub message_id: Uuid,
    /// Created turn.
    pub turn_id: Option<Uuid>,
    /// Originating component.
    pub component_id: String,
    /// Action name.
    pub action: String,
    /// `action` or `continue`.
    pub mode: String,
    /// Redacted summary.
    pub values_summary: String,
    /// Status.
    pub status: String,
    /// Error.
    pub error: Option<ErrorBody>,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Completed.
    pub completed_at: Option<DateTime<Utc>>,
}

impl From<SurfaceActionRecord> for SurfaceActionView {
    fn from(record: SurfaceActionRecord) -> Self {
        let error = record.error_code.clone().map(|code| ErrorBody {
            code,
            message: record.error_message.clone().unwrap_or_default(),
            details: None,
        });
        Self {
            id: record.id,
            surface_id: record.surface_id,
            conversation_id: record.conversation_id,
            surface_revision: record.surface_revision,
            message_id: record.message_id,
            turn_id: record.turn_id,
            component_id: record.component_id,
            action: record.action_name,
            mode: record.mode,
            values_summary: record.values_summary,
            status: record.status,
            error,
            created_at: record.created_at,
            completed_at: record.completed_at,
        }
    }
}

/// One catalog component summary.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SurfaceComponentView {
    /// Type.
    #[serde(rename = "type")]
    pub component_type: String,
    /// Display name.
    pub display_name: String,
    /// Description.
    pub description: String,
    /// Category.
    pub category: String,
    /// Side-effect class.
    pub side_effect: String,
    /// Resource class.
    pub resource: String,
    /// Required adapters.
    pub required_adapters: Vec<String>,
    /// Optional adapters.
    pub optional_adapters: Vec<String>,
}

impl From<&SurfaceProfile> for SurfaceComponentView {
    fn from(profile: &SurfaceProfile) -> Self {
        Self {
            component_type: profile.component_type.clone(),
            display_name: profile.display_name.clone(),
            description: profile.description.clone(),
            category: profile.category.clone(),
            side_effect: profile.side_effect.clone(),
            resource: profile.resource.clone(),
            required_adapters: profile.required_adapters.clone(),
            optional_adapters: profile.optional_adapters.clone(),
        }
    }
}

/// One excluded component.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SurfaceExcludedView {
    /// Type.
    #[serde(rename = "type")]
    pub component_type: String,
    /// Exclusion reason.
    pub reason: String,
}

/// Surface capability summary.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SurfaceCatalogView {
    /// Catalog version.
    pub version: String,
    /// Fingerprint.
    pub fingerprint: String,
    /// Enabled adapter ids.
    pub adapters: Vec<String>,
    /// Enabled components.
    pub enabled: Vec<SurfaceComponentView>,
    /// Excluded components.
    pub excluded: Vec<SurfaceExcludedView>,
}

/// UI action view.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct UiActionView {
    /// Id.
    pub id: Uuid,
    /// Kind.
    pub kind: String,
    /// Target ref.
    pub target_ref: Option<String>,
    /// Target label.
    pub target_label: String,
    /// Value summary.
    pub value_summary: Option<String>,
    /// Status.
    pub status: String,
    /// Result summary.
    pub result_summary: Option<String>,
    /// Error.
    pub error: Option<ErrorBody>,
    /// Approval id.
    pub approval_id: Option<Uuid>,
    /// Started.
    pub started_at: Option<DateTime<Utc>>,
    /// Completed.
    pub completed_at: Option<DateTime<Utc>>,
}

impl From<UiActionRecord> for UiActionView {
    fn from(record: UiActionRecord) -> Self {
        let error = record.error_code.clone().map(|code| ErrorBody {
            code,
            message: String::new(),
            details: None,
        });
        Self {
            id: record.id,
            kind: record.kind,
            target_ref: record.target_ref,
            target_label: record.target_label,
            value_summary: record.value_summary,
            status: record.status,
            result_summary: record.result_summary,
            error,
            approval_id: record.approval_id,
            started_at: record.started_at,
            completed_at: record.completed_at,
        }
    }
}

/// Observation metadata (never image bytes).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ObservationView {
    /// Id.
    pub id: Uuid,
    /// Captured at.
    pub captured_at: Option<DateTime<Utc>>,
    /// Width.
    pub width: Option<i32>,
    /// Height.
    pub height: Option<i32>,
    /// Elements.
    pub element_count: i32,
    /// Masks.
    pub mask_count: i32,
    /// Whether the image was discarded.
    pub deleted: bool,
}

impl From<ObservationRecord> for ObservationView {
    fn from(record: ObservationRecord) -> Self {
        Self {
            id: record.id,
            captured_at: record.captured_at,
            width: record.width,
            height: record.height,
            element_count: record.element_count,
            mask_count: record.mask_count,
            deleted: record.image.is_none(),
        }
    }
}

/// Approval view.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ApprovalView {
    /// Id.
    pub id: Uuid,
    /// Action kind.
    pub action_kind: String,
    /// Action id.
    pub action_id: Uuid,
    /// Status.
    pub status: String,
    /// Decision mode.
    pub decision_mode: Option<String>,
    /// Expiry.
    pub expires_at: DateTime<Utc>,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Decided.
    pub decided_at: Option<DateTime<Utc>>,
}

impl From<ApprovalRecord> for ApprovalView {
    fn from(record: ApprovalRecord) -> Self {
        Self {
            id: record.id,
            action_kind: record.action_kind,
            action_id: record.action_id,
            status: record.status,
            decision_mode: record.decision_mode,
            expires_at: record.expires_at,
            created_at: record.created_at,
            decided_at: record.decided_at,
        }
    }
}

/// JSON error used by SSE preflight failures.
pub fn error_json(code: &str, message: &str) -> Value {
    json!({ "error": { "code": code, "message": message } })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn api_errors_map_every_morpheus_code() {
        let cases = [
            (ErrorCode::Validation, StatusCode::BAD_REQUEST),
            (ErrorCode::NotFound, StatusCode::NOT_FOUND),
            (ErrorCode::Conflict, StatusCode::CONFLICT),
            (ErrorCode::Limit, StatusCode::CONFLICT),
            (ErrorCode::QueueFull, StatusCode::CONFLICT),
            (
                ErrorCode::ProviderRateLimited,
                StatusCode::TOO_MANY_REQUESTS,
            ),
            (
                ErrorCode::ProviderUnavailable,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (ErrorCode::ProviderAuth, StatusCode::SERVICE_UNAVAILABLE),
            (
                ErrorCode::ProviderCapability,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (ErrorCode::ProviderTimeout, StatusCode::GATEWAY_TIMEOUT),
            (ErrorCode::ApprovalExpired, StatusCode::CONFLICT),
            (ErrorCode::ApprovalDenied, StatusCode::CONFLICT),
            (ErrorCode::Infrastructure, StatusCode::INTERNAL_SERVER_ERROR),
            (ErrorCode::ToolFailed, StatusCode::INTERNAL_SERVER_ERROR),
            (ErrorCode::CompactionUnavailable, StatusCode::CONFLICT),
            (ErrorCode::CompactionBusy, StatusCode::CONFLICT),
            (ErrorCode::ContextOverflow, StatusCode::CONFLICT),
            (ErrorCode::ContextWindowUnknown, StatusCode::CONFLICT),
            (ErrorCode::SkillLoadConflict, StatusCode::CONFLICT),
            (ErrorCode::SkillTooLarge, StatusCode::PAYLOAD_TOO_LARGE),
            (
                ErrorCode::SkillCatalogTooLarge,
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (ErrorCode::SkillChanged, StatusCode::UNPROCESSABLE_ENTITY),
            (ErrorCode::SkillUnavailable, StatusCode::BAD_REQUEST),
            (ErrorCode::SkillLoadNotFound, StatusCode::BAD_REQUEST),
        ];
        for (code, status) in cases {
            let error = ApiError::from(MorpheusError::provider(code, "detail"));
            assert_eq!(error.status, status, "{}", code.as_str());
            assert_eq!(error.code, code.as_str());
        }
    }

    #[test]
    fn context_usage_uses_provider_anchors_and_estimates_without_one() {
        let state = crate::AppState::new(
            crate::config::AppConfig {
                morpheus_context_window_tokens: 0,
                ..crate::config::AppConfig::default()
            },
            None,
        )
        .expect("state");
        let message = MessageRecord {
            id: uuid::Uuid::new_v4(),
            conversation_id: uuid::Uuid::new_v4(),
            seq: 1,
            role: "user".to_string(),
            status: "complete".to_string(),
            content: "hello world".to_string(),
            kind: "text".to_string(),
            metadata: serde_json::json!({}),
            client_message_id: None,
            error_code: None,
            error_message: None,
            context_trimmed: false,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
            completed_at: Some(chrono::Utc::now()),
        };
        let estimated = build_context_usage_view(&state, None, std::slice::from_ref(&message))
            .expect("estimated");
        assert_eq!(estimated.source, "estimate");
        assert!(!estimated.known_window);
        assert!(estimated.estimated_tokens > 0);
        assert_eq!(estimated.percentage, None);

        let usage = UsageRecord {
            id: uuid::Uuid::new_v4(),
            conversation_id: message.conversation_id,
            turn_id: uuid::Uuid::new_v4(),
            message_id: message.id,
            provider_call_index: 1,
            model: "test".to_string(),
            input_tokens: 10,
            cached_tokens: 2,
            output_tokens: 3,
            reasoning_tokens: 1,
            total_tokens: 16,
            raw: serde_json::json!({}),
            created_at: chrono::Utc::now(),
        };
        let measured = build_context_usage_view(&state, Some(&usage), &[]).expect("measured");
        assert_eq!(measured.source, "provider");
        assert_eq!(measured.measured_tokens, 16);
        assert_eq!(measured.total_tokens, 16);
    }

    #[test]
    fn disabled_and_no_pool_errors_have_stable_wire_codes() {
        let disabled = ApiError::disabled();
        assert_eq!(disabled.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(disabled.code, "morpheus_disabled");

        let no_pool = ApiError::no_pool();
        assert_eq!(no_pool.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(no_pool.code, "internal_error");
    }
}
