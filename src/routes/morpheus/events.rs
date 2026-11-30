//! Server-sent events projection for a turn.

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Extension, Path, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use serde_json::json;
use tokio::time::sleep;
use uuid::Uuid;

use obolargus_core::morpheus::persistence;
use obolargus_core::morpheus::surface_persistence;

use super::{
    ApiError, CompactionView, MessageView, SkillLoadView, SurfaceActionView, SurfaceView,
    TurnSummaryView, context_usage_view, require_enabled, require_pool,
};
use crate::AppState;
use crate::auth::AuthUser;
use crate::morpheus::state::MorpheusState;

struct StreamGuard(Arc<MorpheusState>);

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.0.release_stream();
    }
}

struct StreamState {
    app: AppState,
    pool: sqlx::PgPool,
    catalog: std::sync::Arc<obolargus_core::morpheus::tools::ToolCatalog>,
    turn_id: Uuid,
    sent_chars: usize,
    last_status: String,
    snapshot_sent: bool,
    done: bool,
    started: Instant,
    max_duration: Duration,
    poll: Duration,
    pending: VecDeque<Event>,
    pending_approvals: HashSet<Uuid>,
    last_surface_revisions: HashMap<Uuid, i32>,
    last_surface_status: HashMap<Uuid, String>,
    seen_action_ids: HashSet<Uuid>,
    seen_compaction_ids: HashSet<Uuid>,
    seen_skill_loads: HashMap<Uuid, String>,
    last_context: Option<String>,
    owner: String,
    _guard: StreamGuard,
}

impl StreamState {
    fn turn_owner(&self) -> String {
        self.owner.clone()
    }
}

async fn fill(current: &mut StreamState) {
    let Ok(turn) = persistence::get_turn(&current.pool, current.turn_id).await else {
        current.done = true;
        return;
    };
    let Ok(message) = persistence::get_turn_agent_message(&current.pool, current.turn_id).await
    else {
        current.done = true;
        return;
    };

    if !current.snapshot_sent {
        current.snapshot_sent = true;
        current.sent_chars = message.content.chars().count();
        current.last_status = turn.status.clone();
        let surfaces = surface_views(&current.pool, current.turn_id).await;
        let actions = action_views(&current.pool, current.turn_id).await;
        current.last_surface_revisions = surfaces
            .iter()
            .map(|surface| (surface.id, surface.revision))
            .collect();
        current.last_surface_status = surfaces
            .iter()
            .map(|surface| (surface.id, surface.status.clone()))
            .collect();
        current.seen_action_ids = actions.iter().map(|action| action.id).collect();
        let compactions: Vec<CompactionView> = persistence::list_compactions(
            &current.pool,
            &current.turn_owner(),
            turn.conversation_id,
            20,
        )
        .await
        .unwrap_or_default()
        .into_iter()
        .map(Into::into)
        .collect();
        current.seen_compaction_ids = compactions.iter().map(|item| item.id).collect();
        let skill_loads: Vec<SkillLoadView> =
            persistence::list_skill_loads(&current.pool, current.turn_id)
                .await
                .unwrap_or_default()
                .into_iter()
                .map(Into::into)
                .collect();
        current.seen_skill_loads = skill_loads
            .iter()
            .map(|load| (load.id, load.status.clone()))
            .collect();
        let messages = persistence::list_messages(&current.pool, turn.conversation_id, 200)
            .await
            .ok()
            .map(|(items, _)| items)
            .unwrap_or_default();
        let context_usage =
            context_usage_view(&current.app, &current.pool, turn.conversation_id, &messages)
                .await
                .ok();
        let payload = json!({
            "turn": TurnSummaryView::from(turn.clone()),
            "agent_message": MessageView::from(message),
            "surfaces": surfaces,
            "surface_actions": actions,
            "compactions": compactions,
            "context_usage": context_usage,
            "skill_loads": skill_loads,
        });
        current
            .pending
            .push_back(Event::default().event("snapshot").data(payload.to_string()));
        return;
    }

    let content_chars = message.content.chars().count();
    if content_chars > current.sent_chars {
        let delta: String = message.content.chars().skip(current.sent_chars).collect();
        current.sent_chars = content_chars;
        current.pending.push_back(
            Event::default().event("delta").data(
                json!({ "turn_id": current.turn_id, "message_id": message.id, "text": delta })
                    .to_string(),
            ),
        );
        return;
    }

    let surfaces = surface_views(&current.pool, current.turn_id).await;
    for surface in surfaces {
        let surface_id = surface.id;
        let revision = surface.revision;
        let status = surface.status.clone();
        let previous = current.last_surface_revisions.get(&surface_id).copied();
        let previous_status = current.last_surface_status.get(&surface_id).cloned();
        if status == "withdrawn" {
            if previous_status.as_deref() != Some("withdrawn") {
                current.pending.push_back(
                    Event::default().event("surface.removed").data(
                        json!({
                            "turn_id": current.turn_id,
                            "surface_id": surface_id,
                            "status": "withdrawn",
                        })
                        .to_string(),
                    ),
                );
            }
        } else if previous != Some(revision) {
            current.pending.push_back(
                Event::default().event("surface").data(
                    json!({
                        "turn_id": current.turn_id,
                        "surface": surface,
                        "revision": revision,
                        "previous_revision": previous,
                    })
                    .to_string(),
                ),
            );
        }
        current.last_surface_revisions.insert(surface_id, revision);
        current.last_surface_status.insert(surface_id, status);
    }
    let actions = action_views(&current.pool, current.turn_id).await;
    for action in actions {
        if !current.seen_action_ids.insert(action.id) {
            continue;
        }
        let message =
            persistence::get_message(&current.pool, action.conversation_id, action.message_id)
                .await
                .ok()
                .map(MessageView::from);
        current.pending.push_back(
            Event::default().event("surface.action").data(
                json!({
                    "turn_id": current.turn_id,
                    "action": action,
                    "message": message,
                })
                .to_string(),
            ),
        );
    }
    if !current.pending.is_empty() {
        return;
    }

    if let Ok(loads) = persistence::list_skill_loads(&current.pool, current.turn_id).await {
        for load in loads {
            let view = SkillLoadView::from(load);
            let previous = current.seen_skill_loads.get(&view.id).cloned();
            if previous.as_deref() == Some(view.status.as_str()) {
                continue;
            }
            let event = if view.status == "requested" {
                "skill.request"
            } else {
                "skill.resolved"
            };
            current.pending.push_back(
                Event::default().event(event).data(
                    json!({
                        "turn_id": current.turn_id,
                        "load": view,
                    })
                    .to_string(),
                ),
            );
            current.seen_skill_loads.insert(view.id, view.status);
        }
    }
    if !current.pending.is_empty() {
        return;
    }

    if let Ok(compactions) = persistence::list_compactions(
        &current.pool,
        &current.turn_owner(),
        turn.conversation_id,
        20,
    )
    .await
    {
        for compaction in compactions {
            if current.seen_compaction_ids.insert(compaction.id) {
                current.pending.push_back(
                    Event::default().event("compaction").data(
                        json!({
                            "turn_id": current.turn_id,
                            "compaction": CompactionView::from(compaction),
                        })
                        .to_string(),
                    ),
                );
            }
        }
    }
    if !current.pending.is_empty() {
        return;
    }

    if let Ok((messages, _)) =
        persistence::list_messages(&current.pool, turn.conversation_id, 200).await
        && let Ok(usage) =
            context_usage_view(&current.app, &current.pool, turn.conversation_id, &messages).await
    {
        let encoded = serde_json::to_string(&usage).unwrap_or_default();
        if current.last_context.as_deref() != Some(encoded.as_str()) {
            current.last_context = Some(encoded);
            current.pending.push_back(
                Event::default().event("context").data(
                    json!({ "turn_id": current.turn_id, "context_usage": usage }).to_string(),
                ),
            );
        }
    }
    if !current.pending.is_empty() {
        return;
    }

    let approvals = persistence::list_pending_approvals(&current.pool, current.turn_id)
        .await
        .unwrap_or_default();
    let source_surface = persistence::get_turn_user_message(&current.pool, current.turn_id)
        .await
        .ok()
        .and_then(|message| {
            if message.kind == "surface_action" {
                message
                    .metadata
                    .get("surface_id")
                    .and_then(|value| value.as_str())
                    .map(str::to_string)
            } else {
                None
            }
        });
    let pending_ids: HashSet<Uuid> = approvals.iter().map(|approval| approval.id).collect();
    if pending_ids != current.pending_approvals {
        for removed in current
            .pending_approvals
            .difference(&pending_ids)
            .copied()
            .collect::<Vec<_>>()
        {
            if let Ok(resolved) = persistence::get_approval(&current.pool, removed).await {
                current.pending.push_back(
                    Event::default().event("approval.resolved").data(
                        json!({
                            "approval_id": resolved.id,
                            "decision": resolved.status,
                            "decision_mode": resolved.decision_mode,
                            "decided_at": resolved.decided_at,
                        })
                        .to_string(),
                    ),
                );
            }
        }
        for approval in &approvals {
            let summary = if approval.action_kind == "tool" {
                persistence::get_tool_call(&current.pool, current.turn_id, approval.action_id)
                    .await
                    .ok()
                    .map(|call| {
                        let title = current
                            .catalog
                            .get(&call.tool_id)
                            .map(|spec| spec.display_name.to_string())
                            .unwrap_or_else(|| call.tool_id.clone());
                        json!({
                            "title": title,
                            "target": call.arguments_summary,
                            "risk": call.risk,
                            "surface_id": source_surface.clone(),
                        })
                    })
            } else {
                None
            };
            current.pending.push_back(
                Event::default().event("approval.request").data(
                    json!({
                        "approval": super::ApprovalView::from(approval.clone()),
                        "action_summary": summary,
                        "turn_status": "awaiting_approval",
                    })
                    .to_string(),
                ),
            );
        }
        current.pending_approvals = pending_ids;
    }
    if !current.pending.is_empty() {
        return;
    }

    if turn.status != current.last_status {
        current.last_status = turn.status.clone();
        let terminal = matches!(turn.status.as_str(), "completed" | "stopped" | "failed");
        let payload = json!({
            "turn_id": current.turn_id,
            "status": turn.status,
            "limit_reached": turn.limit_reached,
            "error": turn.error_code.map(|code| json!({
                "code": code,
                "message": turn.error_message,
            })),
        });
        current
            .pending
            .push_back(Event::default().event("status").data(payload.to_string()));
        if terminal {
            current.pending.push_back(
                Event::default()
                    .event("end")
                    .data(json!({ "turn_id": current.turn_id, "status": turn.status }).to_string()),
            );
            current.done = true;
        }
    }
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

async fn action_views(pool: &sqlx::PgPool, turn_id: Uuid) -> Vec<SurfaceActionView> {
    surface_persistence::list_surface_actions_for_turn(pool, turn_id)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(SurfaceActionView::from)
        .collect()
}

/// Streams one turn.
#[utoipa::path(
    get,
    path = "/api/morpheus/turns/{turn_id}/events",
    params(("turn_id" = Uuid, Path, description = "Turn id")),
    responses((status = 200, description = "Server-sent event stream"), (status = 404, body = super::ErrorEnvelope)),
    tag = "morpheus"
)]
pub async fn stream_events(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(turn_id): Path<Uuid>,
) -> Result<Response, ApiError> {
    require_enabled(&state)?;
    let pool = require_pool(&state)?;
    persistence::get_owned_turn(&pool, &auth.owner_id, turn_id).await?;
    let max_streams = state.config.morpheus_max_sse_streams;
    if !state.morpheus.acquire_stream(max_streams) {
        return Err(ApiError::new(
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            "Too many concurrent streams.",
        ));
    }

    let owner = auth.owner_id.clone();
    let initial = StreamState {
        app: state.clone(),
        pool,
        catalog: state.morpheus.catalog.clone(),
        turn_id,
        sent_chars: 0,
        last_status: String::new(),
        snapshot_sent: false,
        done: false,
        started: Instant::now(),
        max_duration: Duration::from_secs(state.config.morpheus_sse_max_duration_seconds.max(1)),
        poll: Duration::from_millis(state.config.morpheus_sse_poll_ms.max(100)),
        pending: VecDeque::new(),
        pending_approvals: HashSet::new(),
        last_surface_revisions: HashMap::new(),
        last_surface_status: HashMap::new(),
        seen_action_ids: HashSet::new(),
        seen_compaction_ids: HashSet::new(),
        seen_skill_loads: HashMap::new(),
        last_context: None,
        owner,
        _guard: StreamGuard(state.morpheus.clone()),
    };

    let stream = futures::stream::unfold(initial, |mut current| async move {
        loop {
            if let Some(event) = current.pending.pop_front() {
                return Some((Ok::<Event, Infallible>(event), current));
            }
            if current.done || current.started.elapsed() >= current.max_duration {
                return None;
            }
            fill(&mut current).await;
            if current.pending.is_empty() {
                sleep(current.poll).await;
            }
        }
    });

    let mut response = Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-cache"),
    );
    headers.insert(
        axum::http::header::CONNECTION,
        axum::http::HeaderValue::from_static("keep-alive"),
    );
    headers.insert(
        "x-accel-buffering",
        axum::http::HeaderValue::from_static("no"),
    );
    Ok(response)
}
