//! Compaction orchestration.
//!
//! History is never rewritten. A checkpoint stores the summary and the first
//! user message retained verbatim; later provider calls use the latest
//! completed checkpoint plus the tail after its boundary.

use std::time::Duration;

use serde_json::json;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use obolargus_core::morpheus::compaction::{
    SUMMARY_REMINDER, render_transcript, shrink_messages, split_history, summary_prompt,
    validate_summary,
};
use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};
use obolargus_core::morpheus::model::{
    CompactionRecord, CompactionStatus, CompactionTrigger, StepKind, StepStatus,
};
use obolargus_core::morpheus::persistence;
use obolargus_core::morpheus::usage::{context_ceiling, estimate_text};

use crate::AppState;

/// Runs a manual compaction if the conversation is idle.
pub async fn run_manual(
    state: &AppState,
    pool: &sqlx::PgPool,
    owner_id: &str,
    conversation_id: Uuid,
    client_compaction_id: &str,
) -> Result<CompactionRecord, MorpheusError> {
    if !state.config.morpheus_compaction_enabled {
        return Err(MorpheusError::provider(
            ErrorCode::CompactionUnavailable,
            "compaction disabled",
        ));
    }
    persistence::get_conversation(pool, owner_id, conversation_id).await?;
    if let Some(existing) =
        persistence::find_compaction_by_client_id(pool, conversation_id, client_compaction_id)
            .await?
    {
        return Ok(existing);
    }
    if let Some(active) = persistence::active_compaction(pool, conversation_id).await? {
        crate::morpheus::scheduler::kick(state.clone(), conversation_id);
        return Ok(active);
    }
    let busy = persistence::has_active_turn(pool, conversation_id).await?
        || persistence::queued_turn_count(pool, conversation_id).await? > 0;
    if !busy {
        let (messages, _) = persistence::list_messages(pool, conversation_id, 500).await?;
        let boundary = persistence::latest_completed_compaction(pool, conversation_id)
            .await?
            .and_then(|record| record.boundary_seq);
        let messages: Vec<_> = messages
            .into_iter()
            .filter(|message| boundary.is_none_or(|boundary| message.seq >= boundary))
            .collect();
        if split_history(&messages, state.config.morpheus_compaction_keep_tokens).is_none() {
            return Err(MorpheusError::provider(
                ErrorCode::CompactionUnavailable,
                "nothing to compact",
            ));
        }
    }
    let model = summary_model(state);
    let record = persistence::create_compaction(
        pool,
        conversation_id,
        None,
        Some(client_compaction_id),
        CompactionTrigger::Manual.as_str(),
        &model,
    )
    .await?;
    // Register before returning so a queued compaction can be stopped while it
    // waits for the conversation to become idle.
    let _ = state.morpheus.register_compaction(record.id);
    crate::morpheus::scheduler::kick(state.clone(), conversation_id);
    Ok(record)
}

/// Runs a compaction the scheduler has already claimed.
pub async fn run_queued(
    state: AppState,
    pool: sqlx::PgPool,
    conversation_id: Uuid,
    compaction_id: Uuid,
) {
    let token = state.morpheus.register_compaction(compaction_id);
    let status = persistence::get_compaction(&pool, compaction_id)
        .await
        .ok()
        .flatten()
        .map(|record| record.status);
    if token.is_cancelled() || status.as_deref() != Some("running") {
        if token.is_cancelled() && status.as_deref() == Some("running") {
            let _ = persistence::set_compaction_status(
                &pool,
                compaction_id,
                CompactionStatus::Cancelled.as_str(),
                None,
                None,
            )
            .await;
        }
        state.morpheus.remove_compaction(compaction_id);
        crate::morpheus::scheduler::kick(state, conversation_id);
        return;
    }
    let _ = compact_conversation(
        &state,
        &pool,
        conversation_id,
        None,
        i64::MAX,
        CompactionTrigger::Manual,
        Some(compaction_id),
        0,
        Some(token),
    )
    .await;
    state.morpheus.remove_compaction(compaction_id);
    crate::morpheus::scheduler::kick(state, conversation_id);
}

/// Compacts automatically when the estimate reaches the ceiling.
pub async fn maybe_compact(
    state: &AppState,
    pool: &sqlx::PgPool,
    turn_id: Uuid,
    conversation_id: Uuid,
    current_user_seq: i64,
    estimated_tokens: usize,
) -> Result<bool, MorpheusError> {
    if !state.config.morpheus_compaction_enabled || !state.config.morpheus_compaction_auto {
        return Ok(false);
    }
    if persistence::has_active_compaction(pool, conversation_id).await? {
        return Ok(false);
    }
    if state.morpheus.compacted_recently(conversation_id) {
        return Ok(false);
    }
    let Some(ceiling) = ceiling(state) else {
        return Ok(false);
    };
    if estimated_tokens < ceiling {
        return Ok(false);
    }
    let outcome = compact_conversation(
        state,
        pool,
        conversation_id,
        Some(turn_id),
        current_user_seq,
        CompactionTrigger::Automatic,
        None,
        estimated_tokens.min(i32::MAX as usize) as i32,
        None,
    )
    .await;
    match outcome {
        Ok(_) => {
            state.morpheus.mark_recent_compaction(conversation_id);
            Ok(true)
        }
        Err(error) if error.code() == ErrorCode::CompactionUnavailable => Ok(false),
        Err(error) => Err(error),
    }
}

/// Forces a compaction after a provider overflow rejection.
pub async fn compact_overflow(
    state: &AppState,
    pool: &sqlx::PgPool,
    turn_id: Uuid,
    conversation_id: Uuid,
    current_user_seq: i64,
    estimated_tokens: usize,
) -> Result<CompactionRecord, MorpheusError> {
    let outcome = compact_conversation(
        state,
        pool,
        conversation_id,
        Some(turn_id),
        current_user_seq,
        CompactionTrigger::Overflow,
        None,
        estimated_tokens.min(i32::MAX as usize) as i32,
        None,
    )
    .await;
    if outcome.is_ok() {
        state.morpheus.mark_recent_compaction(conversation_id);
    }
    outcome
}

/// Retry targets used when progressively shrinking an oversized summary input.
pub const OVERFLOW_TARGETS: [f64; 4] = [0.85, 0.70, 0.50, 0.35];

/// Floor estimate below the ceiling.
fn ceiling(state: &AppState) -> Option<usize> {
    context_ceiling(
        state.config.morpheus_context_window_tokens,
        state.config.morpheus_context_reserve_share,
        state.config.morpheus_context_reserve_min_tokens,
        state.config.morpheus_max_tokens as usize,
    )
}

fn summary_model(state: &AppState) -> String {
    if state.config.morpheus_compaction_model.trim().is_empty() {
        state.morpheus.provider.text_model().to_string()
    } else {
        state.config.morpheus_compaction_model.clone()
    }
}

#[allow(clippy::too_many_arguments)]
async fn compact_conversation(
    state: &AppState,
    pool: &sqlx::PgPool,
    conversation_id: Uuid,
    turn_id: Option<Uuid>,
    before_seq: i64,
    trigger: CompactionTrigger,
    existing: Option<Uuid>,
    estimated_tokens_before: i32,
    cancel: Option<CancellationToken>,
) -> Result<CompactionRecord, MorpheusError> {
    if !state.config.morpheus_compaction_enabled {
        return Err(MorpheusError::provider(
            ErrorCode::CompactionUnavailable,
            "compaction disabled",
        ));
    }
    let model = summary_model(state);
    let compaction_id = match existing {
        Some(id) => id,
        None => {
            persistence::create_compaction(
                pool,
                conversation_id,
                turn_id,
                None,
                trigger.as_str(),
                &model,
            )
            .await?
            .id
        }
    };
    persistence::set_compaction_status(
        pool,
        compaction_id,
        CompactionStatus::Running.as_str(),
        None,
        None,
    )
    .await?;

    let result = prepare_and_summarize(
        state,
        pool,
        conversation_id,
        before_seq,
        trigger,
        estimated_tokens_before,
        cancel.as_ref(),
    )
    .await;

    match result {
        Ok(prepared) => {
            let completed = persistence::complete_compaction(
                pool,
                compaction_id,
                &prepared.summary,
                prepared.boundary_seq,
                prepared.covered_through_seq,
                estimated_tokens_before,
                prepared.estimated_after,
                prepared.provider_input_tokens,
                prepared.provider_output_tokens,
            )
            .await?;
            if !completed {
                return persistence::get_compaction(pool, compaction_id)
                    .await?
                    .ok_or_else(|| MorpheusError::NotFound("compaction".to_string()));
            }
            if let Some(turn_id) = turn_id {
                let step = persistence::insert_step(
                    pool,
                    turn_id,
                    StepKind::Compaction.as_str(),
                    StepStatus::Started.as_str(),
                    &format!("Condensed earlier conversation ({})", trigger.as_str()),
                    Some(compaction_id),
                    json!({ "trigger": trigger.as_str() }),
                )
                .await?;
                persistence::finish_step(
                    pool,
                    step.id,
                    StepStatus::Completed.as_str(),
                    "Earlier conversation condensed.",
                )
                .await?;
            }
            persistence::get_compaction(pool, compaction_id)
                .await?
                .ok_or_else(|| MorpheusError::NotFound("compaction".to_string()))
        }
        Err(error) => {
            let _ = persistence::set_compaction_status(
                pool,
                compaction_id,
                CompactionStatus::Failed.as_str(),
                Some(error.code().as_str()),
                Some(&error.user_message()),
            )
            .await;
            Err(error)
        }
    }
}

struct Prepared {
    summary: String,
    boundary_seq: i64,
    covered_through_seq: i64,
    estimated_after: i32,
    provider_input_tokens: Option<i32>,
    provider_output_tokens: Option<i32>,
}

async fn prepare_and_summarize(
    state: &AppState,
    pool: &sqlx::PgPool,
    conversation_id: Uuid,
    before_seq: i64,
    trigger: CompactionTrigger,
    estimated_tokens_before: i32,
    cancel: Option<&CancellationToken>,
) -> Result<Prepared, MorpheusError> {
    let previous = persistence::latest_completed_compaction(pool, conversation_id).await?;
    let (mut messages, _) = persistence::list_messages(pool, conversation_id, 500).await?;
    if before_seq != i64::MAX {
        messages.retain(|message| message.seq < before_seq);
    }
    if let Some(previous) = &previous
        && let Some(boundary) = previous.boundary_seq
    {
        messages.retain(|message| message.seq >= boundary);
    }
    let split = split_history(&messages, state.config.morpheus_compaction_keep_tokens).ok_or_else(
        || MorpheusError::provider(ErrorCode::CompactionUnavailable, "nothing to compact"),
    )?;
    let previous_summary = previous
        .as_ref()
        .and_then(|record| record.summary.as_deref());
    let mut summary_messages = split.summary_messages.clone();
    if trigger == CompactionTrigger::Overflow && state.config.morpheus_context_window_tokens > 0 {
        for factor in OVERFLOW_TARGETS {
            let budget = (state.config.morpheus_context_window_tokens as f64 * factor) as usize;
            let candidate = render_transcript(&summary_messages);
            if estimate_text(&candidate) <= budget {
                break;
            }
            let shrunk = shrink_messages(&summary_messages, budget);
            if shrunk.is_empty() {
                return Err(MorpheusError::provider(
                    ErrorCode::ContextOverflow,
                    "the newest exchange exceeds the context window",
                ));
            }
            summary_messages = shrunk;
        }
    }
    let mut transcript = render_transcript(&summary_messages);
    let covered_users: std::collections::HashSet<Uuid> = summary_messages
        .iter()
        .filter(|message| message.role == "user")
        .map(|message| message.id)
        .collect();
    let mut activity = String::new();
    for turn in persistence::list_turns(pool, conversation_id).await? {
        if !covered_users.contains(&turn.user_message_id) {
            continue;
        }
        for step in persistence::list_steps(pool, turn.id).await? {
            if matches!(step.kind.as_str(), "reasoning" | "skill") {
                continue;
            }
            activity.push_str(&format!("[step {}]: {}\n", step.kind, step.summary));
        }
        for call in persistence::list_tool_calls(pool, turn.id).await? {
            let result = call
                .result_summary
                .as_deref()
                .unwrap_or(&call.arguments_summary);
            activity.push_str(&format!(
                "[tool {} {}]: {}\n",
                call.tool_id,
                call.status,
                result.chars().take(400).collect::<String>()
            ));
        }
        if activity.len() > 8_000 {
            break;
        }
    }
    if !activity.trim().is_empty() {
        transcript.push_str("\n\nTool and step activity (redacted/bounded):\n");
        transcript.push_str(&activity.chars().take(8_000).collect::<String>());
    }
    let prompt = summary_prompt(&transcript, previous_summary);
    let mut payload = json!([
        { "role": "system", "content": prompt }
    ]);
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(MorpheusError::Conflict(
            "Compaction was cancelled.".to_string(),
        ));
    }
    let max_tokens = state.config.morpheus_max_tokens.max(2_048);
    let timeout_duration =
        Duration::from_secs(state.config.morpheus_compaction_timeout_seconds.max(1));
    let first = tokio::time::timeout(
        timeout_duration,
        state.morpheus.provider.complete(&payload, max_tokens),
    )
    .await
    .map_err(|_| MorpheusError::provider(ErrorCode::ProviderTimeout, "summary timeout"))??;
    let (summary, usage) = if validate_summary(&first.text) {
        (first.text, first.usage)
    } else {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(MorpheusError::Conflict(
                "Compaction was cancelled.".to_string(),
            ));
        }
        let mut retry = payload.clone();
        if let Some(items) = retry.as_array_mut() {
            items.push(json!({ "role": "user", "content": SUMMARY_REMINDER }));
        }
        payload = retry;
        let second = tokio::time::timeout(
            timeout_duration,
            state.morpheus.provider.complete(&payload, max_tokens),
        )
        .await
        .map_err(|_| MorpheusError::provider(ErrorCode::ProviderTimeout, "summary timeout"))??;
        if !validate_summary(&second.text) {
            return Err(MorpheusError::provider(
                ErrorCode::CompactionFailed,
                "summary did not match the required template",
            ));
        }
        (second.text, second.usage)
    };
    if summary.len() > state.config.morpheus_compaction_max_summary_bytes {
        return Err(MorpheusError::provider(
            ErrorCode::CompactionFailed,
            "summary exceeded the configured size",
        ));
    }
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(MorpheusError::Conflict(
            "Compaction was cancelled.".to_string(),
        ));
    }
    let estimated_after = estimate_text(&summary)
        .saturating_add(
            split
                .retained_messages
                .iter()
                .map(|message| estimate_text(&message.content))
                .sum(),
        )
        .min(i32::MAX as usize) as i32;
    let _ = (trigger, estimated_tokens_before);
    Ok(Prepared {
        summary,
        boundary_seq: split.boundary_seq,
        covered_through_seq: split.covered_through_seq,
        estimated_after,
        provider_input_tokens: usage
            .map(|usage| usage.prompt_tokens().min(i32::MAX as usize) as i32),
        provider_output_tokens: usage
            .map(|usage| usage.output_tokens.min(i32::MAX as usize) as i32),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(window: usize, summary_model: &str) -> AppState {
        let config = crate::config::AppConfig {
            morpheus_context_window_tokens: window,
            morpheus_compaction_model: summary_model.to_string(),
            morpheus_model: "conversation-model".to_string(),
            ..crate::config::AppConfig::default()
        };
        AppState::new(config, None).expect("state")
    }

    #[test]
    fn ceiling_is_unknown_without_a_window() {
        assert_eq!(ceiling(&state(0, "")), None);
        assert!(ceiling(&state(20_000, "")).is_some());
    }

    #[test]
    fn summary_model_falls_back_to_the_conversation_model() {
        assert_eq!(summary_model(&state(0, "")), "conversation-model");
        assert_eq!(summary_model(&state(0, "summary-model")), "summary-model");
    }

    #[test]
    fn overflow_targets_are_ordered_and_bounded() {
        assert_eq!(OVERFLOW_TARGETS, [0.85, 0.70, 0.50, 0.35]);
        assert!(OVERFLOW_TARGETS.windows(2).all(|pair| pair[0] > pair[1]));
    }
}
