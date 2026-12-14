//! Adapter from rig's relayed completion stream to Morpheus turn events.
//!
//! Morpheus owns persistence and SSE projection; this adapter only translates
//! rig's streamed parts into the typed events the turn engine consumes.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;

use futures::{Stream, StreamExt, stream::unfold};
use serde_json::{Value, json};

use rig::completion::message::AssistantContent;
use rig::error::ErrorReport;
use rig::streaming::{Item, PartKind, Relayed, StreamEvent as RigEvent};

use obolargus_core::morpheus::error::MorpheusError;

use crate::morpheus::rig_errors::classify_report;

/// A tool-call fragment carried by a stream delta.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolCallDelta {
    /// Index within the assistant message.
    pub index: usize,
    /// Provider tool-call id, present on the first fragment.
    pub id: Option<String>,
    /// Function name, present on the first fragment.
    pub name: Option<String>,
    /// JSON argument fragment.
    pub arguments: Option<String>,
}

/// One decoded turn event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEvent {
    /// Answer content.
    Content(String),
    /// A tool-call fragment.
    ToolCall(ToolCallDelta),
    /// Provider finish reason.
    FinishReason(String),
    /// Usage-only payload.
    Usage(Value),
    /// End marker.
    Done,
}

/// A stream of turn events, ready for the engine's flush loop.
pub type RuntimeStream = Pin<Box<dyn Stream<Item = Result<StreamEvent, MorpheusError>> + Send>>;

type Relay = Pin<Box<dyn Stream<Item = Result<Relayed, ErrorReport>> + Send>>;

struct AdaptState {
    relay: Relay,
    pending: VecDeque<Result<StreamEvent, MorpheusError>>,
    calls: HashMap<usize, String>,
    done_emitted: bool,
    ended: bool,
}

/// Wraps rig's completion stream as Morpheus turn events.
pub fn adapt(stream: rig::streaming::CompletionStream) -> RuntimeStream {
    let state = AdaptState {
        relay: stream.into_relay(),
        pending: VecDeque::new(),
        calls: HashMap::new(),
        done_emitted: false,
        ended: false,
    };
    Box::pin(unfold(state, next_event))
}

async fn next_event(
    mut state: AdaptState,
) -> Option<(Result<StreamEvent, MorpheusError>, AdaptState)> {
    loop {
        if let Some(event) = state.pending.pop_front() {
            return Some((event, state));
        }
        if state.ended {
            return None;
        }
        match state.relay.next().await {
            Some(Ok(Relayed::Origin(_))) => {}
            Some(Ok(Relayed::Usage(usage))) => {
                state
                    .pending
                    .push_back(Ok(StreamEvent::Usage(usage_value(&usage))));
            }
            Some(Ok(Relayed::Item(Item::Event(event)))) => {
                push_rig_event(&mut state, event);
            }
            Some(Ok(Relayed::Item(Item::Unknown(_)))) => {}
            Some(Ok(Relayed::Done(response))) => {
                state
                    .pending
                    .push_back(Ok(StreamEvent::Usage(usage_value(&response.usage))));
                state.pending.push_back(Ok(StreamEvent::Done));
                state.done_emitted = true;
                state.ended = true;
            }
            Some(Err(report)) => {
                state.pending.push_back(Err(classify_report(&report)));
                state.ended = true;
            }
            None => {
                if !state.done_emitted {
                    state.pending.push_back(Ok(StreamEvent::Done));
                    state.done_emitted = true;
                }
                state.ended = true;
            }
        }
    }
}

fn push_rig_event(state: &mut AdaptState, event: RigEvent) {
    match event {
        RigEvent::Text { text, .. } => {
            state.pending.push_back(Ok(StreamEvent::Content(text)));
        }
        RigEvent::Start {
            part,
            kind: PartKind::ToolCall,
            name,
        } => {
            let index = part.index();
            let id = format!("rig-call-{index}");
            state.calls.insert(index, id.clone());
            state
                .pending
                .push_back(Ok(StreamEvent::ToolCall(ToolCallDelta {
                    index,
                    id: Some(id),
                    name: name.map(|name| name.as_str().to_string()),
                    arguments: None,
                })));
        }
        RigEvent::Arguments {
            part,
            json: fragment,
        } => {
            let index = part.index();
            let id = state
                .calls
                .entry(index)
                .or_insert_with(|| format!("rig-call-{index}"))
                .clone();
            state
                .pending
                .push_back(Ok(StreamEvent::ToolCall(ToolCallDelta {
                    index,
                    id: Some(id),
                    name: None,
                    arguments: Some(fragment),
                })));
        }
        RigEvent::End {
            part,
            content: AssistantContent::ToolCall(call),
        } => {
            state.calls.insert(part.index(), call.id.wire().to_string());
            state
                .pending
                .push_back(Ok(StreamEvent::ToolCall(ToolCallDelta {
                    index: part.index(),
                    id: Some(call.id.wire().to_string()),
                    name: None,
                    arguments: None,
                })));
        }
        RigEvent::Reasoning { .. } | RigEvent::Start { .. } | RigEvent::End { .. } => {}
    }
}

fn usage_value(usage: &rig::completion::Usage) -> Value {
    json!({
        "prompt_tokens": usage.input_tokens,
        "completion_tokens": usage.output_tokens,
        "total_tokens": usage.total_tokens,
        "prompt_tokens_details": {"cached_tokens": usage.cached_input_tokens},
        "completion_tokens_details": {"reasoning_tokens": usage.reasoning_tokens},
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_value_keeps_openai_field_names() {
        let usage = rig::completion::Usage::new()
            .input_tokens(12)
            .output_tokens(4)
            .total_tokens(16);
        let value = usage_value(&usage);
        assert_eq!(value["prompt_tokens"], json!(12));
        assert_eq!(value["completion_tokens"], json!(4));
        assert_eq!(value["total_tokens"], json!(16));
    }

    #[test]
    fn text_and_argument_fragments_are_forwarded_in_order() {
        let mut state = AdaptState {
            relay: Box::pin(futures::stream::empty()),
            pending: VecDeque::new(),
            calls: HashMap::new(),
            done_emitted: false,
            ended: false,
        };
        push_rig_event(
            &mut state,
            RigEvent::Text {
                part: rig::streaming::Part::new(0),
                text: "Hel".to_string(),
            },
        );
        push_rig_event(
            &mut state,
            RigEvent::Arguments {
                part: rig::streaming::Part::new(1),
                json: "{\"query\":".to_string(),
            },
        );
        let Ok(StreamEvent::Content(text)) = state.pending.pop_front().expect("text") else {
            panic!("expected content");
        };
        assert_eq!(text, "Hel");
        let Ok(StreamEvent::ToolCall(delta)) = state.pending.pop_front().expect("arguments") else {
            panic!("expected a tool-call delta");
        };
        assert_eq!(delta.index, 1);
        assert_eq!(delta.arguments.as_deref(), Some("{\"query\":"));
    }

    #[tokio::test]
    async fn a_relayed_failure_becomes_a_typed_morpheus_error() {
        use rig::error::ErrorKind;
        let report = ErrorReport::new(ErrorKind::Http, "connection refused");
        let state = AdaptState {
            relay: Box::pin(futures::stream::iter([Err(report)])),
            pending: VecDeque::new(),
            calls: HashMap::new(),
            done_emitted: false,
            ended: false,
        };
        let (event, _) = next_event(state).await.expect("error event");
        let error = event.expect_err("classified failure");
        assert_eq!(
            error.code(),
            obolargus_core::morpheus::error::ErrorCode::ProviderBadResponse
        );
    }

    #[test]
    fn tool_call_start_carries_index_id_and_name() {
        let mut state = AdaptState {
            relay: Box::pin(futures::stream::empty()),
            pending: VecDeque::new(),
            calls: HashMap::new(),
            done_emitted: false,
            ended: false,
        };
        let name = rig::completion::message::ToolName::new("assets__search").expect("name");
        push_rig_event(
            &mut state,
            RigEvent::Start {
                part: rig::streaming::Part::new(2),
                kind: PartKind::ToolCall,
                name: Some(name),
            },
        );
        let Ok(StreamEvent::ToolCall(delta)) = state.pending.pop_front().expect("event") else {
            panic!("expected a tool-call delta");
        };
        assert_eq!(delta.index, 2);
        assert_eq!(delta.name.as_deref(), Some("assets__search"));
        assert_eq!(delta.id.as_deref(), Some("rig-call-2"));
    }
}
