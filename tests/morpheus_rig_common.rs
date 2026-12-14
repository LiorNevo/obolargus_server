//! Shared fixtures for the rig-backed Morpheus test suites.
//!
//! Include with `#[path = "morpheus_rig_common.rs"] mod fixtures;` from a
//! sibling integration test. The gateway mocks keep the pinned OpenAI-compatible
//! wire shape: `/v1/chat/completions` and `/v1/models`.

#![allow(dead_code)]

use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use obolargus_server::config::AppConfig;

/// Builds a Morpheus-enabled configuration pointed at a wiremock gateway.
pub fn config(base_url: &str) -> AppConfig {
    AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{base_url}/v1"),
        morpheus_actor_id: "rig-owner".to_string(),
        ..AppConfig::default()
    }
}

/// One streamed answer fragment in the provider's SSE shape.
pub fn sse_content(text: &str) -> String {
    format!(
        "data: {}\n\n",
        json!({ "choices": [{ "delta": { "content": text } }] })
    )
}

/// One tool-call fragment in the provider's SSE shape.
pub fn sse_tool_call(index: u64, id: &str, name: &str, arguments: &str) -> String {
    format!(
        "data: {}\n\n",
        json!({
            "choices": [{
                "delta": {
                    "tool_calls": [{
                        "index": index,
                        "id": id,
                        "function": { "name": name, "arguments": arguments }
                    }]
                }
            }]
        })
    )
}

/// A usage-only final chunk, as requested by `stream_options.include_usage`.
pub fn sse_usage(input: u64, output: u64) -> String {
    format!(
        "data: {}\n\n",
        json!({
            "choices": [],
            "usage": {
                "prompt_tokens": input,
                "completion_tokens": output,
                "total_tokens": input + output
            }
        })
    )
}

/// The end marker of the stream.
pub fn sse_done() -> String {
    "data: [DONE]\n\n".to_string()
}

/// A complete answer stream made of fragments.
pub fn answer_stream(text: &str) -> String {
    format!("{}{}{}", sse_content(text), sse_usage(12, 4), sse_done())
}

/// Mounts a streaming chat-completions response on the gateway mock.
pub async fn mock_chat_completions(server: &MockServer, status: u16, body: String) {
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(status)
                .set_body_raw(body.as_bytes().to_vec(), "text/event-stream"),
        )
        .mount(server)
        .await;
}

/// Mounts a models-listing response used by the status probe.
pub async fn mock_models(server: &MockServer, status: u16, body: Value) {
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .mount(server)
        .await;
}
