//! Provider behavior used by compaction and overflow recovery.

use futures::StreamExt;
use serde_json::json;

use obolargus_core::morpheus::error::ErrorCode;
use obolargus_core::morpheus::usage::parse_usage;
use obolargus_server::config::AppConfig;
use obolargus_server::morpheus::compaction::OVERFLOW_TARGETS;
use obolargus_server::morpheus::rig_errors::is_context_overflow;
use obolargus_server::morpheus::rig_stream::StreamEvent;
use obolargus_server::morpheus::runtime::RigRuntime;

#[path = "morpheus_rig_common.rs"]
mod fixtures;

fn config(base: &str) -> AppConfig {
    AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{base}/v1"),
        morpheus_compaction_timeout_seconds: 1,
        ..AppConfig::default()
    }
}

fn summary_text() -> String {
    [
        "## Objective",
        "- x",
        "## Requirements",
        "- x",
        "## Decisions",
        "- x",
        "## Work State",
        "### Completed",
        "- x",
        "### Active",
        "- x",
        "### Blocked",
        "- x",
        "## Next Move",
        "- x",
        "## Relevant Workspace Context",
        "- x",
        "## Important Constraints",
        "- x",
    ]
    .join("\n")
}

#[tokio::test]
async fn complete_returns_text_and_usage() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"content": summary_text()}}],
            "usage": {
                "prompt_tokens": 120,
                "completion_tokens": 40,
                "total_tokens": 160,
                "prompt_tokens_details": {"cached_tokens": 20}
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let runtime = RigRuntime::new(&config(&server.uri())).expect("runtime");
    let completion = runtime
        .complete(&json!([{"role": "system", "content": "summarize"}]), 500)
        .await
        .expect("completion");
    assert!(completion.text.contains("## Objective"));
    let usage = completion.usage.expect("usage");
    assert_eq!(usage.input_tokens, 120);
    assert_eq!(usage.cached_tokens, 20);
    assert_eq!(usage.output_tokens, 40);
}

#[tokio::test]
async fn an_empty_summary_is_a_provider_error() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"content": ""}}]
        })))
        .mount(&server)
        .await;
    let runtime = RigRuntime::new(&config(&server.uri())).expect("runtime");
    let error = runtime
        .complete(&json!([{"role": "system", "content": "x"}]), 100)
        .await
        .expect_err("empty");
    assert_eq!(error.code(), ErrorCode::ProviderBadResponse);
}

#[test]
fn overflow_classification_matches_common_provider_messages() {
    for detail in [
        "This model's maximum context length is 8192 tokens",
        "the prompt is too long",
        "request too large for the model",
        "exceeds the maximum number of tokens",
    ] {
        let error =
            obolargus_core::morpheus::error::MorpheusError::provider(ErrorCode::Validation, detail);
        assert!(is_context_overflow(&error), "{detail}");
    }
    let unrelated = obolargus_core::morpheus::error::MorpheusError::provider(
        ErrorCode::Validation,
        "invalid api key",
    );
    assert!(!is_context_overflow(&unrelated));
}

#[tokio::test]
async fn streaming_usage_is_normalized() {
    let server = wiremock::MockServer::start().await;
    fixtures::mock_chat_completions(
        &server,
        200,
        format!("{}{}", fixtures::sse_usage(10, 2), fixtures::sse_done()),
    )
    .await;
    let runtime = RigRuntime::new(&fixtures::config(&server.uri())).expect("runtime");
    let events: Vec<_> = runtime
        .chat(&json!([{"role": "user", "content": "hi"}]), None, false)
        .expect("chat")
        .collect()
        .await;
    let usage = events
        .into_iter()
        .find_map(|event| match event.expect("event") {
            StreamEvent::Usage(value) => Some(value),
            _ => None,
        })
        .expect("usage event");
    let parsed = parse_usage(&usage).expect("parsed");
    assert_eq!(parsed.total_tokens, 12);
}

#[test]
fn overflow_targets_are_bounded_and_descending() {
    assert_eq!(OVERFLOW_TARGETS, [0.85, 0.70, 0.50, 0.35]);
    assert!(OVERFLOW_TARGETS.windows(2).all(|pair| pair[0] > pair[1]));
}
