//! Provider failure injection for the rig-backed runtime (SC-005, FR-007).

#[path = "morpheus_rig_common.rs"]
mod fixtures;

use futures::StreamExt;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use obolargus_core::morpheus::error::ErrorCode;
use obolargus_server::morpheus::runtime::RigRuntime;

const CASES: &[(u16, ErrorCode)] = &[
    (401, ErrorCode::ProviderAuth),
    (403, ErrorCode::ProviderAuth),
    (429, ErrorCode::ProviderRateLimited),
    (408, ErrorCode::ProviderTimeout),
    (504, ErrorCode::ProviderTimeout),
    (500, ErrorCode::ProviderUnavailable),
    (400, ErrorCode::ProviderCapability),
    (422, ErrorCode::ProviderCapability),
    (413, ErrorCode::ContextOverflow),
];

#[tokio::test]
async fn completion_failures_keep_the_typed_error_categories() {
    for (status, expected) in CASES {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(*status).set_body_json(json!({
                "error": {"message": "provider failure"}
            })))
            .mount(&server)
            .await;
        let runtime = RigRuntime::new(&fixtures::config(&server.uri())).expect("runtime");
        let error = runtime
            .complete(&json!([{"role": "user", "content": "hi"}]), 100)
            .await
            .expect_err("failure");
        assert_eq!(error.code(), *expected, "status {status}");
        assert!(!error.user_message().is_empty(), "status {status}");
        assert!(
            !format!("{error}").contains("test-key"),
            "credentials must not leak: status {status}"
        );
    }
}

#[tokio::test]
async fn a_malformed_stream_becomes_an_actionable_error() {
    let server = MockServer::start().await;
    fixtures::mock_chat_completions(&server, 200, "data: {nope}\n\n".to_string()).await;
    let runtime = RigRuntime::new(&fixtures::config(&server.uri())).expect("runtime");
    let mut stream = runtime
        .chat(&json!([{"role": "user", "content": "hi"}]), None, false)
        .expect("chat");
    let mut failed = false;
    while let Some(event) = stream.next().await {
        if let Err(error) = event {
            assert!(!error.user_message().is_empty());
            failed = true;
            break;
        }
    }
    assert!(failed, "a malformed stream must report a failure");
}

#[tokio::test]
async fn a_context_overflow_failure_is_recognized_for_recovery() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(413).set_body_json(json!({
            "error": {"message": "maximum context length exceeded"}
        })))
        .mount(&server)
        .await;
    let runtime = RigRuntime::new(&fixtures::config(&server.uri())).expect("runtime");
    let error = runtime
        .complete(&json!([{"role": "user", "content": "hi"}]), 100)
        .await
        .expect_err("overflow");
    assert!(obolargus_server::morpheus::rig_errors::is_context_overflow(
        &error
    ));
}
