//! Pin the OpenAI-compatible wire shape of the rig-backed runtime.

#[path = "morpheus_rig_common.rs"]
mod fixtures;

use futures::StreamExt;
use serde_json::{Value, json};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use obolargus_server::morpheus::rig_stream::StreamEvent;
use obolargus_server::morpheus::runtime::RigRuntime;

#[tokio::test]
async fn chat_uses_the_pinned_completions_wire() {
    let server = MockServer::start().await;
    fixtures::mock_chat_completions(&server, 200, fixtures::answer_stream("hello")).await;
    let runtime = RigRuntime::new(&fixtures::config(&server.uri())).expect("runtime");
    let messages = json!([
        {"role": "system", "content": "preamble"},
        {"role": "user", "content": "hi"}
    ]);
    let tools = json!([{
        "type": "function",
        "function": {
            "name": "assets__search",
            "description": "Search",
            "parameters": {"type": "object", "properties": {"query": {"type": "string"}}}
        }
    }]);
    let mut stream = runtime.chat(&messages, Some(tools), false).expect("chat");
    let first = stream.next().await;
    assert!(first.is_some(), "the first poll must send the request");

    let requests = server.received_requests().await.expect("provider requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method.as_str(), "POST");
    let body: Value = serde_json::from_slice(&requests[0].body).expect("json body");
    assert_eq!(body["model"], json!("auto"));
    assert_eq!(body["stream"], json!(true));
    assert_eq!(body["stream_options"], json!({"include_usage": true}));
    assert_eq!(body["temperature"], json!(0.2));
    assert_eq!(body["max_tokens"], json!(2048));
    assert_eq!(body["tool_choice"], json!("auto"));
    assert!(
        body["messages"]
            .as_array()
            .is_some_and(|items| !items.is_empty())
    );
    assert!(
        body["tools"]
            .as_array()
            .is_some_and(|items| items.len() == 1)
    );
    assert_eq!(
        body["tools"][0]["function"]["name"],
        json!("assets__search")
    );
    assert!(
        requests[0]
            .headers
            .get("authorization")
            .is_some_and(|value| value.to_str().unwrap_or_default() == "Bearer test-key")
    );
    assert!(
        matches!(
            first,
            Some(Ok(StreamEvent::Content(_)
                | StreamEvent::Usage(_)
                | StreamEvent::Done))
        ),
        "unexpected first event: {first:?}"
    );
    let events: Vec<_> = stream.collect().await;
    assert!(
        events.iter().all(|event| event.is_ok()),
        "stream must not fail: {events:?}"
    );
    let saw_text = matches!(&first, Some(Ok(StreamEvent::Content(text))) if text == "hello")
        || events.iter().any(|event| {
            matches!(
                event,
                Ok(StreamEvent::Content(text)) if text == "hello"
            )
        });
    assert!(saw_text, "stream must deliver the answer text: {events:?}");
    assert!(
        events
            .iter()
            .any(|event| matches!(event, Ok(StreamEvent::Done))),
        "stream must end with Done: first={first:?} events={events:?}"
    );
}

#[tokio::test]
async fn the_responses_route_is_never_used() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    fixtures::mock_chat_completions(&server, 200, fixtures::answer_stream("ok")).await;
    let runtime = RigRuntime::new(&fixtures::config(&server.uri())).expect("runtime");
    let mut stream = runtime
        .chat(&json!([{"role": "user", "content": "hi"}]), None, false)
        .expect("chat");
    let _ = stream.next().await;
    let requests = server.received_requests().await.expect("provider requests");
    assert!(
        requests
            .iter()
            .all(|request| request.url.path() == "/v1/chat/completions")
    );
}

#[tokio::test]
async fn status_probe_uses_the_models_endpoint() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .and(header("authorization", "Bearer test-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{"id": "auto"}],
            "object": "list"
        })))
        .mount(&server)
        .await;
    let runtime = RigRuntime::new(&fixtures::config(&server.uri())).expect("runtime");
    let listing = runtime.list_models().await.expect("models");
    assert!(listing.get("data").is_some());
}
