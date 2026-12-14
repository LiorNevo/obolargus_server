//! One new tool reaches the rig runtime through the existing catalog (FR-010, SC-007).

#[path = "morpheus_rig_common.rs"]
mod fixtures;

use futures::StreamExt;
use serde_json::{Value, json};
use wiremock::MockServer;

use obolargus_core::morpheus::tools::ToolCatalog;
use obolargus_server::morpheus::runtime::RigRuntime;
use obolargus_server::morpheus::tools::tools_payload;

#[tokio::test]
async fn a_catalog_tool_reaches_the_rig_request_without_runtime_changes() {
    let server = MockServer::start().await;
    fixtures::mock_chat_completions(&server, 200, fixtures::answer_stream("answered")).await;
    let catalog = ToolCatalog::new(&["assets.search".to_string()]).expect("catalog");
    let tools = tools_payload(&catalog);
    let mut runtime_tools = tools.as_array().cloned().unwrap_or_default();
    runtime_tools.push(json!({
        "type": "function",
        "function": {
            "name": "portfolio__value",
            "description": "A newly added capability",
            "parameters": {"type": "object", "properties": {}}
        }
    }));
    let runtime = RigRuntime::new(&fixtures::config(&server.uri())).expect("runtime");
    let mut stream = runtime
        .chat(
            &json!([{"role": "user", "content": "what is my portfolio worth?"}]),
            Some(Value::Array(runtime_tools)),
            false,
        )
        .expect("chat");
    let _ = stream.next().await;
    let requests = server.received_requests().await.expect("requests");
    let body: Value = serde_json::from_slice(&requests[0].body).expect("json body");
    let names: Vec<&str> = body["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect();
    assert!(names.contains(&"portfolio__value"));
    assert!(names.contains(&"assets__search"));
}
