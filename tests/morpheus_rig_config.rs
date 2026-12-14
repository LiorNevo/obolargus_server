//! Configuration and status behavior of the rig-backed runtime (FR-003, SC-003).

#[path = "morpheus_rig_common.rs"]
mod fixtures;

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use obolargus_server::config::AppConfig;
use obolargus_server::morpheus::runtime::RigRuntime;
use obolargus_server::{AppState, router};

async fn body_json(response: axum::response::Response) -> Value {
    serde_json::from_slice(
        &response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes(),
    )
    .expect("json")
}

#[test]
fn existing_config_selects_the_text_and_vision_models() {
    let mut config = fixtures::config("http://127.0.0.1:9");
    config.morpheus_model = "alternative-model".to_string();
    config.morpheus_vision_model = "vision-model".to_string();
    let runtime = RigRuntime::new(&config).expect("runtime");
    assert_eq!(runtime.text_model(), "alternative-model");
    assert_eq!(runtime.vision_model(), "vision-model");
}

#[test]
fn an_empty_vision_model_falls_back_to_the_text_model() {
    let mut config = fixtures::config("http://127.0.0.1:9");
    config.morpheus_vision_model = String::new();
    let runtime = RigRuntime::new(&config).expect("runtime");
    assert_eq!(runtime.vision_model(), runtime.text_model());
}

#[tokio::test]
async fn a_config_only_model_change_reaches_the_wire() {
    let server = MockServer::start().await;
    fixtures::mock_chat_completions(&server, 200, fixtures::answer_stream("ok")).await;
    let mut config = fixtures::config(&server.uri());
    config.morpheus_model = "another-compatible-model".to_string();
    let runtime = RigRuntime::new(&config).expect("runtime");
    let mut stream = runtime
        .chat(&json!([{"role": "user", "content": "hi"}]), None, false)
        .expect("chat");
    let _ = futures::StreamExt::next(&mut stream).await;
    let requests = server.received_requests().await.expect("requests");
    let body: Value = serde_json::from_slice(&requests[0].body).expect("json body");
    assert_eq!(body["model"], json!("another-compatible-model"));
}

#[tokio::test]
async fn the_status_surface_reports_the_configured_model() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": [{"id": "auto"}]})))
        .mount(&server)
        .await;
    let config = AppConfig {
        morpheus_enabled: true,
        morpheus_provider_label: "OmniRoute".to_string(),
        ..fixtures::config(&server.uri())
    };
    let app = router(AppState::new(config, None).expect("state"));
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/morpheus/status")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("status");
    assert_eq!(response.status(), 200);
    let body = body_json(response).await;
    assert_eq!(body["provider"], json!("OmniRoute"));
    assert_eq!(body["model"], json!("auto"));
    assert_eq!(body["available"], json!(true));
}
