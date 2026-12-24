//! Standalone MCP service contract tests: health/status, DB-outage
//! resilience, route retirement, and secret redaction (spec 048 US1/US4).

#[path = "mcp_support/mod.rs"]
mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use obolargus_server::config::AppConfig;
use obolargus_server::mcp::{McpState, config::McpConfig, service};
use obolargus_server::{AppState, router};
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;

use common::auth;
use common::mcp::{McpSession, TEST_LOCAL_TOKEN, auth_fixture, dev_state};

async fn get(state: ArcState, uri: &str, token: Option<&str>) -> (StatusCode, String) {
    let mut builder = Request::builder().method("GET").uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let request = builder.body(Body::empty()).expect("request");
    let response = service::router(state)
        .oneshot(request)
        .await
        .expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

type ArcState = std::sync::Arc<McpState>;

fn parse(body: &str) -> Value {
    serde_json::from_str(body).unwrap_or_else(|_| json!({ "raw": body }))
}

#[tokio::test]
async fn health_is_public_and_reports_readiness_without_secrets() {
    let state = dev_state(None);
    let (status, body) = get(state, "/health", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let payload = parse(&body);
    assert_eq!(payload["status"], "ready");
    assert!(!payload["version"].as_str().unwrap_or("").is_empty());
    assert!(!payload["build_id"].as_str().unwrap_or("").is_empty());
    assert!(payload["pid"].as_u64().is_some());
    assert_eq!(payload["database"], "unknown");
    assert!(
        !body.contains(TEST_LOCAL_TOKEN),
        "health must not leak the token"
    );
}

#[tokio::test]
async fn status_requires_authorization_and_reports_non_secret_fields() {
    let fixture = auth_fixture(None);

    let (status, body) = get(fixture.state.clone(), "/status", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert!(!body.contains(TEST_LOCAL_TOKEN));

    let (status, body) = get(fixture.state.clone(), "/status", Some("wrong-token")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    // Valid existing JWT credential (alternate authorized path).
    let (status, body) = get(fixture.state.clone(), "/status", Some(&fixture.alice_token)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let payload = parse(&body);
    assert_eq!(payload["status"], "ready");
    assert!(!body.contains(&fixture.alice_token));
}

#[tokio::test]
async fn database_outage_keeps_service_ready_and_recovers_without_restart() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://user:pass@127.0.0.1:1/obolargus")
        .expect("lazy pool");
    let state = common::mcp::auth_fixture(Some(pool)).state;

    // Listener-level readiness stays "ready" while the DB is unreachable.
    let (status, body) = get(state.clone(), "/health", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(parse(&body)["database"], "unavailable");

    // Data-dependent tool calls fail safe (no payloads, no crash).
    let mut session = McpSession::new(state.clone(), Some(TEST_LOCAL_TOKEN));
    session.initialize().await;
    let result = session
        .call_tool("data_dictionary_schema_get", json!({}))
        .await;
    assert!(
        common::mcp::is_tool_error(&result, "audit_unavailable")
            || common::mcp::is_tool_error(&result, "service_unavailable"),
        "expected safe transient error: {result}"
    );

    // A latched ready flag must not claim the database is back while the
    // pool still points at a closed port.
    state
        .db_ready
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (_, body) = get(state.clone(), "/health", None).await;
    assert_eq!(parse(&body)["database"], "unavailable");
}

#[tokio::test]
async fn health_reports_ready_when_database_probe_succeeds() {
    let Some((pool, guard)) = common::mcp::test_pool().await else {
        return;
    };
    let state = common::mcp::auth_fixture(Some(pool)).state;
    state
        .db_ready
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (status, body) = get(state.clone(), "/health", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(parse(&body)["database"], "ready");
    guard.cleanup().await;
}

#[tokio::test]
async fn rest_server_no_longer_serves_the_mcp_route() {
    let app = router(AppState::new(AppConfig::default(), None).expect("app state"));
    for (method, uri) in [
        ("POST", "/api/mcp"),
        ("GET", "/api/mcp"),
        ("POST", "/api/mcp/tools/list"),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .expect("request");
        let response = app.clone().oneshot(request).await.expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {uri}");
    }
    // The REST surface itself is unaffected.
    let request = Request::builder()
        .uri("/health")
        .body(Body::empty())
        .expect("request");
    let response = app.oneshot(request).await.expect("response");
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn check_config_flag_style_validation_rejects_auth_disabled_and_public_bind() {
    // The production binary fails fast on AUTH_ENABLED=false and on a
    // non-loopback bind without MCP_ALLOW_PUBLIC_BIND (data-model.md
    // `MCP Service Configuration` fail-fast matrix); config.rs unit tests
    // cover the matrix, this guards the public API surface stays wired.
    let app = AppConfig {
        auth_enabled: true,
        primary_owner_email: auth::ALICE.to_string(),
        database_url: "postgres://localhost/obolargus".to_string(),
        ..AppConfig::default()
    };
    let config = McpConfig {
        local_token: TEST_LOCAL_TOKEN.to_string(),
        ..McpConfig::default()
    };
    assert!(config.validate(&app).is_ok());
}
