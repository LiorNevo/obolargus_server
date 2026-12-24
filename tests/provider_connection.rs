//! HTTP contract tests for Charles Schwab connection routes.
//!
//! Implements T024/T028 of `specs/049-charles-schwab-data-source/tasks.md`.

#[path = "support/schwab.rs"]
mod schwab_support;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use obolargus_core::market_data::registry::DataSourceRegistry;
use obolargus_server::config::AppConfig;
use obolargus_server::market_data_provider::schwab_oauth::{
    SchwabConnectionService, SchwabOAuthConfig,
};
use obolargus_server::{AppState, router};
use serde_json::{Value, json};
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use schwab_support::{oauth_config, temp_token_path};

fn state_with_service(service: SchwabConnectionService) -> AppState {
    let config = AppConfig {
        auth_enabled: false,
        run_scheduled_tasks: false,
        ..AppConfig::default()
    };
    AppState {
        config: config.clone(),
        pool: None,
        market_data: Arc::new(DataSourceRegistry::new(Vec::new()).expect("registry")),
        automation: Arc::new(obolargus_server::automation::state::AutomationState::new()),
        morpheus: Arc::new(
            obolargus_server::morpheus::state::MorpheusState::new(&config).expect("morpheus"),
        ),
        auth: Arc::new(obolargus_server::auth::AuthState::dev()),
        schwab_connection: Some(Arc::new(service)),
    }
}

async fn call(
    state: AppState,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    let body = if let Some(body) = body {
        builder = builder.header("content-type", "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };
    let response = router(state)
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

#[tokio::test]
async fn connection_routes_safe_status_start_complete_disconnect() {
    let server = MockServer::start().await;
    let token_path = temp_token_path("api");
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "api-access",
            "refresh_token": "api-refresh",
            "token_type": "Bearer",
            "scope": "api",
            "expires_in": 1800
        })))
        .mount(&server)
        .await;
    let config: SchwabOAuthConfig = oauth_config(&server.uri(), token_path.clone());
    let service = SchwabConnectionService::new(config).expect("service");

    let (status, body) = call(
        state_with_service(service.clone()),
        "GET",
        "/api/data-load/providers/charles_schwab/connection",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["state"], "not_connected");

    let (status, body) = call(
        state_with_service(service.clone()),
        "POST",
        "/api/data-load/providers/charles_schwab/connection/start",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let state_token = body["state"].as_str().expect("state").to_string();
    assert!(
        body["authorize_url"]
            .as_str()
            .unwrap()
            .contains("client_id=test-client")
    );

    // invalid redirect is rejected safely
    let (status, body) = call(
        state_with_service(service.clone()),
        "POST",
        "/api/data-load/providers/charles_schwab/connection/complete",
        Some(json!({"redirect_url": "https://evil.example/?code=x"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_redirect_uri");

    // use a fresh start on the service instance that owns the state
    let state = state_with_service(service.clone());
    let (_, start) = call(
        state.clone(),
        "POST",
        "/api/data-load/providers/charles_schwab/connection/start",
        None,
    )
    .await;
    let start_state = start["state"].as_str().unwrap();
    assert_ne!(start_state, state_token);
    let (status, body) = call(
        state.clone(),
        "POST",
        "/api/data-load/providers/charles_schwab/connection/complete",
        Some(json!({
            "redirect_url": format!("https://liorplayground.mooo.com/?code=a%40b&state={start_state}")
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["state"], "connected");
    assert!(!body.to_string().contains("api-access"));
    assert!(!body.to_string().contains("api-refresh"));
    assert!(body["access_token_expires_at"].as_str().is_some());

    let (status, body) = call(
        state.clone(),
        "DELETE",
        "/api/data-load/providers/charles_schwab/connection",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["state"], "not_connected");
    assert!(!token_path.exists());
}

#[tokio::test]
async fn connection_routes_without_configured_service_are_safe() {
    let config = AppConfig {
        auth_enabled: false,
        run_scheduled_tasks: false,
        ..AppConfig::default()
    };
    let state = AppState {
        config: config.clone(),
        pool: None,
        market_data: Arc::new(DataSourceRegistry::new(Vec::new()).expect("registry")),
        automation: Arc::new(obolargus_server::automation::state::AutomationState::new()),
        morpheus: Arc::new(
            obolargus_server::morpheus::state::MorpheusState::new(&config).expect("morpheus"),
        ),
        auth: Arc::new(obolargus_server::auth::AuthState::dev()),
        schwab_connection: None,
    };
    let (status, body) = call(
        state.clone(),
        "GET",
        "/api/data-load/providers/charles_schwab/connection",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["configured"], false);
    assert_eq!(body["state"], "not_connected");
    let (status, _) = call(
        state,
        "POST",
        "/api/data-load/providers/charles_schwab/connection/start",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

struct RejectVerifier;

#[tokio::test]
async fn connection_routes_map_callback_and_exchange_errors_safely() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let service =
        SchwabConnectionService::new(oauth_config(&server.uri(), temp_token_path("route-errors")))
            .expect("service");
    let state = state_with_service(service);

    let (status, start) = call(
        state.clone(),
        "POST",
        "/api/data-load/providers/charles_schwab/connection/start",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let start_state = start["state"].as_str().expect("state");
    let (status, body) = call(
        state.clone(),
        "POST",
        "/api/data-load/providers/charles_schwab/connection/complete",
        Some(json!({
            "redirect_url": format!(
                "https://liorplayground.mooo.com/?code=abc&state={start_state}"
            )
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    assert_eq!(body["error"]["code"], "oauth_exchange_failed");

    let base = "/api/data-load/providers/charles_schwab/connection/complete";
    let cases = [
        ("https://liorplayground.mooo.com/?code=abc", "invalid_state"),
        (
            "https://liorplayground.mooo.com/?state=abc",
            "oauth_callback_error",
        ),
        (
            "https://liorplayground.mooo.com/?error=access_denied&state=abc",
            "oauth_callback_error",
        ),
        (
            "https://liorplayground.mooo.com/?code=abc&state=unknown",
            "invalid_state",
        ),
    ];
    for (redirect_url, code) in cases {
        let (status, body) = call(
            state.clone(),
            "POST",
            base,
            Some(json!({ "redirect_url": redirect_url })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{redirect_url}: {body}");
        assert_eq!(body["error"]["code"], code, "{redirect_url}");
    }
}

#[async_trait::async_trait]
impl obolargus_server::auth::google::GoogleVerifier for RejectVerifier {
    async fn verify(
        &self,
        _id_token: &str,
    ) -> Result<
        obolargus_server::auth::google::VerifiedGoogleIdentity,
        obolargus_server::auth::google::GoogleAuthError,
    > {
        Err(obolargus_server::auth::google::GoogleAuthError::InvalidCredential("unused".into()))
    }
}

#[tokio::test]
async fn non_primary_owner_cannot_mutate_connection() {
    use axum::Json;
    use axum::extract::{Extension, State};
    use obolargus_server::auth::{AuthSettings, AuthState, AuthUser};
    use obolargus_server::routes::provider_connection::{
        CompleteConnectionBody, complete_connection, disconnect_connection, start_connection,
    };

    let server = MockServer::start().await;
    let service =
        SchwabConnectionService::new(oauth_config(&server.uri(), temp_token_path("non-primary")))
            .expect("service");
    let settings = AuthSettings {
        enabled: true,
        google_client_id: "test".into(),
        allowed_emails: ["reader@example.com".to_string()].into_iter().collect(),
        primary_owner_email: "owner@example.com".into(),
        jwt_secret: "test-secret-that-is-at-least-32-bytes".into(),
        access_ttl_minutes: 15,
        refresh_ttl_days: 7,
    };
    let auth = Arc::new(AuthState::new_in_memory(settings, Arc::new(RejectVerifier)));
    let config = AppConfig::default();
    let state = AppState {
        config: config.clone(),
        pool: None,
        market_data: Arc::new(DataSourceRegistry::new(Vec::new()).expect("registry")),
        automation: Arc::new(obolargus_server::automation::state::AutomationState::new()),
        morpheus: Arc::new(
            obolargus_server::morpheus::state::MorpheusState::new(&config).expect("morpheus"),
        ),
        auth,
        schwab_connection: Some(Arc::new(service)),
    };
    let reader = AuthUser {
        actor_id: "reader".into(),
        owner_id: "reader".into(),
        email: "reader@example.com".into(),
    };
    let (status, _) = start_connection(State(state.clone()), Extension(reader.clone()))
        .await
        .expect_err("forbidden start");
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = complete_connection(
        State(state.clone()),
        Extension(reader.clone()),
        Json(CompleteConnectionBody {
            redirect_url: "https://liorplayground.mooo.com/?code=x".into(),
        }),
    )
    .await
    .expect_err("forbidden complete");
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = disconnect_connection(State(state), Extension(reader))
        .await
        .expect_err("forbidden disconnect");
    assert_eq!(status, StatusCode::FORBIDDEN);
}
