//! Charles Schwab OAuth flow integration tests.
//!
//! Implements T023 of `specs/049-charles-schwab-data-source/tasks.md`.

#[path = "support/schwab.rs"]
mod schwab_support;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use chrono::{Duration as ChronoDuration, Utc};
use obolargus_core::market_data::provider::SourceConnectionState;
use obolargus_server::market_data_provider::schwab_oauth::{
    SchwabConnectionService, connection_status_for_path, core_connection_status,
};
use serde_json::json;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use schwab_support::{oauth_config, seed_connected_token, seed_token_with_expiry, temp_token_path};

fn token_body(access: &str, refresh: &str) -> serde_json::Value {
    json!({
        "access_token": access,
        "refresh_token": refresh,
        "token_type": "Bearer",
        "scope": "api",
        "expires_in": 1800
    })
}

#[tokio::test]
async fn connect_flow_rejects_bad_state_and_completes_with_exact_redirect() {
    let server = MockServer::start().await;
    let token_path = temp_token_path("oauth-flow");
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .and(header(
            "authorization",
            format!(
                "Basic {}",
                base64::Engine::encode(
                    &base64::engine::general_purpose::STANDARD,
                    "test-client:test-secret"
                )
            ),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(token_body("access-1", "refresh-1")))
        .expect(1)
        .mount(&server)
        .await;
    let service = SchwabConnectionService::new(oauth_config(&server.uri(), token_path.clone()))
        .expect("service");
    assert_eq!(service.status().state, SourceConnectionState::NotConnected);

    let start = service.start("owner").expect("start");
    assert!(
        start
            .authorize_url
            .contains("redirect_uri=https%3A%2F%2Fliorplayground.mooo.com")
    );
    // wrong actor cannot consume the pending flow
    let err = service
        .complete(
            "other",
            &format!(
                "https://liorplayground.mooo.com/?code=abc&state={}",
                start.state
            ),
        )
        .await
        .expect_err("wrong actor");
    assert!(matches!(
        err,
        obolargus_core::market_data::error::MarketDataProviderError::InvalidInput(_)
    ));
    // wrong origin fails before consume
    let err = service
        .complete(
            "owner",
            &format!("https://evil.example/?code=abc&state={}", start.state),
        )
        .await
        .expect_err("wrong origin");
    assert!(matches!(
        err,
        obolargus_core::market_data::error::MarketDataProviderError::InvalidInput(_)
    ));
    let status = service
        .complete(
            "owner",
            &format!(
                "https://liorplayground.mooo.com/?code=abc%40def&state={}&session=s",
                start.state
            ),
        )
        .await
        .expect("complete");
    assert_eq!(status.state, SourceConnectionState::Connected);
    let stored = fs::read_to_string(&token_path).unwrap();
    assert!(stored.contains("access-1"));
    let mode = fs::metadata(&token_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
}

#[tokio::test]
async fn expired_access_token_refreshes_rotates_and_persists() {
    let server = MockServer::start().await;
    let token_path = temp_token_path("oauth-refresh");
    seed_token_with_expiry(
        &token_path,
        "old-access",
        "old-refresh",
        Utc::now() - ChronoDuration::minutes(5),
        Utc::now() + ChronoDuration::days(7),
    );
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(token_body("new-access", "new-refresh")),
        )
        .expect(1)
        .mount(&server)
        .await;
    let service = SchwabConnectionService::new(oauth_config(&server.uri(), token_path.clone()))
        .expect("service");
    let (a, b) = tokio::join!(service.access_token(), service.access_token());
    assert_eq!(a.expect("a"), "new-access");
    assert_eq!(b.expect("b"), "new-access");
    let status = connection_status_for_path(&token_path, true);
    assert_eq!(status.state, SourceConnectionState::Connected);
    let stored = fs::read_to_string(&token_path).unwrap();
    assert!(stored.contains("new-refresh"));
    assert!(!stored.contains("old-refresh"));
}

#[tokio::test]
async fn invalid_grant_marks_reconnect_required_and_clears_tokens() {
    let server = MockServer::start().await;
    let token_path = temp_token_path("oauth-invalid");
    seed_token_with_expiry(
        &token_path,
        "old-access",
        "bad-refresh",
        Utc::now() - ChronoDuration::minutes(5),
        Utc::now() + ChronoDuration::days(7),
    );
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(400).set_body_string("{\"error\":\"invalid_grant\"}"))
        .mount(&server)
        .await;
    let service = SchwabConnectionService::new(oauth_config(&server.uri(), token_path.clone()))
        .expect("service");
    let err = service.access_token().await.expect_err("invalid grant");
    assert!(matches!(
        err,
        obolargus_core::market_data::error::MarketDataProviderError::Unauthorized(_)
    ));
    let status = connection_status_for_path(&token_path, true);
    assert_eq!(status.state, SourceConnectionState::ReconnectRequired);
    let stored = fs::read_to_string(&token_path).unwrap();
    assert!(!stored.contains("old-access"));
    assert!(!stored.contains("bad-refresh"));
    let core = core_connection_status(&token_path, true);
    assert!(!core.is_ready());
}

#[tokio::test]
async fn transient_refresh_failure_keeps_tokens_and_disconnect_removes_file() {
    let server = MockServer::start().await;
    let token_path = temp_token_path("oauth-transient");
    seed_token_with_expiry(
        &token_path,
        "old-access",
        "refresh",
        Utc::now() - ChronoDuration::minutes(5),
        Utc::now() + ChronoDuration::days(7),
    );
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let service = SchwabConnectionService::new(oauth_config(&server.uri(), token_path.clone()))
        .expect("service");
    let err = service.access_token().await.expect_err("transient");
    assert!(matches!(
        err,
        obolargus_core::market_data::error::MarketDataProviderError::Transient(_)
    ));
    let stored = fs::read_to_string(&token_path).unwrap();
    assert!(stored.contains("refresh"));
    let status = service.disconnect().expect("disconnect");
    assert_eq!(status.state, SourceConnectionState::NotConnected);
    assert!(!token_path.exists());
}

#[tokio::test]
async fn expired_refresh_token_requires_reconnect_without_upstream_call() {
    let server = MockServer::start().await;
    let token_path = temp_token_path("oauth-expired-refresh");
    seed_connected_token(&token_path, "a", "r");
    seed_token_with_expiry(
        &token_path,
        "a",
        "r",
        Utc::now() + ChronoDuration::minutes(10),
        Utc::now() - ChronoDuration::seconds(1),
    );
    let service = SchwabConnectionService::new(oauth_config(&server.uri(), token_path.clone()))
        .expect("service");
    let err = service.access_token().await.expect_err("expired");
    assert!(matches!(
        err,
        obolargus_core::market_data::error::MarketDataProviderError::Unauthorized(_)
    ));
    assert!(
        server
            .received_requests()
            .await
            .expect("requests")
            .is_empty()
    );
    assert_eq!(
        connection_status_for_path(&token_path, true).state,
        SourceConnectionState::ReconnectRequired
    );
    let _ = Arc::new(());
}
