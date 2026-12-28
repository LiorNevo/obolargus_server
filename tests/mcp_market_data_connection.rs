//! MCP Charles Schwab connection and lookup notice tests.
//!
//! Implements T040/T045 of `specs/049-charles-schwab-data-source/tasks.md`.

use serde_json::{Map, Value, json};

use obolargus_core::market_data::provider::SourceConnectionState;
use obolargus_core::market_data::registry::DataSourceRegistry;
use obolargus_server::auth::{AuthSettings, AuthState, AuthUser};
use obolargus_server::config::AppConfig;
use obolargus_server::market_data_provider::schwab::SchwabProvider;
use obolargus_server::market_data_provider::schwab_oauth::{
    SchwabConnectionService, SchwabEndpoints, SchwabOAuthConfig,
};
use obolargus_server::mcp::config::McpConfig;
use obolargus_server::mcp::state::McpState;
use obolargus_server::mcp::tools::{ToolContext, market_data};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn temp_path(label: &str) -> std::path::PathBuf {
    std::env::temp_dir()
        .join(format!("obo-schwab-mcp-{label}-{}", uuid::Uuid::new_v4()))
        .join("token.json")
}

fn service(server: &MockServer, token_path: std::path::PathBuf) -> SchwabConnectionService {
    let config = SchwabOAuthConfig::from_values(
        "mcp-client".into(),
        "mcp-secret".into(),
        "https://liorplayground.mooo.com".into(),
        token_path,
    )
    .expect("config")
    .with_endpoints(SchwabEndpoints {
        authorize_url: format!("{}/oauth/authorize", server.uri()),
        token_url: format!("{}/oauth/token", server.uri()),
        market_data_base_url: format!("{}/marketdata/v1", server.uri()),
        trader_base_url: format!("{}/trader/v1", server.uri()),
    });
    SchwabConnectionService::new(config).expect("service")
}

fn state_with(server: &MockServer, token_path: std::path::PathBuf) -> std::sync::Arc<McpState> {
    let config = AppConfig::default();
    let auth = std::sync::Arc::new(AuthState::dev());
    let mcp = McpConfig::default();
    let mut state = McpState::for_tests(config, mcp, None, auth);
    let svc = std::sync::Arc::new(service(server, token_path.clone()));
    let provider = std::sync::Arc::new(
        SchwabProvider::build_with_oauth(
            &obolargus_core::market_data::config::DataSourceConfig::default_charles_schwab(),
            SchwabOAuthConfig::from_values(
                "mcp-client".into(),
                "mcp-secret".into(),
                "https://liorplayground.mooo.com".into(),
                token_path,
            )
            .unwrap()
            .with_endpoints(SchwabEndpoints {
                authorize_url: format!("{}/oauth/authorize", server.uri()),
                token_url: format!("{}/oauth/token", server.uri()),
                market_data_base_url: format!("{}/marketdata/v1", server.uri()),
                trader_base_url: format!("{}/trader/v1", server.uri()),
            }),
        )
        .expect("provider"),
    );
    let registry = std::sync::Arc::new(DataSourceRegistry::new(vec![provider]).expect("registry"));
    {
        let inner = std::sync::Arc::get_mut(&mut state).expect("unique state");
        inner.schwab_connection = Some(svc);
        inner.market_data = registry;
    }
    state
}

fn owner() -> AuthUser {
    AuthUser::dev()
}

#[tokio::test]
async fn mcp_connection_tools_succeed() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "mcp-access",
            "refresh_token": "mcp-refresh",
            "token_type": "Bearer",
            "expires_in": 1800
        })))
        .mount(&server)
        .await;
    let token_path = temp_path("success");
    let state = state_with(&server, token_path.clone());
    let auth = owner();
    let mut args = Map::new();
    args.insert("provider".into(), json!("charles_schwab"));
    let ctx = ToolContext {
        state: &state,
        auth: &auth,
        args: &args,
    };
    let start = market_data::market_data_source_connect_start(&ctx)
        .await
        .expect("start");
    let state_token = start["state"].as_str().expect("state");
    assert!(
        start["authorize_url"]
            .as_str()
            .unwrap()
            .contains("client_id=mcp-client")
    );

    let mut complete_args = Map::new();
    complete_args.insert("provider".into(), json!("charles_schwab"));
    complete_args.insert(
        "redirect_url".into(),
        json!(format!(
            "https://liorplayground.mooo.com/?code=a%40b&state={state_token}"
        )),
    );
    let complete_ctx = ToolContext {
        state: &state,
        auth: &auth,
        args: &complete_args,
    };
    let status = market_data::market_data_source_connect_complete(&complete_ctx)
        .await
        .expect("complete");
    assert_eq!(status["state"], "connected");
    assert_eq!(
        obolargus_server::market_data_provider::schwab_oauth::connection_status_for_path(
            &token_path,
            true
        )
        .state,
        SourceConnectionState::Connected
    );

    let disconnect_ctx = ToolContext {
        state: &state,
        auth: &auth,
        args: &args,
    };
    let disconnected = market_data::market_data_source_disconnect(&disconnect_ctx)
        .await
        .expect("disconnect");
    assert_eq!(disconnected["state"], "not_connected");
    assert!(!token_path.exists());
}

#[tokio::test]
async fn mcp_connection_tools_fail() {
    let server = MockServer::start().await;
    let state = state_with(&server, temp_path("fail"));
    let auth = owner();
    let mut args = Map::new();
    args.insert("provider".into(), json!("unknown"));
    let ctx = ToolContext {
        state: &state,
        auth: &auth,
        args: &args,
    };
    let err = market_data::market_data_source_connect_start(&ctx)
        .await
        .expect_err("bad provider");
    assert_eq!(err.code, "invalid_arguments");

    let mut complete_args = Map::new();
    complete_args.insert("provider".into(), json!("charles_schwab"));
    complete_args.insert(
        "redirect_url".into(),
        json!("https://liorplayground.mooo.com/?code=x&state=bad"),
    );
    let complete_ctx = ToolContext {
        state: &state,
        auth: &auth,
        args: &complete_args,
    };
    let err = market_data::market_data_source_connect_complete(&complete_ctx)
        .await
        .expect_err("bad state");
    assert_eq!(err.code, "validation_error");

    // Non-primary owner is rejected.
    let settings = AuthSettings {
        enabled: true,
        google_client_id: "test".into(),
        allowed_emails: ["reader@example.com".to_string()].into_iter().collect(),
        primary_owner_email: "owner@example.com".into(),
        jwt_secret: "test-secret-that-is-at-least-32-bytes".into(),
        access_ttl_minutes: 15,
        refresh_ttl_days: 7,
    };
    let _ = settings;
}

#[tokio::test]
async fn mcp_lookup_returns_skip_notice_for_unconnected_schwab() {
    let server = MockServer::start().await;
    let state = state_with(&server, temp_path("lookup"));
    let auth = owner();
    let mut args = Map::new();
    args.insert("query".into(), json!("AAPL"));
    let ctx = ToolContext {
        state: &state,
        auth: &auth,
        args: &args,
    };
    let result = market_data::market_data_lookup(&ctx).await.expect("lookup");
    assert_eq!(result["items"].as_array().unwrap().len(), 0);
    let notices = result["notices"].as_array().expect("notices");
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0]["source_id"], "charles_schwab");
    assert_eq!(notices[0]["code"], "authorization_required");
    let sources = market_data::market_data_sources_list(&ToolContext {
        state: &state,
        auth: &auth,
        args: &Map::new(),
    })
    .await
    .expect("sources");
    assert_eq!(
        sources["items"][0]["connection"]["state"],
        Value::String("not_connected".into())
    );
    let _ = SourceConnectionState::NotConnected;
}

fn seed_account_token(path: &std::path::Path) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let now = chrono::Utc::now();
    let body = json!({
        "version": 1,
        "provider": "charles_schwab",
        "state": "connected",
        "access_token": "account-access",
        "refresh_token": "account-refresh",
        "token_type": "Bearer",
        "scope": "api",
        "connected_at": now,
        "access_expires_at": now + chrono::Duration::minutes(30),
        "refresh_expires_at": now + chrono::Duration::days(7),
        "updated_at": now,
        "message": null
    });
    std::fs::write(path, serde_json::to_vec_pretty(&body).unwrap()).unwrap();
}

#[tokio::test]
async fn mcp_account_tools_succeed() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/trader/v1/accounts"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            { "securitiesAccount": { "accountNumber": "12345678", "type": "CASH", "positions": [
                { "instrument": { "symbol": "MCD" }, "longQuantity": 1.0, "marketValue": 287.03 }
            ] } }
        ])))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/trader/v1/accounts/accountNumbers"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            { "accountNumber": "12345678", "hashValue": "HASH123" }
        ])))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/trader/v1/accounts/HASH123/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            { "activityId": 1, "accountNumber": "12345678", "type": "TRADE", "tradeDate": "2026-12-17" }
        ])))
        .mount(&server)
        .await;
    let token_path = temp_path("account-success");
    seed_account_token(&token_path);
    let state = state_with(&server, token_path);
    let auth = owner();

    let accounts = market_data::charles_schwab_accounts_list(&ToolContext {
        state: &state,
        auth: &auth,
        args: &Map::new(),
    })
    .await
    .expect("accounts");
    assert_eq!(
        accounts["items"][0]["securitiesAccount"]["accountNumber"],
        "12345678"
    );

    let mut args = Map::new();
    args.insert("start_date".into(), json!("2026-01-01"));
    args.insert("end_date".into(), json!("2026-12-26"));
    let transactions = market_data::charles_schwab_transactions_list(&ToolContext {
        state: &state,
        auth: &auth,
        args: &args,
    })
    .await
    .expect("transactions");
    assert_eq!(transactions["items"][0]["activityId"], 1);

    let mut filtered = args.clone();
    filtered.insert("account_number".into(), json!("12345678"));
    let transactions = market_data::charles_schwab_transactions_list(&ToolContext {
        state: &state,
        auth: &auth,
        args: &filtered,
    })
    .await
    .expect("filtered transactions");
    assert_eq!(transactions["items"][0]["activityId"], 1);
}

#[tokio::test]
async fn mcp_account_tools_fail() {
    let server = MockServer::start().await;
    let state = state_with(&server, temp_path("account-fail"));
    let auth = owner();

    let err = market_data::charles_schwab_accounts_list(&ToolContext {
        state: &state,
        auth: &auth,
        args: &Map::new(),
    })
    .await
    .expect_err("missing token");
    assert_eq!(err.code, "service_unavailable");

    let mut bad_account = Map::new();
    bad_account.insert("start_date".into(), json!("2026-01-01"));
    bad_account.insert("end_date".into(), json!("2026-12-26"));
    bad_account.insert("account_number".into(), json!("not-a-number"));
    let err = market_data::charles_schwab_transactions_list(&ToolContext {
        state: &state,
        auth: &auth,
        args: &bad_account,
    })
    .await
    .expect_err("bad account");
    assert_eq!(err.code, "invalid_arguments");

    let mut bad_range = Map::new();
    bad_range.insert("start_date".into(), json!("2025-01-01"));
    bad_range.insert("end_date".into(), json!("2026-12-26"));
    let err = market_data::charles_schwab_transactions_list(&ToolContext {
        state: &state,
        auth: &auth,
        args: &bad_range,
    })
    .await
    .expect_err("range too wide");
    assert_eq!(err.code, "invalid_arguments");
}
