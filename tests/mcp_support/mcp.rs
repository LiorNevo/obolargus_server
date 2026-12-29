//! Shared MCP test harness for the standalone service.
//!
//! `McpSession` keeps one router instance alive so the Streamable HTTP
//! session manager retains state between `initialize`, `tools/list`, and
//! `tools/call` requests. Credentials are either the dedicated local token
//! or an existing JWT access token, matching the service's authorization
//! middleware.

#![allow(dead_code)]

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use obolargus_server::auth::AuthState;
use obolargus_server::config::AppConfig;
pub use obolargus_server::mcp::config::TEST_LOCAL_TOKEN;
use obolargus_server::mcp::{McpState, service};

use super::auth;

/// A persisted test database fixture when `TEST_DATABASE_URL` is configured.
pub async fn test_pool() -> Option<(PgPool, obolargus_core::common::PoolGuard)> {
    obolargus_core::common::tx_pool().await
}

/// Auth-enabled state with Alice (primary owner) and Bob (regular user).
pub struct AuthFixture {
    /// MCP state with the optional pool wired.
    pub state: Arc<McpState>,
    /// Access token for Alice (JWT path).
    pub alice_token: String,
    /// Access token for Bob (JWT path).
    pub bob_token: String,
    /// Actor id of Alice.
    pub alice_id: Uuid,
    /// Actor id of Bob.
    pub bob_id: Uuid,
}

/// Builds an auth-enabled fixture; pass `None` for no-database tests.
pub fn auth_fixture(pool: Option<PgPool>) -> AuthFixture {
    auth_fixture_with_config(pool, AppConfig::default())
}

/// Builds an auth-enabled fixture with custom configuration.
pub fn auth_fixture_with_config(pool: Option<PgPool>, config: AppConfig) -> AuthFixture {
    let harness = auth::auth_harness_with_pool_and_config(pool, config);
    let alice = auth::seed_actor(&harness.auth, auth::ALICE, Some("alice-sub"));
    let bob = auth::seed_actor(&harness.auth, auth::BOB, Some("bob-sub"));
    let alice_token = auth::access_token(&harness.auth, &alice);
    let bob_token = auth::access_token(&harness.auth, &bob);
    AuthFixture {
        state: harness.state,
        alice_token,
        bob_token,
        alice_id: alice.id,
        bob_id: bob.id,
    }
}

/// Builds a dev/auth-disabled state with the optional pool, the fixed local
/// test token, and an empty market-data registry so tests never reach the
/// network. The production binary rejects auth-disabled startup; tests
/// construct this state directly to exercise protocol/error paths.
pub fn dev_state(pool: Option<PgPool>) -> Arc<McpState> {
    let mcp = obolargus_server::mcp::config::McpConfig {
        local_token: TEST_LOCAL_TOKEN.to_string(),
        local_actor_email: String::new(),
        ..obolargus_server::mcp::config::McpConfig::default()
    };
    McpState::for_tests(AppConfig::default(), mcp, pool, Arc::new(AuthState::dev()))
}

struct RawResponse {
    status: StatusCode,
    session_id: Option<String>,
    body: String,
}

/// One stateful Streamable HTTP MCP client against a router instance.
pub struct McpSession {
    app: axum::Router,
    token: Option<String>,
    session_id: Option<String>,
    protocol_version: Option<String>,
    next_id: i64,
}

impl McpSession {
    /// Creates a session bound to a fresh MCP router built from `state`.
    pub fn new(state: Arc<McpState>, token: Option<&str>) -> Self {
        Self {
            app: service::router(state),
            token: token.map(str::to_string),
            session_id: None,
            protocol_version: None,
            next_id: 1,
        }
    }

    /// Sends one raw JSON-RPC payload to `/api/mcp`.
    pub async fn post_raw(
        &mut self,
        payload: Value,
        include_session: bool,
    ) -> (StatusCode, Option<String>, String) {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri("/api/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json, text/event-stream")
            .header(header::HOST, "127.0.0.1");
        if let Some(token) = &self.token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        if include_session {
            if let Some(session_id) = &self.session_id {
                builder = builder.header("mcp-session-id", session_id);
            }
            if let Some(version) = &self.protocol_version {
                builder = builder.header("mcp-protocol-version", version);
            }
        }
        let request = builder
            .body(Body::from(payload.to_string()))
            .expect("request");
        let response = self.app.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let session_id = response
            .headers()
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (
            status,
            session_id,
            String::from_utf8_lossy(&bytes).into_owned(),
        )
    }

    /// Performs `initialize` and `notifications/initialized`.
    pub async fn initialize(&mut self) -> Value {
        let response = self
            .post_raw(
                json!({
                    "jsonrpc": "2.0",
                    "id": self.next_id,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-06-18",
                        "capabilities": {},
                        "clientInfo": { "name": "test", "version": "1.0" }
                    }
                }),
                false,
            )
            .await;
        assert_eq!(
            response.0,
            StatusCode::OK,
            "initialize failed: {}",
            response.2
        );
        if response.1.is_some() {
            self.session_id = response.1;
        }
        let value = parse_jsonrpc(&response.2);
        self.protocol_version = value["result"]["protocolVersion"]
            .as_str()
            .map(str::to_string)
            .or_else(|| Some("2025-06-18".to_string()));
        self.next_id += 1;
        let note = self
            .post_raw(
                json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
                true,
            )
            .await;
        assert!(
            note.0.is_success(),
            "initialized notification failed: {} {}",
            note.0,
            note.2
        );
        value
    }

    /// Sends a request with the next id and returns the parsed JSON-RPC value.
    pub async fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let (status, _, body) = self.post_raw(payload, true).await;
        assert_eq!(status, StatusCode::OK, "{method} failed: {body}");
        parse_jsonrpc(&body)
    }

    /// Calls `tools/list` and returns the tool array.
    pub async fn list_tools(&mut self) -> Vec<Value> {
        let value = self.request("tools/list", json!({})).await;
        value["result"]["tools"]
            .as_array()
            .cloned()
            .unwrap_or_else(|| panic!("tools/list missing tools: {value}"))
    }

    /// Calls `tools/call` and returns the MCP `CallToolResult` object.
    pub async fn call_tool(&mut self, name: &str, arguments: Value) -> Value {
        let value = self
            .request(
                "tools/call",
                json!({ "name": name, "arguments": arguments }),
            )
            .await;
        value["result"]
            .as_object()
            .map(|_| value["result"].clone())
            .unwrap_or_else(|| panic!("tools/call missing result for {name}: {value}"))
    }

    /// Calls a tool and extracts `structuredContent` on success.
    pub async fn call_tool_data(&mut self, name: &str, arguments: Value) -> Value {
        let result = self.call_tool(name, arguments).await;
        assert_ne!(
            result["isError"],
            json!(true),
            "tool {name} returned error: {result}"
        );
        result["structuredContent"].clone()
    }
}

/// Extracts the JSON-RPC response object from JSON or SSE response text.
pub fn parse_jsonrpc(body: &str) -> Value {
    let trimmed = body.trim();
    if trimmed.starts_with('{') {
        return serde_json::from_str(trimmed).unwrap_or_else(|_| json!({ "raw": body }));
    }
    let mut candidates = Vec::new();
    for line in trimmed.lines() {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        if let Ok(value) = serde_json::from_str::<Value>(data) {
            candidates.push(value);
        }
    }
    candidates
        .iter()
        .find(|value| value.get("result").is_some() || value.get("error").is_some())
        .cloned()
        .or_else(|| candidates.last().cloned())
        .unwrap_or_else(|| json!({ "raw": body }))
}

/// Returns true when a tool result is an error with the given stable code.
pub fn is_tool_error(result: &Value, code: &str) -> bool {
    result["isError"] == json!(true) && result["structuredContent"]["error"]["code"] == json!(code)
}

/// Seeds one asset row through the core API.
pub async fn seed_asset(pool: &PgPool, display_name: &str) -> Uuid {
    use obolargus_core::domain::asset::create::create_asset;
    use obolargus_core::domain::asset::entity::NewAsset;
    create_asset(
        pool,
        NewAsset {
            asset_type: "stock".to_string(),
            display_name: display_name.to_string(),
            currency: "USD".to_string(),
            backed_by_portfolio_id: None,
            issuer_id: None,
        },
    )
    .await
    .expect("create asset")
    .id
}

/// Seeds one portfolio row through the core API.
pub async fn seed_portfolio(pool: &PgPool, name: &str) -> Uuid {
    use obolargus_core::domain::portfolio::create::create_portfolio;
    use obolargus_core::domain::portfolio::entity::NewPortfolio;
    create_portfolio(
        pool,
        NewPortfolio {
            name: name.to_string(),
            purpose: "test".to_string(),
            created_by: "test".to_string(),
            parent_id: None,
        },
    )
    .await
    .expect("create portfolio")
    .id
}

/// Seeds a buy event to establish a positive position.
pub async fn seed_buy(pool: &PgPool, portfolio_id: Uuid, asset_id: Uuid, quantity: &str) {
    use obolargus_core::domain::event::{EventType, NewEvent, create_event};
    use obolargus_core::domain::id::{AssetId, DomainId, PortfolioId};
    use std::str::FromStr;
    let quantity = rust_decimal::Decimal::from_str(quantity).expect("decimal");
    create_event(
        pool,
        NewEvent {
            event_type: EventType::Buy,
            effective_date: chrono::NaiveDate::from_ymd_opt(2026, 1, 1).expect("date"),
            quantity_delta: quantity,
            portfolio_id: PortfolioId::from_uuid(portfolio_id),
            asset_id: AssetId::from_uuid(asset_id),
            to_portfolio_id: None,
        },
    )
    .await
    .expect("buy event");
}

/// Inserts a minimal BX Wealth root portfolio for `BX_WEALTH_OWNER_SENTINEL`.
pub async fn seed_bx_root(pool: &PgPool, portfolio_id: Uuid) {
    use obolargus_core::bx_wealth::id::BX_WEALTH_OWNER_SENTINEL;
    sqlx::query(
        "INSERT INTO bx_wealth_portfolios (portfolio_id, owner_id, node_kind, status)
         VALUES ($1, $2, 'root', 'active')",
    )
    .bind(portfolio_id)
    .bind(BX_WEALTH_OWNER_SENTINEL)
    .execute(pool)
    .await
    .expect("bx root");
}
