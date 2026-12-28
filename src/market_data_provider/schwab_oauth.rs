//! Charles Schwab OAuth token store, authorization flow, and refresh service.
//!
//! Implements `specs/049-charles-schwab-data-source/spec.md` FR-010..FR-019
//! and the contracts in `contracts/oauth-token-store.md`.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use obolargus_core::market_data::error::MarketDataProviderError;
use obolargus_core::market_data::provider::{SourceConnectionState, SourceConnectionStatus};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

/// Default registered callback URL when `CHARLES_SCHWAB_REDIRECT_URI` is unset.
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub const DEFAULT_REDIRECT_URI: &str = "https://liorplayground.mooo.com";
/// Default Schwab authorize endpoint.
pub const DEFAULT_AUTHORIZE_URL: &str = "https://api.schwabapi.com/v1/oauth/authorize";
/// Default Schwab token endpoint.
pub const DEFAULT_TOKEN_URL: &str = "https://api.schwabapi.com/v1/oauth/token";
/// Default Schwab market-data API base.
pub const DEFAULT_MARKET_DATA_BASE_URL: &str = "https://api.schwabapi.com/marketdata/v1";
/// Default Schwab trader/account API base.
pub const DEFAULT_TRADER_BASE_URL: &str = "https://api.schwabapi.com/trader/v1";
/// Provider identifier used in configuration/tool calls.
pub const PROVIDER_TYPE: &str = "charles_schwab";
/// Pending authorization flow TTL.
pub const PENDING_FLOW_TTL_SECONDS: i64 = 600;

/// Endpoint overrides (production defaults; tests point at wiremock).
#[derive(Debug, Clone)]
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub struct SchwabEndpoints {
    /// OAuth authorize endpoint.
    pub authorize_url: String,
    /// OAuth token endpoint.
    pub token_url: String,
    /// Market-data API base URL (no trailing slash).
    pub market_data_base_url: String,
    /// Trader/account API base URL (no trailing slash).
    pub trader_base_url: String,
}

impl Default for SchwabEndpoints {
    fn default() -> Self {
        Self {
            authorize_url: DEFAULT_AUTHORIZE_URL.to_string(),
            token_url: DEFAULT_TOKEN_URL.to_string(),
            market_data_base_url: DEFAULT_MARKET_DATA_BASE_URL.to_string(),
            trader_base_url: DEFAULT_TRADER_BASE_URL.to_string(),
        }
    }
}

/// Runtime OAuth configuration read from environment or explicit test values.
#[derive(Clone)]
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub struct SchwabOAuthConfig {
    /// Charles Schwab app client id.
    pub client_id: String,
    /// Charles Schwab app client secret.
    pub client_secret: String,
    /// Exact registered HTTPS callback URL.
    pub redirect_uri: String,
    /// Local token-store file path.
    pub token_file: PathBuf,
    /// Endpoint overrides.
    pub endpoints: SchwabEndpoints,
    /// HTTP timeout.
    pub timeout: Duration,
}

impl fmt::Debug for SchwabOAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchwabOAuthConfig")
            .field("client_id", &"<redacted>")
            .field("client_secret", &"<redacted>")
            .field("redirect_uri", &self.redirect_uri)
            .field("token_file", &self.token_file)
            .field("endpoints", &self.endpoints)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl SchwabOAuthConfig {
    /// Builds configuration from the process environment.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn from_env() -> Result<Self, MarketDataProviderError> {
        let client_id = std::env::var("CHARLES_SCHWAB_CLIENT_ID").unwrap_or_default();
        let client_secret = std::env::var("CHARLES_SCHWAB_CLIENT_SECRET").unwrap_or_default();
        let redirect_uri = std::env::var("CHARLES_SCHWAB_REDIRECT_URI")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_REDIRECT_URI.to_string());
        let token_override = std::env::var("CHARLES_SCHWAB_TOKEN_FILE").unwrap_or_default();
        let token_file = resolve_token_file(token_override.trim())?;
        Self::from_values(client_id, client_secret, redirect_uri, token_file)
    }

    /// Builds and validates explicit configuration.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn from_values(
        client_id: String,
        client_secret: String,
        redirect_uri: String,
        token_file: PathBuf,
    ) -> Result<Self, MarketDataProviderError> {
        if client_id.trim().is_empty() || client_secret.trim().is_empty() {
            return Err(MarketDataProviderError::Validation(
                "CHARLES_SCHWAB_CLIENT_ID and CHARLES_SCHWAB_CLIENT_SECRET are required"
                    .to_string(),
            ));
        }
        if !redirect_uri.starts_with("https://") {
            return Err(MarketDataProviderError::Validation(
                "CHARLES_SCHWAB_REDIRECT_URI must be an https:// URL".to_string(),
            ));
        }
        Ok(Self {
            client_id: client_id.trim().to_string(),
            client_secret: client_secret.trim().to_string(),
            redirect_uri,
            token_file,
            endpoints: SchwabEndpoints::default(),
            timeout: Duration::from_secs(30),
        })
    }

    /// Overrides endpoints (tests).
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn with_endpoints(mut self, endpoints: SchwabEndpoints) -> Self {
        self.endpoints = endpoints;
        self
    }

    /// Overrides HTTP timeout.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Whether both client credentials are present.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn credentials_present(&self) -> bool {
        !self.client_id.is_empty() && !self.client_secret.is_empty()
    }
}

/// Resolves the token file path (`CHARLES_SCHWAB_TOKEN_FILE` override or
/// XDG/HOME local state).
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub fn resolve_token_file(override_path: &str) -> Result<PathBuf, MarketDataProviderError> {
    if !override_path.trim().is_empty() {
        return Ok(PathBuf::from(override_path.trim()));
    }
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME")
        && !xdg.trim().is_empty()
    {
        return Ok(PathBuf::from(xdg)
            .join("obolargus")
            .join("charles-schwab-oauth.json"));
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return Ok(PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("obolargus")
            .join("charles-schwab-oauth.json"));
    }
    Err(MarketDataProviderError::Validation(
        "cannot resolve Charles Schwab token file path; set CHARLES_SCHWAB_TOKEN_FILE".to_string(),
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StoredGrantState {
    Connected,
    ReconnectRequired,
}

#[derive(Clone, Serialize, Deserialize)]
struct StoredGrant {
    version: u32,
    provider: String,
    state: StoredGrantState,
    #[serde(default)]
    access_token: Option<String>,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    token_type: Option<String>,
    #[serde(default)]
    scope: Option<String>,
    connected_at: DateTime<Utc>,
    #[serde(default)]
    access_expires_at: Option<DateTime<Utc>>,
    #[serde(default)]
    refresh_expires_at: Option<DateTime<Utc>>,
    updated_at: DateTime<Utc>,
    #[serde(default)]
    message: Option<String>,
}

impl fmt::Debug for StoredGrant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredGrant")
            .field("version", &self.version)
            .field("provider", &self.provider)
            .field("state", &self.state)
            .field("access_token", &"<redacted>")
            .field("refresh_token", &"<redacted>")
            .field("access_expires_at", &self.access_expires_at)
            .field("refresh_expires_at", &self.refresh_expires_at)
            .field("message", &self.message)
            .finish()
    }
}

/// Safe connection status returned by API/MCP/CLI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub struct ProviderConnectionStatus {
    /// Provider discriminator.
    pub provider: String,
    /// Whether the source is configured (credentials present).
    pub configured: bool,
    /// Whether both client credentials are present.
    pub credentials_present: bool,
    /// Connection state.
    pub state: SourceConnectionState,
    /// Access token expiry when known.
    pub access_token_expires_at: Option<DateTime<Utc>>,
    /// Refresh token expiry when known.
    pub refresh_token_expires_at: Option<DateTime<Utc>>,
    /// Safe actionable message.
    pub message: Option<String>,
}

impl ProviderConnectionStatus {
    fn not_connected(configured: bool) -> Self {
        Self {
            provider: PROVIDER_TYPE.to_string(),
            configured,
            credentials_present: configured,
            state: SourceConnectionState::NotConnected,
            access_token_expires_at: None,
            refresh_token_expires_at: None,
            message: Some(
                "Charles Schwab authorization required. Connect the source to continue."
                    .to_string(),
            ),
        }
    }

    fn reconnect_required(configured: bool, message: impl Into<String>) -> Self {
        Self {
            provider: PROVIDER_TYPE.to_string(),
            configured,
            credentials_present: configured,
            state: SourceConnectionState::ReconnectRequired,
            access_token_expires_at: None,
            refresh_token_expires_at: None,
            message: Some(message.into()),
        }
    }

    fn from_grant(configured: bool, grant: &StoredGrant, now: DateTime<Utc>) -> Self {
        if grant.state == StoredGrantState::ReconnectRequired
            || grant.refresh_expires_at.is_some_and(|expiry| expiry <= now)
            || grant.access_token.is_none()
            || grant.refresh_token.is_none()
        {
            return Self::reconnect_required(
                configured,
                grant.message.clone().unwrap_or_else(|| {
                    "Charles Schwab authorization expired; reconnect required.".to_string()
                }),
            );
        }
        Self {
            provider: PROVIDER_TYPE.to_string(),
            configured,
            credentials_present: configured,
            state: SourceConnectionState::Connected,
            access_token_expires_at: grant.access_expires_at,
            refresh_token_expires_at: grant.refresh_expires_at,
            message: None,
        }
    }

    /// Core-provider connection status projection.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn to_core_status(&self) -> SourceConnectionStatus {
        SourceConnectionStatus {
            state: self.state,
            access_token_expires_at: self.access_token_expires_at,
            refresh_token_expires_at: self.refresh_token_expires_at,
            message: self.message.clone(),
        }
    }
}

/// Result of starting an authorization flow.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub struct ConnectionStart {
    /// Provider discriminator.
    pub provider: String,
    /// Browser authorization URL.
    pub authorize_url: String,
    /// Anti-forgery state embedded in the URL.
    pub state: String,
    /// Expiry of the pending flow.
    pub expires_at: DateTime<Utc>,
}

/// Pending authorization flow metadata held in memory.
#[derive(Debug, Clone)]
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub struct PendingFlow {
    /// Anti-forgery state.
    pub state: String,
    /// Provider discriminator.
    pub provider: String,
    /// Primary owner actor id who started the flow.
    pub actor_id: String,
    /// Creation time.
    pub created_at: DateTime<Utc>,
    /// Flow expiry.
    pub expires_at: DateTime<Utc>,
}

/// In-memory pending authorization flow registry.
#[derive(Default)]
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub struct PendingFlowRegistry {
    flows: Mutex<HashMap<String, PendingFlow>>,
}

impl PendingFlowRegistry {
    /// Creates an empty registry.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts/replaces the active flow for a provider/actor and prunes expired.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn insert(&self, actor_id: &str, provider: &str) -> PendingFlow {
        let now = Utc::now();
        let flow = PendingFlow {
            state: random_state(),
            provider: provider.to_string(),
            actor_id: actor_id.to_string(),
            created_at: now,
            expires_at: now + ChronoDuration::seconds(PENDING_FLOW_TTL_SECONDS),
        };
        let mut flows = self.flows.lock().unwrap_or_else(|p| p.into_inner());
        flows.retain(|_, existing| existing.expires_at > now);
        flows.retain(|_, existing| {
            !(existing.provider == provider && existing.actor_id == actor_id)
        });
        flows.insert(flow.state.clone(), flow.clone());
        flow
    }

    /// Removes and returns a valid flow matching state/provider/actor.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn take(&self, state: &str, provider: &str, actor_id: &str) -> Option<PendingFlow> {
        let now = Utc::now();
        let mut flows = self.flows.lock().unwrap_or_else(|p| p.into_inner());
        flows.retain(|_, flow| flow.expires_at > now);
        let matches = flows
            .get(state)
            .is_some_and(|flow| flow.provider == provider && flow.actor_id == actor_id);
        if !matches {
            return None;
        }
        flows.remove(state)
    }

    /// Clears all pending flows (disconnect/reset).
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn clear(&self) {
        self.flows.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }

    /// Count of unexpired pending flows (tests/observability).
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn len(&self) -> usize {
        let now = Utc::now();
        let mut flows = self.flows.lock().unwrap_or_else(|p| p.into_inner());
        flows.retain(|_, flow| flow.expires_at > now);
        flows.len()
    }

    /// Whether no pending flows exist.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Generates a >=128-bit random state string.
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub fn random_state() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

#[derive(Debug, Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    token_type: Option<String>,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    expires_in: Option<u64>,
}

#[derive(Debug)]
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub enum TokenError {
    /// Authorization rejected (invalid grant/code/refresh token).
    Rejected(String),
    /// Rate limited with optional delay.
    RateLimited(Option<Duration>),
    /// Retryable transport/server failure.
    Transient(String),
}

impl TokenError {
    fn into_provider_error(self) -> MarketDataProviderError {
        match self {
            TokenError::Rejected(_) => MarketDataProviderError::Unauthorized(
                "Charles Schwab rejected authorization; reconnect required.".to_string(),
            ),
            TokenError::RateLimited(retry_after) => MarketDataProviderError::RateLimited {
                msg: "Charles Schwab token endpoint rate limited".to_string(),
                retry_after,
            },
            TokenError::Transient(message) => MarketDataProviderError::Transient(message),
        }
    }

    fn into_exchange_error(self) -> MarketDataProviderError {
        match self {
            TokenError::Rejected(_) => MarketDataProviderError::Unauthorized(
                "Charles Schwab rejected the authorization code; start again.".to_string(),
            ),
            TokenError::RateLimited(_) => MarketDataProviderError::Transient(
                "Charles Schwab token endpoint is rate limited; retry later.".to_string(),
            ),
            TokenError::Transient(message) => MarketDataProviderError::Transient(message),
        }
    }
}

/// Parsed redirect result from the pasted callback URL.
#[derive(Debug, Clone)]
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub struct ParsedRedirect {
    /// Returned anti-forgery state.
    pub state: Option<String>,
    /// Decoded authorization code.
    pub code: String,
}

fn safe_url(message: &str) -> MarketDataProviderError {
    MarketDataProviderError::InvalidInput(message.to_string())
}

/// Validates a pasted redirect URL against the configured callback and
/// extracts the state/code. Returns typed safe errors.
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub fn parse_redirect_url(
    redirect_uri: &str,
    pasted: &str,
) -> Result<ParsedRedirect, MarketDataProviderError> {
    let expected = reqwest::Url::parse(redirect_uri)
        .map_err(|_| safe_url("configured redirect URI is invalid"))?;
    let actual = reqwest::Url::parse(pasted.trim())
        .map_err(|_| safe_url("redirect URL is not a valid URL"))?;
    if actual.scheme() != expected.scheme()
        || actual.host_str() != expected.host_str()
        || actual.port_or_known_default() != expected.port_or_known_default()
        || actual.path() != expected.path()
    {
        return Err(MarketDataProviderError::InvalidInput(
            "redirect URL does not match the configured CHARLES_SCHWAB_REDIRECT_URI".to_string(),
        ));
    }
    let mut error: Option<String> = None;
    let mut code: Option<String> = None;
    let mut state: Option<String> = None;
    for (key, value) in actual.query_pairs() {
        match key.as_ref() {
            "error" => error = Some(value.into_owned()),
            "code" => code = Some(value.into_owned()),
            "state" => state = Some(value.into_owned()),
            _ => {}
        }
    }
    if let Some(error) = error {
        let safe = if error == "access_denied" {
            "authorization was denied".to_string()
        } else {
            "authorization returned an error".to_string()
        };
        return Err(MarketDataProviderError::InvalidInput(format!(
            "Charles Schwab {safe}"
        )));
    }
    let Some(code) = code.filter(|value| !value.is_empty()) else {
        return Err(MarketDataProviderError::InvalidInput(
            "redirect URL is missing the authorization code".to_string(),
        ));
    };
    Ok(ParsedRedirect { state, code })
}

/// Builds the browser authorize URL with exact redirect URI and state.
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub fn build_authorize_url(
    config: &SchwabOAuthConfig,
    state: &str,
) -> Result<String, MarketDataProviderError> {
    let mut url = reqwest::Url::parse(&config.endpoints.authorize_url)
        .map_err(|_| MarketDataProviderError::Infrastructure("invalid authorize URL".into()))?;
    url.query_pairs_mut()
        .append_pair("client_id", &config.client_id)
        .append_pair("redirect_uri", &config.redirect_uri)
        .append_pair("state", state);
    Ok(url.to_string())
}

fn form_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char)
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    headers
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
}

async fn post_token(
    config: &SchwabOAuthConfig,
    form: &[(&str, &str)],
) -> Result<TokenResponse, TokenError> {
    let client = reqwest::Client::builder()
        .timeout(config.timeout)
        .build()
        .map_err(|_| TokenError::Transient("could not build HTTP client".to_string()))?;
    let basic = STANDARD.encode(format!("{}:{}", config.client_id, config.client_secret));
    let body = form
        .iter()
        .map(|(key, value)| format!("{}={}", form_encode(key), form_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    let response = client
        .post(&config.endpoints.token_url)
        .header(reqwest::header::AUTHORIZATION, format!("Basic {basic}"))
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(body)
        .send()
        .await
        .map_err(|_| TokenError::Transient("Charles Schwab token request failed".to_string()))?;
    let status = response.status();
    let headers = response.headers().clone();
    let text = response.text().await.map_err(|_| {
        TokenError::Transient("Charles Schwab token response unreadable".to_string())
    })?;
    if status.is_success() {
        return serde_json::from_str::<TokenResponse>(&text).map_err(|_| {
            TokenError::Transient("Charles Schwab token response malformed".to_string())
        });
    }
    tracing::warn!(
        provider = PROVIDER_TYPE,
        status = status.as_u16(),
        "charles schwab token endpoint rejected or failed"
    );
    match status.as_u16() {
        400 | 401 | 403 => Err(TokenError::Rejected(format!(
            "token status {}",
            status.as_u16()
        ))),
        429 => Err(TokenError::RateLimited(parse_retry_after(&headers))),
        500..=599 => Err(TokenError::Transient(format!(
            "Charles Schwab token service error ({})",
            status.as_u16()
        ))),
        _ => Err(TokenError::Rejected(format!(
            "token status {}",
            status.as_u16()
        ))),
    }
}

fn grant_from_response(
    previous: Option<&StoredGrant>,
    response: TokenResponse,
    now: DateTime<Utc>,
) -> Result<StoredGrant, MarketDataProviderError> {
    let refresh_token = response
        .refresh_token
        .or_else(|| previous.and_then(|grant| grant.refresh_token.clone()))
        .ok_or_else(|| {
            MarketDataProviderError::Infrastructure(
                "Charles Schwab token response omitted refresh_token".to_string(),
            )
        })?;
    let expires_in = response.expires_in.unwrap_or(1800);
    let access_expires_at = now + ChronoDuration::seconds(expires_in.saturating_sub(60) as i64);
    Ok(StoredGrant {
        version: 1,
        provider: PROVIDER_TYPE.to_string(),
        state: StoredGrantState::Connected,
        access_token: Some(response.access_token),
        refresh_token: Some(refresh_token),
        token_type: response.token_type.or_else(|| Some("Bearer".to_string())),
        scope: response.scope,
        connected_at: previous.map(|grant| grant.connected_at).unwrap_or(now),
        access_expires_at: Some(access_expires_at),
        refresh_expires_at: Some(now + ChronoDuration::days(7)),
        updated_at: now,
        message: None,
    })
}

fn read_grant_file(path: &Path) -> Result<Option<StoredGrant>, MarketDataProviderError> {
    match fs::read_to_string(path) {
        Ok(text) => {
            let mut grant: StoredGrant = serde_json::from_str(&text).map_err(|_| {
                MarketDataProviderError::Infrastructure(
                    "Charles Schwab token store is unreadable".to_string(),
                )
            })?;
            if grant.version != 1 || grant.provider != PROVIDER_TYPE {
                return Err(MarketDataProviderError::Infrastructure(
                    "Charles Schwab token store has an unsupported shape".to_string(),
                ));
            }
            // Normalize fields that are optional only for backward compatibility.
            grant.access_token = grant.access_token.filter(|value| !value.is_empty());
            grant.refresh_token = grant.refresh_token.filter(|value| !value.is_empty());
            Ok(Some(grant))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(MarketDataProviderError::Infrastructure(
            "Charles Schwab token store could not be read".to_string(),
        )),
    }
}

fn write_grant_file(path: &Path, grant: &StoredGrant) -> Result<(), MarketDataProviderError> {
    let parent = path.parent().ok_or_else(|| {
        MarketDataProviderError::Validation("token file path has no parent directory".to_string())
    })?;
    fs::create_dir_all(parent).map_err(|_| {
        MarketDataProviderError::Infrastructure(
            "could not create Charles Schwab token directory".to_string(),
        )
    })?;
    let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
    let temp_name = format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("schwab-token"),
        Uuid::new_v4().simple()
    );
    let temp_path = parent.join(temp_name);
    let json = serde_json::to_vec_pretty(grant).map_err(|_| {
        MarketDataProviderError::Infrastructure("could not encode token store".to_string())
    })?;
    let result = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp_path)?;
        file.write_all(&json)?;
        file.sync_all()?;
        fs::set_permissions(&temp_path, fs::Permissions::from_mode(0o600))?;
        fs::rename(&temp_path, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp_path);
    }
    result.map_err(|_| {
        MarketDataProviderError::Infrastructure(
            "could not persist Charles Schwab token store".to_string(),
        )
    })
}

fn lock_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(".lock");
    path.with_file_name(name)
}

fn acquire_lock_blocking(path: &Path) -> Result<File, MarketDataProviderError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|_| {
            MarketDataProviderError::Infrastructure(
                "could not create Charles Schwab token directory".to_string(),
            )
        })?;
        let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
    }
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(lock_path(path))
        .map_err(|_| {
            MarketDataProviderError::Infrastructure(
                "could not open Charles Schwab token lock".to_string(),
            )
        })?;
    lock.lock().map_err(|_| {
        MarketDataProviderError::Infrastructure(
            "could not lock Charles Schwab token store".to_string(),
        )
    })?;
    Ok(lock)
}

async fn acquire_lock(path: PathBuf) -> Result<File, MarketDataProviderError> {
    tokio::task::spawn_blocking(move || acquire_lock_blocking(&path))
        .await
        .map_err(|_| {
            MarketDataProviderError::Infrastructure(
                "Charles Schwab token lock task failed".to_string(),
            )
        })?
}

/// Reads safe connection status from the token file.
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub fn connection_status_for_path(
    path: &Path,
    credentials_present: bool,
) -> ProviderConnectionStatus {
    let now = Utc::now();
    match read_grant_file(path) {
        Ok(None) => ProviderConnectionStatus::not_connected(credentials_present),
        Ok(Some(grant)) => ProviderConnectionStatus::from_grant(credentials_present, &grant, now),
        Err(_) => ProviderConnectionStatus::reconnect_required(
            credentials_present,
            "Charles Schwab token store is unreadable; reconnect required.",
        ),
    }
}

/// Reads core-safe connection status from the token file.
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub fn core_connection_status(path: &Path, credentials_present: bool) -> SourceConnectionStatus {
    connection_status_for_path(path, credentials_present).to_core_status()
}

fn reconnect_grant(now: DateTime<Utc>, message: &str) -> StoredGrant {
    StoredGrant {
        version: 1,
        provider: PROVIDER_TYPE.to_string(),
        state: StoredGrantState::ReconnectRequired,
        access_token: None,
        refresh_token: None,
        token_type: None,
        scope: None,
        connected_at: now,
        access_expires_at: None,
        refresh_expires_at: None,
        updated_at: now,
        message: Some(message.to_string()),
    }
}

/// Shared OAuth/connection service used by provider, API, CLI, and MCP.
#[derive(Clone)]
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub struct SchwabConnectionService {
    config: Arc<SchwabOAuthConfig>,
    pending: Arc<PendingFlowRegistry>,
    refresh_lock: Arc<tokio::sync::Mutex<()>>,
    http: reqwest::Client,
}

impl fmt::Debug for SchwabConnectionService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchwabConnectionService")
            .field("config", &self.config)
            .finish()
    }
}

impl SchwabConnectionService {
    /// Builds the service from validated configuration.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn new(config: SchwabOAuthConfig) -> Result<Self, MarketDataProviderError> {
        let http = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|_| {
                MarketDataProviderError::Infrastructure(
                    "could not build Charles Schwab HTTP client".to_string(),
                )
            })?;
        Ok(Self {
            config: Arc::new(config),
            pending: Arc::new(PendingFlowRegistry::new()),
            refresh_lock: Arc::new(tokio::sync::Mutex::new(())),
            http,
        })
    }

    /// Builds from environment.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn from_env() -> Result<Self, MarketDataProviderError> {
        Self::new(SchwabOAuthConfig::from_env()?)
    }

    /// Shared configuration.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn config(&self) -> &SchwabOAuthConfig {
        &self.config
    }

    /// Safe connection status.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn status(&self) -> ProviderConnectionStatus {
        connection_status_for_path(&self.config.token_file, self.config.credentials_present())
    }

    /// Starts a pending flow for an actor.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn start(&self, actor_id: &str) -> Result<ConnectionStart, MarketDataProviderError> {
        let flow = self.pending.insert(actor_id, PROVIDER_TYPE);
        let authorize_url = build_authorize_url(&self.config, &flow.state)?;
        Ok(ConnectionStart {
            provider: PROVIDER_TYPE.to_string(),
            authorize_url,
            state: flow.state,
            expires_at: flow.expires_at,
        })
    }

    /// Completes an API/MCP pending flow using a pasted redirect URL.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub async fn complete(
        &self,
        actor_id: &str,
        redirect_url: &str,
    ) -> Result<ProviderConnectionStatus, MarketDataProviderError> {
        let parsed = parse_redirect_url(&self.config.redirect_uri, redirect_url)?;
        let Some(state) = parsed.state.as_deref() else {
            return Err(safe_url("redirect URL is missing the authorization state"));
        };
        let Some(_flow) = self.pending.take(state, PROVIDER_TYPE, actor_id) else {
            return Err(safe_url(
                "authorization state is invalid or expired; start the connection flow again",
            ));
        };
        self.exchange_and_persist(&parsed.code, None).await?;
        Ok(self.status())
    }

    /// Completes a local flow (CLI) validating state locally.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub async fn complete_local(
        &self,
        expected_state: &str,
        redirect_url: &str,
    ) -> Result<ProviderConnectionStatus, MarketDataProviderError> {
        let parsed = parse_redirect_url(&self.config.redirect_uri, redirect_url)?;
        if parsed.state.as_deref() != Some(expected_state) {
            return Err(safe_url(
                "authorization state is invalid or expired; start the connection flow again",
            ));
        }
        self.exchange_and_persist(&parsed.code, None).await?;
        Ok(self.status())
    }

    /// Exchanges an authorization code and persists tokens atomically.
    async fn exchange_and_persist(
        &self,
        code: &str,
        previous: Option<&StoredGrant>,
    ) -> Result<(), MarketDataProviderError> {
        let _refresh = self.refresh_lock.lock().await;
        let lock = acquire_lock(self.config.token_file.clone()).await?;
        let response = post_token(
            &self.config,
            &[
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", &self.config.redirect_uri),
            ],
        )
        .await
        .map_err(TokenError::into_exchange_error)?;
        let grant = grant_from_response(previous, response, Utc::now())?;
        let path = self.config.token_file.clone();
        tokio::task::spawn_blocking(move || write_grant_file(&path, &grant))
            .await
            .map_err(|_| {
                MarketDataProviderError::Infrastructure(
                    "Charles Schwab token persist task failed".to_string(),
                )
            })??;
        drop(lock);
        Ok(())
    }

    /// Clears the stored grant and pending flows.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn disconnect(&self) -> Result<ProviderConnectionStatus, MarketDataProviderError> {
        let path = self.config.token_file.clone();
        let _lock = acquire_lock_blocking(&path)?;
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {
                return Err(MarketDataProviderError::Infrastructure(
                    "could not remove Charles Schwab token store".to_string(),
                ));
            }
        }
        self.pending.clear();
        drop(_lock);
        Ok(self.status())
    }

    /// Returns a usable access token, refreshing once single-flight if needed.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub async fn access_token(&self) -> Result<String, MarketDataProviderError> {
        let _refresh = self.refresh_lock.lock().await;
        let lock = acquire_lock(self.config.token_file.clone()).await?;
        let now = Utc::now();
        let grant = read_grant_file(&self.config.token_file)?.ok_or_else(|| {
            MarketDataProviderError::Unauthorized(
                "Charles Schwab authorization required; connect the source.".to_string(),
            )
        })?;
        if grant.state == StoredGrantState::ReconnectRequired {
            drop(lock);
            return Err(MarketDataProviderError::Unauthorized(
                "Charles Schwab reconnection required; authorize the source again.".to_string(),
            ));
        }
        if grant.refresh_expires_at.is_none_or(|expiry| expiry <= now)
            || grant.refresh_token.is_none()
        {
            self.write_reconnect_locked(
                "Charles Schwab authorization expired; reconnect required.",
            )
            .await?;
            drop(lock);
            return Err(MarketDataProviderError::Unauthorized(
                "Charles Schwab authorization expired; reconnect required.".to_string(),
            ));
        }
        if grant
            .access_expires_at
            .is_some_and(|expiry| expiry > now + ChronoDuration::seconds(30))
            && let Some(token) = grant.access_token.clone()
        {
            drop(lock);
            return Ok(token);
        }
        let refresh_token = grant.refresh_token.clone().ok_or_else(|| {
            MarketDataProviderError::Unauthorized(
                "Charles Schwab reconnection required; authorize the source again.".to_string(),
            )
        })?;
        match post_token(
            &self.config,
            &[
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token.as_str()),
            ],
        )
        .await
        {
            Ok(response) => {
                let refreshed = grant_from_response(Some(&grant), response, now)?;
                let path = self.config.token_file.clone();
                let token = refreshed.access_token.clone().unwrap_or_default();
                tokio::task::spawn_blocking(move || write_grant_file(&path, &refreshed))
                    .await
                    .map_err(|_| {
                        MarketDataProviderError::Infrastructure(
                            "Charles Schwab token persist task failed".to_string(),
                        )
                    })??;
                drop(lock);
                Ok(token)
            }
            Err(TokenError::Rejected(_)) => {
                self.write_reconnect_locked(
                    "Charles Schwab authorization expired or was revoked; reconnect required.",
                )
                .await?;
                drop(lock);
                Err(MarketDataProviderError::Unauthorized(
                    "Charles Schwab authorization expired or was revoked; reconnect required."
                        .to_string(),
                ))
            }
            Err(other) => {
                drop(lock);
                Err(other.into_provider_error())
            }
        }
    }

    /// Persists reconnect-required state while the caller already holds the
    /// token lock (or via a fresh lock when called standalone).
    async fn write_reconnect_locked(&self, message: &str) -> Result<(), MarketDataProviderError> {
        let grant = reconnect_grant(Utc::now(), message);
        let path = self.config.token_file.clone();
        tokio::task::spawn_blocking(move || write_grant_file(&path, &grant))
            .await
            .map_err(|_| {
                MarketDataProviderError::Infrastructure(
                    "Charles Schwab reconnect persist task failed".to_string(),
                )
            })??;
        Ok(())
    }

    /// Marks the connection reconnect-required (e.g. retried resource 401).
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub async fn mark_reconnect_required(
        &self,
        message: &str,
    ) -> Result<(), MarketDataProviderError> {
        let _refresh = self.refresh_lock.lock().await;
        let _lock = acquire_lock(self.config.token_file.clone()).await?;
        self.write_reconnect_locked(message).await
    }

    /// Forces one refresh attempt and persists rotated tokens; used on
    /// resource 401 retry paths.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub async fn force_refresh(&self) -> Result<String, MarketDataProviderError> {
        let _refresh = self.refresh_lock.lock().await;
        let lock = acquire_lock(self.config.token_file.clone()).await?;
        let now = Utc::now();
        let grant = read_grant_file(&self.config.token_file)?.ok_or_else(|| {
            MarketDataProviderError::Unauthorized(
                "Charles Schwab authorization required; connect the source.".to_string(),
            )
        })?;
        let Some(refresh_token) = grant.refresh_token.clone() else {
            drop(lock);
            return Err(MarketDataProviderError::Unauthorized(
                "Charles Schwab reconnection required; authorize the source again.".to_string(),
            ));
        };
        match post_token(
            &self.config,
            &[
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token.as_str()),
            ],
        )
        .await
        {
            Ok(response) => {
                let refreshed = grant_from_response(Some(&grant), response, now)?;
                let path = self.config.token_file.clone();
                let token = refreshed.access_token.clone().unwrap_or_default();
                tokio::task::spawn_blocking(move || write_grant_file(&path, &refreshed))
                    .await
                    .map_err(|_| {
                        MarketDataProviderError::Infrastructure(
                            "Charles Schwab token persist task failed".to_string(),
                        )
                    })??;
                drop(lock);
                Ok(token)
            }
            Err(TokenError::Rejected(_)) => {
                self.write_reconnect_locked(
                    "Charles Schwab authorization expired or was revoked; reconnect required.",
                )
                .await?;
                drop(lock);
                Err(MarketDataProviderError::Unauthorized(
                    "Charles Schwab authorization expired or was revoked; reconnect required."
                        .to_string(),
                ))
            }
            Err(other) => {
                drop(lock);
                Err(other.into_provider_error())
            }
        }
    }

    /// HTTP client accessor for provider.
    pub(crate) fn http(&self) -> reqwest::Client {
        self.http.clone()
    }

    /// Fetches a Charles Schwab trader/account endpoint as JSON, refreshing
    /// once on 401 and marking reconnect-required on a second 401.
    ///
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub async fn get_trader_json(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<serde_json::Value, MarketDataProviderError> {
        let base = self.config.endpoints.trader_base_url.trim_end_matches('/');
        let mut url = reqwest::Url::parse(&format!("{base}{path}")).map_err(|_| {
            MarketDataProviderError::Infrastructure(
                "Charles Schwab trader URL is invalid".to_string(),
            )
        })?;
        {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in query {
                pairs.append_pair(key, value);
            }
        }
        let token = self.access_token().await?;
        let (status, retry_after, text) = self.send_trader_get(url.clone(), &token).await?;
        let (status, retry_after, text) = if status == reqwest::StatusCode::UNAUTHORIZED {
            let refreshed = self.force_refresh().await?;
            let result = self.send_trader_get(url, &refreshed).await?;
            if result.0 == reqwest::StatusCode::UNAUTHORIZED {
                let _ = self
                    .mark_reconnect_required(
                        "Charles Schwab rejected the access token; reconnect required.",
                    )
                    .await;
                return Err(MarketDataProviderError::Unauthorized(
                    "Charles Schwab rejected the access token; reconnect required.".to_string(),
                ));
            }
            result
        } else {
            (status, retry_after, text)
        };
        if status.is_success() {
            return serde_json::from_str(&text).map_err(|_| {
                MarketDataProviderError::Infrastructure(
                    "Charles Schwab returned malformed JSON".to_string(),
                )
            });
        }
        match status.as_u16() {
            400 => Err(MarketDataProviderError::InvalidInput(
                "Charles Schwab rejected the request as invalid".to_string(),
            )),
            401 | 403 => Err(MarketDataProviderError::Unauthorized(
                "Charles Schwab rejected authorization; reconnect required.".to_string(),
            )),
            404 => Err(MarketDataProviderError::NotFound(
                "Charles Schwab returned no data for the account".to_string(),
            )),
            429 => Err(MarketDataProviderError::RateLimited {
                msg: "Charles Schwab rate limited the request".to_string(),
                retry_after,
            }),
            500..=599 => Err(MarketDataProviderError::Transient(format!(
                "Charles Schwab upstream error ({})",
                status.as_u16()
            ))),
            _ => Err(MarketDataProviderError::Infrastructure(format!(
                "Charles Schwab returned status {}",
                status.as_u16()
            ))),
        }
    }

    async fn send_trader_get(
        &self,
        url: reqwest::Url,
        token: &str,
    ) -> Result<(reqwest::StatusCode, Option<Duration>, String), MarketDataProviderError> {
        let response = self
            .http
            .get(url)
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
            .send()
            .await
            .map_err(|_| {
                MarketDataProviderError::Transient(
                    "Charles Schwab account request failed".to_string(),
                )
            })?;
        let status = response.status();
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        let text = response.text().await.map_err(|_| {
            MarketDataProviderError::Transient(
                "Charles Schwab account response could not be read".to_string(),
            )
        })?;
        Ok((status, retry_after, text))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{header, method, path as mock_path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_config(base: &str, token_file: PathBuf) -> SchwabOAuthConfig {
        SchwabOAuthConfig::from_values(
            "client-id".into(),
            "client-secret".into(),
            "https://liorplayground.mooo.com".into(),
            token_file,
        )
        .expect("config")
        .with_endpoints(SchwabEndpoints {
            authorize_url: format!("{base}/oauth/authorize"),
            token_url: format!("{base}/oauth/token"),
            market_data_base_url: format!("{base}/marketdata/v1"),
            trader_base_url: format!("{base}/trader/v1"),
        })
    }

    #[tokio::test]
    async fn token_store_roundtrip_permissions_and_redaction() {
        let dir = std::env::temp_dir().join(format!("obo-schwab-{}", Uuid::new_v4()));
        let path = dir.join("tokens.json");
        let grant = StoredGrant {
            version: 1,
            provider: PROVIDER_TYPE.into(),
            state: StoredGrantState::Connected,
            access_token: Some("access-secret".into()),
            refresh_token: Some("refresh-secret".into()),
            token_type: Some("Bearer".into()),
            scope: Some("api".into()),
            connected_at: Utc::now(),
            access_expires_at: Some(Utc::now() + ChronoDuration::minutes(30)),
            refresh_expires_at: Some(Utc::now() + ChronoDuration::days(7)),
            updated_at: Utc::now(),
            message: None,
        };
        write_grant_file(&path, &grant).expect("write");
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let read = read_grant_file(&path).unwrap().unwrap();
        assert_eq!(read.access_token.as_deref(), Some("access-secret"));
        let rendered = format!("{:?}", read);
        assert!(!rendered.contains("access-secret"));
        assert!(!rendered.contains("refresh-secret"));
        let status = connection_status_for_path(&path, true);
        assert_eq!(status.state, SourceConnectionState::Connected);
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn start_and_complete_flow_persists_tokens() {
        let server = MockServer::start().await;
        let dir = std::env::temp_dir().join(format!("obo-schwab-{}", Uuid::new_v4()));
        let token_path = dir.join("tokens.json");
        let config = test_config(&server.uri(), token_path.clone());
        Mock::given(method("POST"))
            .and(mock_path("/oauth/token"))
            .and(header(
                "authorization",
                format!("Basic {}", STANDARD.encode("client-id:client-secret")),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "access-1",
                "refresh_token": "refresh-1",
                "token_type": "Bearer",
                "scope": "api",
                "expires_in": 1800
            })))
            .mount(&server)
            .await;
        let service = SchwabConnectionService::new(config).expect("service");
        assert_eq!(service.status().state, SourceConnectionState::NotConnected);
        let start = service.start("owner").expect("start");
        assert!(start.authorize_url.contains("client_id=client-id"));
        assert!(start.authorize_url.contains("state="));
        let redirect = format!(
            "https://liorplayground.mooo.com/?code=abc%40def&session=s&state={}",
            start.state
        );
        let status = service
            .complete("owner", &redirect)
            .await
            .expect("complete");
        assert_eq!(status.state, SourceConnectionState::Connected);
        let stored = read_grant_file(&token_path).unwrap().unwrap();
        assert_eq!(stored.access_token.as_deref(), Some("access-1"));
        assert_eq!(stored.refresh_token.as_deref(), Some("refresh-1"));
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn redirect_validation_rejects_mismatches_errors_and_missing_code() {
        let uri = "https://liorplayground.mooo.com";
        assert!(parse_redirect_url(uri, "https://evil.example/?code=x").is_err());
        assert!(
            parse_redirect_url(uri, "https://liorplayground.mooo.com/?error=access_denied")
                .is_err()
        );
        assert!(parse_redirect_url(uri, "https://liorplayground.mooo.com/?state=x").is_err());
        let ok =
            parse_redirect_url(uri, "https://liorplayground.mooo.com/?code=a%40b&state=s").unwrap();
        assert_eq!(ok.code, "a@b");
        assert_eq!(ok.state.as_deref(), Some("s"));

        assert!(parse_redirect_url("not a url", uri).is_err());
        assert!(parse_redirect_url(uri, "not a url").is_err());
        assert!(parse_redirect_url(uri, "http://liorplayground.mooo.com/?code=x").is_err());
        assert!(parse_redirect_url(uri, "https://liorplayground.mooo.com:444/?code=x").is_err());
        assert!(parse_redirect_url(uri, "https://liorplayground.mooo.com/other?code=x").is_err());
        let denied =
            parse_redirect_url(uri, "https://liorplayground.mooo.com/?error=access_denied")
                .unwrap_err();
        assert!(format!("{denied}").contains("denied"));
        let other = parse_redirect_url(uri, "https://liorplayground.mooo.com/?error=server_error")
            .unwrap_err();
        assert!(format!("{other}").contains("error"));
        assert!(parse_redirect_url(uri, "https://liorplayground.mooo.com/?code=").is_err());
        let no_state =
            parse_redirect_url(uri, "https://liorplayground.mooo.com/?code=abc").unwrap();
        assert_eq!(no_state.state, None);
    }

    #[test]
    fn config_validation_helpers_redaction_and_redirect_constants() {
        let path = std::env::temp_dir().join("obo-schwab-config-test.json");
        assert!(matches!(
            SchwabOAuthConfig::from_values(
                String::new(),
                "secret".into(),
                "https://example.com".into(),
                path.clone()
            ),
            Err(MarketDataProviderError::Validation(_))
        ));
        assert!(matches!(
            SchwabOAuthConfig::from_values(
                "id".into(),
                String::new(),
                "https://example.com".into(),
                path.clone()
            ),
            Err(MarketDataProviderError::Validation(_))
        ));
        assert!(matches!(
            SchwabOAuthConfig::from_values(
                "id".into(),
                "secret".into(),
                "http://example.com".into(),
                path.clone()
            ),
            Err(MarketDataProviderError::Validation(_))
        ));
        let config = SchwabOAuthConfig::from_values(
            " client-id ".into(),
            " secret-value ".into(),
            "https://example.com".into(),
            path.clone(),
        )
        .expect("config");
        assert!(config.credentials_present());
        let debug = format!("{config:?}");
        assert!(!debug.contains("secret-value"));
        assert!(!debug.contains("client-id"));
        assert_eq!(config.client_id, "client-id");
        assert_eq!(config.client_secret, "secret-value");
        let defaults = SchwabEndpoints::default();
        assert_eq!(defaults.authorize_url, DEFAULT_AUTHORIZE_URL);
        assert_eq!(defaults.token_url, DEFAULT_TOKEN_URL);
        assert_eq!(defaults.market_data_base_url, DEFAULT_MARKET_DATA_BASE_URL);
        let empty = ProviderConnectionStatus::not_connected(false);
        assert_eq!(empty.state, SourceConnectionState::NotConnected);
        assert!(!empty.credentials_present);
        assert_eq!(
            resolve_token_file(" /tmp/custom-token.json ").unwrap(),
            PathBuf::from("/tmp/custom-token.json")
        );
        assert!(
            !resolve_token_file("   ")
                .expect("resolved default path")
                .as_os_str()
                .is_empty()
        );
    }

    #[test]
    fn pending_flow_registry_tracks_actor_provider_and_clears() {
        let registry = PendingFlowRegistry::new();
        assert!(registry.is_empty());
        assert_eq!(registry.len(), 0);
        let first = registry.insert("owner", PROVIDER_TYPE);
        let other = registry.insert("owner", "other_provider");
        assert_eq!(registry.len(), 2);
        assert!(
            registry
                .take(&first.state, "other_provider", "owner")
                .is_none()
        );
        assert!(
            registry
                .take(&first.state, PROVIDER_TYPE, "someone")
                .is_none()
        );
        let taken = registry
            .take(&first.state, PROVIDER_TYPE, "owner")
            .expect("take first");
        assert_eq!(taken.state, first.state);
        assert_eq!(registry.len(), 1);
        let replaced = registry.insert("owner", PROVIDER_TYPE);
        assert!(replaced.state.len() >= 32);
        let _ = registry.insert("owner", "other_provider");
        assert_eq!(registry.len(), 2);
        let _ = other;
        registry.clear();
        assert!(registry.is_empty());
    }

    #[test]
    fn url_builders_form_encoding_and_header_parsing() {
        let config = test_config("https://api.example", PathBuf::from("/tmp/x.json"));
        let url = build_authorize_url(&config, "state value").expect("url");
        assert!(url.starts_with("https://api.example/oauth/authorize?"));
        assert!(url.contains("client_id=client-id"));
        assert!(url.contains("redirect_uri=https%3A%2F%2Fliorplayground.mooo.com"));
        assert!(url.contains("state=state+value"));

        let mut bad = test_config("https://api.example", PathBuf::from("/tmp/x.json"));
        bad.endpoints.authorize_url = "not a url".into();
        assert!(matches!(
            build_authorize_url(&bad, "s"),
            Err(MarketDataProviderError::Infrastructure(_))
        ));

        assert_eq!(form_encode("AZaz09-_.~ @:/"), "AZaz09-_.~%20%40%3A%2F");
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("retry-after", " 5 ".parse().unwrap());
        assert_eq!(parse_retry_after(&headers), Some(Duration::from_secs(5)));
        headers.insert("retry-after", "bad".parse().unwrap());
        assert_eq!(parse_retry_after(&headers), None);
        assert_eq!(parse_retry_after(&reqwest::header::HeaderMap::new()), None);
    }

    #[test]
    fn token_errors_map_to_provider_and_exchange_classifications() {
        assert!(matches!(
            TokenError::Rejected("x".into()).into_provider_error(),
            MarketDataProviderError::Unauthorized(_)
        ));
        assert!(matches!(
            TokenError::RateLimited(Some(Duration::from_secs(3))).into_provider_error(),
            MarketDataProviderError::RateLimited {
                retry_after: Some(delay),
                ..
            } if delay == Duration::from_secs(3)
        ));
        assert!(matches!(
            TokenError::Transient("x".into()).into_provider_error(),
            MarketDataProviderError::Transient(_)
        ));
        assert!(matches!(
            TokenError::Rejected("x".into()).into_exchange_error(),
            MarketDataProviderError::Unauthorized(_)
        ));
        assert!(matches!(
            TokenError::RateLimited(None).into_exchange_error(),
            MarketDataProviderError::Transient(_)
        ));
        assert!(matches!(
            TokenError::Transient("x".into()).into_exchange_error(),
            MarketDataProviderError::Transient(_)
        ));
    }

    #[tokio::test]
    async fn grant_file_validation_normalization_and_status_projection() {
        let dir = std::env::temp_dir().join(format!("obo-schwab-grants-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("grant.json");
        assert!(read_grant_file(&path).unwrap().is_none());
        std::fs::write(&path, "not json").unwrap();
        assert!(matches!(
            read_grant_file(&path),
            Err(MarketDataProviderError::Infrastructure(_))
        ));
        let now = Utc::now();
        let mut grant = StoredGrant {
            version: 2,
            provider: PROVIDER_TYPE.into(),
            state: StoredGrantState::Connected,
            access_token: Some("".into()),
            refresh_token: Some("".into()),
            token_type: Some("Bearer".into()),
            scope: Some("api".into()),
            connected_at: now,
            access_expires_at: Some(now + ChronoDuration::minutes(30)),
            refresh_expires_at: Some(now + ChronoDuration::days(7)),
            updated_at: now,
            message: None,
        };
        write_grant_file(&path, &grant).unwrap();
        assert!(matches!(
            read_grant_file(&path),
            Err(MarketDataProviderError::Infrastructure(_))
        ));
        grant.version = 1;
        write_grant_file(&path, &grant).unwrap();
        let normalized = read_grant_file(&path).unwrap().unwrap();
        assert!(normalized.access_token.is_none());
        assert!(normalized.refresh_token.is_none());
        let reconnect = connection_status_for_path(&path, true);
        assert_eq!(reconnect.state, SourceConnectionState::ReconnectRequired);
        assert_eq!(
            reconnect.to_core_status().state,
            SourceConnectionState::ReconnectRequired
        );

        grant.access_token = Some("access".into());
        grant.refresh_token = Some("refresh".into());
        write_grant_file(&path, &grant).unwrap();
        let connected = connection_status_for_path(&path, true);
        assert_eq!(connected.state, SourceConnectionState::Connected);
        assert_eq!(connected.access_token_expires_at, grant.access_expires_at);
        assert_eq!(connected.refresh_token_expires_at, grant.refresh_expires_at);
        assert_eq!(
            core_connection_status(&path, true).state,
            SourceConnectionState::Connected
        );

        grant.refresh_expires_at = Some(now - ChronoDuration::seconds(1));
        write_grant_file(&path, &grant).unwrap();
        let expired = connection_status_for_path(&path, true);
        assert_eq!(expired.state, SourceConnectionState::ReconnectRequired);

        std::fs::remove_file(&path).unwrap();
        let missing = connection_status_for_path(&path, false);
        assert_eq!(missing.state, SourceConnectionState::NotConnected);
        assert!(!missing.configured);
        assert!(write_grant_file(Path::new("/"), &grant).is_err());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn grant_from_response_defaults_and_reuses_refresh_token() {
        let now = Utc::now();
        let connected_at = now - ChronoDuration::days(1);
        let previous = StoredGrant {
            version: 1,
            provider: PROVIDER_TYPE.into(),
            state: StoredGrantState::Connected,
            access_token: Some("old-access".into()),
            refresh_token: Some("old-refresh".into()),
            token_type: Some("Bearer".into()),
            scope: None,
            connected_at,
            access_expires_at: None,
            refresh_expires_at: None,
            updated_at: connected_at,
            message: None,
        };
        let response = TokenResponse {
            access_token: "new-access".into(),
            refresh_token: None,
            token_type: None,
            scope: None,
            expires_in: None,
        };
        let grant = grant_from_response(Some(&previous), response, now).unwrap();
        assert_eq!(grant.refresh_token.as_deref(), Some("old-refresh"));
        assert_eq!(grant.token_type.as_deref(), Some("Bearer"));
        assert_eq!(grant.connected_at, connected_at);
        assert_eq!(
            grant.access_expires_at,
            Some(now + ChronoDuration::seconds(1740))
        );
        assert_eq!(
            grant.refresh_expires_at,
            Some(now + ChronoDuration::days(7))
        );

        let missing = grant_from_response(
            None,
            TokenResponse {
                access_token: "a".into(),
                refresh_token: None,
                token_type: None,
                scope: None,
                expires_in: Some(60),
            },
            now,
        )
        .unwrap_err();
        assert!(matches!(
            missing,
            MarketDataProviderError::Infrastructure(_)
        ));
    }

    #[tokio::test]
    async fn token_endpoint_statuses_map_to_typed_errors() {
        type Case = (u16, Option<u64>, fn(&TokenError) -> bool);
        let cases: &[Case] = &[
            (400, None, |e| matches!(e, TokenError::Rejected(_))),
            (401, None, |e| matches!(e, TokenError::Rejected(_))),
            (
                429,
                Some(7),
                |e| matches!(e, TokenError::RateLimited(Some(d)) if *d == Duration::from_secs(7)),
            ),
            (503, None, |e| matches!(e, TokenError::Transient(_))),
            (302, None, |e| matches!(e, TokenError::Rejected(_))),
        ];
        for (status, retry_after, check) in cases {
            let server = MockServer::start().await;
            let mut response = ResponseTemplate::new(*status);
            if let Some(seconds) = retry_after {
                response = response.insert_header("retry-after", seconds.to_string());
            }
            Mock::given(method("POST"))
                .and(mock_path("/oauth/token"))
                .respond_with(response)
                .mount(&server)
                .await;
            let config = test_config(
                &server.uri(),
                std::env::temp_dir().join(format!("obo-schwab-token-{}.json", Uuid::new_v4())),
            );
            let error = post_token(&config, &[("grant_type", "authorization_code")])
                .await
                .expect_err("status error");
            assert!(check(&error), "unexpected error for {status}: {error:?}");
        }

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(mock_path("/oauth/token"))
            .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
            .mount(&server)
            .await;
        let config = test_config(
            &server.uri(),
            std::env::temp_dir().join(format!("obo-schwab-token-{}.json", Uuid::new_v4())),
        );
        assert!(matches!(
            post_token(&config, &[("grant_type", "refresh_token")]).await,
            Err(TokenError::Transient(_))
        ));
    }

    #[tokio::test]
    async fn local_completion_token_lifecycle_and_reconnect() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(mock_path("/oauth/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "local-access",
                "refresh_token": "local-refresh",
                "token_type": "Bearer",
                "scope": "api",
                "expires_in": 1800
            })))
            .mount(&server)
            .await;
        let dir = std::env::temp_dir().join(format!("obo-schwab-local-{}", Uuid::new_v4()));
        let path = dir.join("tokens.json");
        let service = SchwabConnectionService::new(test_config(&server.uri(), path.clone()))
            .expect("service");
        assert!(matches!(
            service.access_token().await,
            Err(MarketDataProviderError::Unauthorized(_))
        ));
        let redirect = "https://liorplayground.mooo.com/?code=c&state=s";
        assert!(matches!(
            service.complete_local("other", redirect).await,
            Err(MarketDataProviderError::InvalidInput(_))
        ));
        let status = service
            .complete_local("s", redirect)
            .await
            .expect("complete");
        assert_eq!(status.state, SourceConnectionState::Connected);
        assert_eq!(service.access_token().await.unwrap(), "local-access");
        assert_eq!(service.force_refresh().await.unwrap(), "local-access");
        service
            .mark_reconnect_required("expired")
            .await
            .expect("mark reconnect");
        assert_eq!(
            service.status().state,
            SourceConnectionState::ReconnectRequired
        );
        assert!(matches!(
            service.access_token().await,
            Err(MarketDataProviderError::Unauthorized(_))
        ));
        assert!(matches!(
            service.force_refresh().await,
            Err(MarketDataProviderError::Unauthorized(_)) | Ok(_)
        ));
        service.disconnect().expect("disconnect");
        assert_eq!(service.status().state, SourceConnectionState::NotConnected);
        service.disconnect().expect("second disconnect");
        assert!(matches!(
            service.force_refresh().await,
            Err(MarketDataProviderError::Unauthorized(_))
        ));
        let _ = std::fs::remove_dir_all(dir);
    }
}
