//! Environment configuration for the standalone MCP service.
//!
//! Every runtime value is read from the environment (with `dotenvy` support
//! for the local `.env` / `.env.local` files) and validated before the
//! listener binds. The canonical field constraints live in
//! `specs/048-extract-mcp-service/data-model.md` (`MCP Service
//! Configuration`); the fail-fast matrix there is enforced by
//! [`McpConfig::validate`].

use std::fmt;
use std::net::IpAddr;

use crate::config::AppConfig;
use envconfig::Envconfig;

/// Local test token used by the in-process test harness only.
///
/// The production binary never has a default: `MCP_LOCAL_TOKEN` must be
/// present (see `data-model.md` `MCP Service Configuration.MCP_LOCAL_TOKEN`).
pub const TEST_LOCAL_TOKEN: &str = "test-local-mcp-token-0123456789abcdef";

/// Standalone MCP service configuration (`data-model.md` `MCP Service
/// Configuration`).
#[derive(Debug, Clone, PartialEq, Eq, Envconfig)]
pub struct McpConfig {
    /// Bind address; loopback unless [`McpConfig::allow_public_bind`]
    /// explicitly opts in (`MCP Service Configuration.MCP_HOST`).
    #[envconfig(from = "MCP_HOST", default = "127.0.0.1")]
    pub host: String,
    /// Bind port (`MCP Service Configuration.MCP_PORT`).
    #[envconfig(from = "MCP_PORT", default = "8090")]
    pub port: u16,
    /// Dedicated long-lived local bearer token
    /// (`MCP Service Configuration.MCP_LOCAL_TOKEN`).
    #[envconfig(from = "MCP_LOCAL_TOKEN", default = "")]
    pub local_token: String,
    /// Actor email the local token maps to
    /// (`MCP Service Configuration.MCP_LOCAL_ACTOR_EMAIL`); falls back to the
    /// shared `PRIMARY_OWNER_EMAIL` when empty.
    #[envconfig(from = "MCP_LOCAL_ACTOR_EMAIL", default = "")]
    pub local_actor_email: String,
    /// Explicit opt-in for a non-loopback bind
    /// (`MCP Service Configuration.MCP_ALLOW_PUBLIC_BIND`).
    #[envconfig(from = "MCP_ALLOW_PUBLIC_BIND", default = "false")]
    pub allow_public_bind: bool,
}

/// Whether the supervisor should watch sources and hot-reload, from
/// `MCP_HOT_RELOAD` (default true; false/0/no/off disables the watcher).
pub fn hot_reload_enabled_from_env() -> bool {
    match std::env::var("MCP_HOT_RELOAD") {
        Ok(value) => !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "false" | "0" | "no" | "off"
        ),
        Err(_) => true,
    }
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8090,
            local_token: String::new(),
            local_actor_email: String::new(),
            allow_public_bind: false,
        }
    }
}

/// Why the standalone MCP service refuses to start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpConfigError {
    /// The local token is missing or shorter than 32 characters.
    MissingOrWeakToken,
    /// Neither `MCP_LOCAL_ACTOR_EMAIL` nor `PRIMARY_OWNER_EMAIL` is set.
    MissingActorEmail,
    /// `AUTH_ENABLED=false`: the MCP service has no anonymous mode.
    AuthDisabled,
    /// `DATABASE_URL` is not configured.
    MissingDatabaseUrl,
    /// A non-loopback bind requires `MCP_ALLOW_PUBLIC_BIND=true`.
    PublicBindNotAllowed,
    /// The bind host is neither a loopback IP literal nor `localhost`.
    InvalidHost,
    /// The shared application configuration failed its own validation.
    SharedConfig(String),
}

impl fmt::Display for McpConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingOrWeakToken => write!(
                f,
                "MCP_LOCAL_TOKEN must be set to at least 32 characters (run scripts/mcp-service.sh prepare-token)"
            ),
            Self::MissingActorEmail => write!(
                f,
                "MCP_LOCAL_ACTOR_EMAIL or PRIMARY_OWNER_EMAIL must name an existing actor"
            ),
            Self::AuthDisabled => write!(
                f,
                "AUTH_ENABLED=false is not supported: the MCP service requires authorization"
            ),
            Self::MissingDatabaseUrl => write!(f, "DATABASE_URL must be set"),
            Self::PublicBindNotAllowed => write!(
                f,
                "MCP_HOST is not loopback; set MCP_ALLOW_PUBLIC_BIND=true to opt in"
            ),
            Self::InvalidHost => write!(
                f,
                "MCP_HOST must be a loopback IP literal (127.0.0.1 or ::1) or localhost"
            ),
            Self::SharedConfig(detail) => write!(f, "shared configuration invalid: {detail}"),
        }
    }
}

impl std::error::Error for McpConfigError {}

impl McpConfig {
    /// Loads configuration from the environment.
    pub fn from_env() -> Result<Self, McpConfigError> {
        Self::init_from_env().map_err(|error| McpConfigError::SharedConfig(error.to_string()))
    }

    /// The actor email the local token maps to after defaulting.
    pub fn resolved_actor_email(&self, app: &AppConfig) -> String {
        if self.local_actor_email.trim().is_empty() {
            app.primary_owner_email.trim().to_string()
        } else {
            self.local_actor_email.trim().to_string()
        }
    }

    /// Enforces the `data-model.md` fail-fast matrix against the shared
    /// application configuration. Called before the listener binds.
    pub fn validate(&self, app: &AppConfig) -> Result<String, McpConfigError> {
        if !app.auth_enabled {
            return Err(McpConfigError::AuthDisabled);
        }
        if self.local_token.chars().count() < 32 {
            return Err(McpConfigError::MissingOrWeakToken);
        }
        let actor_email = self.resolved_actor_email(app);
        if actor_email.is_empty() {
            return Err(McpConfigError::MissingActorEmail);
        }
        if app.database_url.trim().is_empty() {
            return Err(McpConfigError::MissingDatabaseUrl);
        }
        let ip = self.bind_ip()?;
        if !ip.is_loopback() && !self.allow_public_bind {
            return Err(McpConfigError::PublicBindNotAllowed);
        }
        Ok(actor_email)
    }

    /// Resolves the bind host to an IP literal (`localhost` → `127.0.0.1`).
    pub fn bind_ip(&self) -> Result<IpAddr, McpConfigError> {
        match self.host.trim() {
            "localhost" => Ok(IpAddr::from([127, 0, 0, 1])),
            other => other
                .parse::<IpAddr>()
                .map_err(|_| McpConfigError::InvalidHost),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn app() -> AppConfig {
        AppConfig {
            auth_enabled: true,
            primary_owner_email: "alice@example.com".to_string(),
            database_url: "postgres://localhost/obolargus".to_string(),
            ..AppConfig::default()
        }
    }

    fn config() -> McpConfig {
        McpConfig {
            local_token: TEST_LOCAL_TOKEN.to_string(),
            ..McpConfig::default()
        }
    }

    #[test]
    fn valid_configuration_resolves_the_primary_owner_actor() {
        assert_eq!(
            config().validate(&app()).expect("valid"),
            "alice@example.com"
        );
    }

    #[test]
    fn weak_or_missing_token_is_rejected() {
        let mut config = config();
        config.local_token = "short".to_string();
        assert_eq!(
            config.validate(&app()),
            Err(McpConfigError::MissingOrWeakToken)
        );
        config.local_token = String::new();
        assert_eq!(
            config.validate(&app()),
            Err(McpConfigError::MissingOrWeakToken)
        );
    }

    #[test]
    fn auth_disabled_is_rejected() {
        let mut app = app();
        app.auth_enabled = false;
        assert_eq!(config().validate(&app), Err(McpConfigError::AuthDisabled));
    }

    #[test]
    fn missing_database_url_is_rejected() {
        let mut app = app();
        app.database_url = String::new();
        assert_eq!(
            config().validate(&app),
            Err(McpConfigError::MissingDatabaseUrl)
        );
    }

    #[test]
    fn missing_actor_email_is_rejected() {
        let mut app = app();
        app.primary_owner_email = String::new();
        assert_eq!(
            config().validate(&app),
            Err(McpConfigError::MissingActorEmail)
        );
    }

    #[test]
    fn non_loopback_bind_requires_explicit_opt_in() {
        let mut config = config();
        config.host = "0.0.0.0".to_string();
        assert_eq!(
            config.validate(&app()),
            Err(McpConfigError::PublicBindNotAllowed)
        );
        config.allow_public_bind = true;
        assert_eq!(
            config.validate(&app()).expect("opted in"),
            "alice@example.com"
        );
    }

    #[test]
    fn invalid_bind_host_is_rejected() {
        let mut config = config();
        config.host = "not-a-host".to_string();
        assert_eq!(config.bind_ip(), Err(McpConfigError::InvalidHost));
    }

    #[test]
    fn local_actor_email_overrides_the_primary_owner_default() {
        let mut config = config();
        config.local_actor_email = "bob@example.com".to_string();
        assert_eq!(config.validate(&app()).expect("valid"), "bob@example.com");
    }
}
