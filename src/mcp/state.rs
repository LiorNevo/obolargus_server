//! Shared runtime state for the standalone MCP service.
//!
//! [`McpState`] is the narrow slice of application state the MCP tools need:
//! the shared configuration, a lazily reconnecting database pool, the
//! market-data registry, and the existing authentication state. The pool is
//! created lazily so an unreachable database never prevents startup; a
//! background task retries migrations and auth bootstrap until the database
//! is reachable and the actor cache is loaded (`data-model.md`
//! `MCP Service Instance.database`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::auth::AuthState;
use crate::config::AppConfig;
use crate::market_data_provider::schwab_oauth::SchwabConnectionService;
use obolargus_core::market_data::registry::DataSourceRegistry;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use crate::mcp::config::{McpConfig, McpConfigError};

/// Why the MCP service could not start.
#[derive(Debug, thiserror::Error)]
pub enum McpError {
    /// Configuration failed validation; the service fails fast.
    #[error("configuration error: {0}")]
    Config(String),
    /// A non-configuration startup step failed.
    #[error("startup error: {0}")]
    Startup(String),
}

impl From<McpConfigError> for McpError {
    fn from(error: McpConfigError) -> Self {
        Self::Config(error.to_string())
    }
}

/// Runtime state handed to the MCP router and tool handlers.
#[derive(Clone)]
pub struct McpState {
    /// Shared application configuration (existing `AppConfig`).
    pub config: AppConfig,
    /// Standalone MCP configuration (`data-model.md` `MCP Service Configuration`).
    pub mcp: McpConfig,
    /// Actor email the local token maps to (resolved from `MCP_LOCAL_ACTOR_EMAIL`
    /// or `PRIMARY_OWNER_EMAIL`).
    pub actor_email: String,
    /// Lazily reconnecting database pool; `None` only in pool-less tests.
    pub pool: Option<PgPool>,
    /// Source-agnostic market-data registry (never touches the network in tests).
    pub market_data: Arc<DataSourceRegistry>,
    /// Existing authentication settings, verifier, actor cache, and tokens.
    pub auth: Arc<AuthState>,
    /// Shared Charles Schwab OAuth/connection service (None when credentials are absent).
    pub schwab_connection: Option<Arc<SchwabConnectionService>>,
    /// Set once migrations and auth bootstrap have completed against the DB.
    pub db_ready: Arc<AtomicBool>,
}

impl McpState {
    /// Builds state directly (tests and non-environment constructors).
    pub fn new(
        config: AppConfig,
        mcp: McpConfig,
        pool: Option<PgPool>,
        market_data: Arc<DataSourceRegistry>,
        auth: Arc<AuthState>,
    ) -> Arc<Self> {
        let actor_email = mcp.resolved_actor_email(&config);
        let schwab_connection = SchwabConnectionService::from_env().ok().map(Arc::new);
        Arc::new(Self {
            config,
            mcp,
            actor_email,
            pool,
            market_data,
            auth,
            schwab_connection,
            db_ready: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Builds test state with an empty market-data registry so tests never
    /// reach the network.
    pub fn for_tests(
        config: AppConfig,
        mcp: McpConfig,
        pool: Option<PgPool>,
        auth: Arc<AuthState>,
    ) -> Arc<Self> {
        let market_data = Arc::new(DataSourceRegistry::new(Vec::new()).expect("empty registry"));
        Self::new(config, mcp, pool, market_data, auth)
    }

    /// Validates the environment without starting a listener or spawning the
    /// database bootstrap task (`--check-config`).
    pub fn validate_env() -> Result<(AppConfig, McpConfig, String), McpError> {
        dotenvy::dotenv().ok();
        let config = AppConfig::from_env().map_err(|error| McpError::Config(error.to_string()))?;
        let mcp = McpConfig::from_env()?;
        let actor_email = mcp.validate(&config)?;
        Ok((config, mcp, actor_email))
    }

    /// Loads configuration from the environment, validates it, builds the
    /// lazily reconnecting pool, and starts the background database
    /// bootstrap task.
    pub async fn from_env() -> Result<Arc<Self>, McpError> {
        let (config, mcp, actor_email) = Self::validate_env()?;
        let database_url = config
            .database_url()
            .ok_or_else(|| McpError::Config("DATABASE_URL must be set".to_string()))?
            .to_string();
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy(&database_url)
            .map_err(|error| McpError::Config(format!("DATABASE_URL invalid: {error}")))?;
        let market_data = crate::build_market_data_registry(&config)
            .map_err(|error| McpError::Startup(format!("market-data registry: {error}")))?;
        let auth = Arc::new(
            AuthState::from_config(&config, Some(pool.clone()))
                .map_err(|error| McpError::Config(format!("auth state: {error}")))?,
        );
        let schwab_connection = SchwabConnectionService::from_env().ok().map(Arc::new);
        let state = Arc::new(Self {
            config,
            mcp,
            actor_email: actor_email.clone(),
            pool: Some(pool.clone()),
            market_data,
            auth,
            schwab_connection,
            db_ready: Arc::new(AtomicBool::new(false)),
        });
        spawn_db_bootstrap(
            pool,
            Arc::clone(&state.auth),
            Arc::clone(&state.db_ready),
            actor_email,
        );
        Ok(state)
    }

    /// Whether migrations and auth bootstrap have completed.
    pub fn database_ready(&self) -> bool {
        self.db_ready.load(Ordering::SeqCst)
    }

    /// Health/status label for the database
    /// (`data-model.md` `MCP Service Instance.database`).
    ///
    /// Once bootstrap has completed, probe the pool with a short timeout so a
    /// later database outage does not keep reporting `ready`.
    pub async fn database_label(&self) -> &'static str {
        let Some(pool) = self.pool.as_ref() else {
            return "unknown";
        };
        if !self.database_ready() {
            return "unavailable";
        }
        let probe = sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(pool);
        match tokio::time::timeout(Duration::from_secs(1), probe).await {
            Ok(Ok(_)) => "ready",
            _ => "unavailable",
        }
    }
}

/// Retries migrations and auth bootstrap until the database is reachable and
/// the configured local-token actor exists, then marks the state ready.
/// Failures are logged without secrets or actor email and never stop the
/// listener (`data-model.md` `MCP Service Configuration.DATABASE_URL` runtime
/// behavior).
fn spawn_db_bootstrap(
    pool: PgPool,
    auth: Arc<AuthState>,
    ready: Arc<AtomicBool>,
    actor_email: String,
) {
    tokio::spawn(async move {
        loop {
            let migrations = obolargus_core::bin_helpers::run_migrations(&pool).await;
            if let Err(error) = migrations {
                tracing::warn!(%error, "mcp database migrations pending; retrying");
            } else {
                match crate::auth::bootstrap::run(&pool, &auth).await {
                    Ok(()) => match auth.find_actor_by_email(&actor_email).await {
                        Ok(Some(_)) => {
                            ready.store(true, Ordering::SeqCst);
                            tracing::info!("mcp database ready");
                            break;
                        }
                        Ok(None) => tracing::error!(
                            "configured MCP local actor was not found; check MCP_LOCAL_ACTOR_EMAIL"
                        ),
                        Err(error) => {
                            tracing::warn!(%error, "mcp local actor lookup failed; retrying")
                        }
                    },
                    Err(error) => tracing::warn!(%error, "mcp auth bootstrap failed; retrying"),
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::AuthState;
    use crate::mcp::config::TEST_LOCAL_TOKEN;

    fn mcp() -> McpConfig {
        McpConfig {
            local_token: TEST_LOCAL_TOKEN.to_string(),
            local_actor_email: "alice@example.com".to_string(),
            ..McpConfig::default()
        }
    }

    #[tokio::test]
    async fn state_without_pool_reports_unknown_database() {
        let config = AppConfig::default();
        let state = McpState::for_tests(config, mcp(), None, Arc::new(AuthState::dev()));
        assert!(!state.database_ready());
        assert_eq!(state.database_label().await, "unknown");
    }

    #[tokio::test]
    async fn state_with_pool_is_unavailable_until_bootstrap_completes() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://user:pass@127.0.0.1:1/obolargus")
            .expect("lazy pool");
        let state = McpState::for_tests(
            AppConfig::default(),
            mcp(),
            Some(pool),
            Arc::new(AuthState::dev()),
        );
        assert_eq!(state.database_label().await, "unavailable");
        state.db_ready.store(true, Ordering::SeqCst);
        // The pool points at a closed port, so a latched flag must not keep
        // reporting ready after the database became unreachable.
        assert_eq!(state.database_label().await, "unavailable");
    }

    #[test]
    fn resolved_actor_email_prefers_the_local_override() {
        let config = AppConfig::default();
        let state = McpState::for_tests(config, mcp(), None, Arc::new(AuthState::dev()));
        assert_eq!(state.actor_email, "alice@example.com");
    }
}
