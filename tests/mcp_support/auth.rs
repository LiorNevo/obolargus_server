//! Authentication fixture for the standalone MCP tests.
//!
//! Mirrors the server-side harness (mock Google verifier, in-memory actor
//! registry, token factory) but builds an [`McpState`] so tests exercise the
//! extracted service's authorization paths, including existing JWT access
//! tokens and the dedicated local token.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use obolargus_server::auth::actor::ActorRecord;
use obolargus_server::auth::google::{GoogleAuthError, GoogleVerifier, VerifiedGoogleIdentity};
use obolargus_server::auth::jwt::TokenService;
use obolargus_server::auth::{AuthSettings, AuthState};
use obolargus_server::config::AppConfig;
use obolargus_server::mcp::config::{McpConfig, TEST_LOCAL_TOKEN};
use obolargus_server::mcp::state::McpState;
use sqlx::PgPool;

/// Allowlisted test accounts.
pub const ALICE: &str = "alice@example.com";
/// A second allowlisted test account.
pub const BOB: &str = "bob@example.com";

/// Google verifier with an explicit token → identity map.
#[derive(Default)]
pub struct MockGoogleVerifier {
    responses: Mutex<HashMap<String, Result<VerifiedGoogleIdentity, GoogleAuthError>>>,
}

impl MockGoogleVerifier {
    /// Registers a successful verification for `token`.
    pub fn allow(&self, token: &str, sub: &str, email: &str) {
        self.insert(
            token,
            Ok(VerifiedGoogleIdentity {
                sub: sub.to_string(),
                email: email.to_string(),
            }),
        );
    }

    /// Registers an invalid-credential result for `token`.
    pub fn reject(&self, token: &str) {
        self.insert(
            token,
            Err(GoogleAuthError::InvalidCredential("fixture".to_string())),
        );
    }

    fn insert(&self, token: &str, result: Result<VerifiedGoogleIdentity, GoogleAuthError>) {
        if let Ok(mut responses) = self.responses.lock() {
            responses.insert(token.to_string(), result);
        }
    }
}

#[async_trait]
impl GoogleVerifier for MockGoogleVerifier {
    async fn verify(&self, token: &str) -> Result<VerifiedGoogleIdentity, GoogleAuthError> {
        self.responses
            .lock()
            .map_err(|_| GoogleAuthError::Unavailable("poisoned mock".to_string()))?
            .get(token)
            .cloned()
            .unwrap_or_else(|| {
                Err(GoogleAuthError::InvalidCredential(
                    "unknown fixture token".to_string(),
                ))
            })
    }
}

/// Authentication settings used by the tests (primary owner = Alice).
pub fn settings() -> AuthSettings {
    AuthSettings {
        enabled: true,
        google_client_id: "test-client.apps.googleusercontent.com".to_string(),
        allowed_emails: [ALICE.to_string(), BOB.to_string()].into_iter().collect(),
        primary_owner_email: ALICE.to_string(),
        jwt_secret: "test-jwt-secret-that-is-at-least-32-bytes".to_string(),
        access_ttl_minutes: 15,
        refresh_ttl_days: 7,
    }
}

/// An auth-enabled MCP state plus its verifier.
pub struct AuthHarness {
    /// State wired into the MCP router.
    pub state: Arc<McpState>,
    /// Authentication state, for seeding actors and issuing tokens.
    pub auth: Arc<AuthState>,
    /// Mock Google verifier.
    pub verifier: Arc<MockGoogleVerifier>,
}

/// Builds an auth-enabled state with an in-memory actor registry.
pub fn auth_harness() -> AuthHarness {
    build_harness(None, AppConfig::default())
}

/// Builds an auth-enabled state wired to an optional database pool.
pub fn auth_harness_with_pool(pool: Option<PgPool>) -> AuthHarness {
    build_harness(pool, AppConfig::default())
}

/// Builds an auth-enabled state with custom configuration.
pub fn auth_harness_with_pool_and_config(pool: Option<PgPool>, config: AppConfig) -> AuthHarness {
    build_harness(pool, config)
}

fn build_harness(pool: Option<PgPool>, config: AppConfig) -> AuthHarness {
    let verifier = Arc::new(MockGoogleVerifier::default());
    let dyn_verifier: Arc<dyn GoogleVerifier> = verifier.clone();
    let auth = Arc::new(AuthState::new_in_memory(settings(), dyn_verifier));
    let state = McpState::for_tests(config, mcp_config(), pool, auth.clone());
    AuthHarness {
        state,
        auth,
        verifier,
    }
}

/// MCP config for fixtures: local token configured, mapped to Alice.
pub fn mcp_config() -> McpConfig {
    McpConfig {
        local_token: TEST_LOCAL_TOKEN.to_string(),
        local_actor_email: ALICE.to_string(),
        ..McpConfig::default()
    }
}

/// Seeds an actor into the in-memory registry.
pub fn seed_actor(auth: &AuthState, email: &str, sub: Option<&str>) -> ActorRecord {
    auth.seed_actor(email, sub)
}

/// Issues a valid access token for `actor`.
pub fn access_token(auth: &AuthState, actor: &ActorRecord) -> String {
    auth.issue_tokens(actor).expect("test tokens").access_token
}

/// Issues an access token that is already expired.
pub fn expired_access_token(auth: &AuthState, actor: &ActorRecord) -> String {
    TokenService::with_ttl_seconds(&auth.settings.jwt_secret, -60, -60)
        .issue_access(&actor.id.to_string())
        .expect("expired token")
}
