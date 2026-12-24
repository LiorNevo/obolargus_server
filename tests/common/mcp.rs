//! Shared auth fixture for REST integration tests.
//!
//! The MCP session harness lives in `obolargus_server/tests/mcp_support/mcp.rs`
//! with the extracted service (spec 048).

#![allow(dead_code)]

use sqlx::PgPool;
use uuid::Uuid;

use obolargus_server::AppState;

use super::auth;

/// A persisted test database fixture when `TEST_DATABASE_URL` is configured.
pub async fn test_pool() -> Option<(PgPool, obolargus_core::common::PoolGuard)> {
    obolargus_core::common::tx_pool().await
}

/// Auth-enabled state with Alice (primary owner) and Bob (regular user).
pub struct AuthFixture {
    /// Application state with the optional pool wired.
    pub state: AppState,
    /// Access token for Alice.
    pub alice_token: String,
    /// Access token for Bob.
    pub bob_token: String,
    /// Actor id of Alice.
    pub alice_id: Uuid,
    /// Actor id of Bob.
    pub bob_id: Uuid,
}

/// Builds an auth-enabled fixture; pass `None` for no-database tests.
pub fn auth_fixture(pool: Option<PgPool>) -> AuthFixture {
    let mut harness = auth::auth_harness();
    harness.state.pool = pool;
    let alice = auth::seed_actor(&harness.state.auth, auth::ALICE, Some("alice-sub"));
    let bob = auth::seed_actor(&harness.state.auth, auth::BOB, Some("bob-sub"));
    let alice_token = auth::access_token(&harness.state.auth, &alice);
    let bob_token = auth::access_token(&harness.state.auth, &bob);
    AuthFixture {
        state: harness.state,
        alice_token,
        bob_token,
        alice_id: alice.id,
        bob_id: bob.id,
    }
}
