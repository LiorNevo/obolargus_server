//! Mandatory authorization for the standalone MCP service.
//!
//! Requests carry either the dedicated long-lived local token
//! (`MCP_LOCAL_TOKEN`, mapped to one configured actor) or an existing
//! Obolargus application access token; both resolve to the same
//! [`AuthUser`] the MCP dispatcher already reads, so ownership and
//! primary-owner scopes are unchanged (`data-model.md`
//! `Local Authorization Credential`). There is no anonymous path: the
//! service refuses to start with `AUTH_ENABLED=false`, and missing,
//! malformed, wrong, or revoked credentials are rejected before MCP
//! initialization, discovery, or dispatch.

use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, WWW_AUTHENTICATE};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::Arc;

use crate::auth::AuthUser;

use crate::mcp::state::McpState;

/// Compares a presented token with the configured token in constant time.
///
/// Both values are hashed with SHA-256 first so comparison cost and shape do
/// not depend on the secret, and the digest comparison never exits early.
pub fn local_token_matches(presented: &str, expected: &str) -> bool {
    let presented = Sha256::digest(presented.as_bytes());
    let expected = Sha256::digest(expected.as_bytes());
    presented
        .iter()
        .zip(expected.iter())
        .fold(0u8, |acc, (left, right)| acc | (left ^ right))
        == 0
}

/// Extracts the bearer credential from the request headers.
pub fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

/// Resolves the request actor from the presented credential.
///
/// Returns `Unauthorized` for missing/wrong/invalid credentials and
/// `Unavailable` when a valid local token maps to an actor that cannot be
/// resolved yet (database down before auth bootstrap completes); both are
/// fail-closed with no fallback actor.
async fn resolve_actor(state: &McpState, token: &str) -> Result<AuthUser, StatusCode> {
    if local_token_matches(token, &state.mcp.local_token) {
        // The production binary rejects AUTH_ENABLED=false at startup; the
        // dev/test harness constructs auth-disabled state directly.
        if !state.auth.settings.enabled {
            return Ok(AuthUser::dev());
        }
        return match state.auth.find_actor_by_email(&state.actor_email).await {
            Ok(Some(record)) => Ok(AuthUser::from_actor(&record)),
            Ok(None) | Err(_) => Err(StatusCode::SERVICE_UNAVAILABLE),
        };
    }
    state
        .auth
        .authenticate_access_token(token)
        .map_err(|_| StatusCode::UNAUTHORIZED)
}

/// Default-deny middleware for every MCP/status request except `/health`.
pub async fn require_authorization(
    State(state): State<Arc<McpState>>,
    mut request: Request,
    next: Next,
) -> Response {
    if request.uri().path() == "/health" {
        return next.run(request).await;
    }
    let Some(token) = bearer_token(request.headers()) else {
        return unauthorized();
    };
    match resolve_actor(&state, token).await {
        Ok(user) => {
            request.extensions_mut().insert(user);
            next.run(request).await
        }
        Err(StatusCode::UNAUTHORIZED) => unauthorized(),
        Err(_) => service_unavailable(),
    }
}

fn unauthorized() -> Response {
    // Deliberately generic: a rejection must not reveal which credential
    // type, actor, or setting failed.
    (
        StatusCode::UNAUTHORIZED,
        [(WWW_AUTHENTICATE, "Bearer")],
        axum::Json(json!({
            "error": {
                "code": "unauthorized",
                "message": "authentication required"
            }
        })),
    )
        .into_response()
}

fn service_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        axum::Json(json!({
            "error": {
                "code": "service_unavailable",
                "message": "authentication service unavailable; retry shortly"
            }
        })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_token_comparison_is_exact_and_constant_shape() {
        let token = "a-long-local-token-value-0123456789";
        assert!(local_token_matches(token, token));
        assert!(!local_token_matches(
            token,
            "a-long-local-token-value-012345678X"
        ));
        assert!(!local_token_matches("", token));
        assert!(!local_token_matches(token, ""));
    }

    #[test]
    fn bearer_extraction_accepts_only_non_empty_bearer_tokens() {
        let headers = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(AUTHORIZATION, value.parse().expect("header"));
            headers
        };
        assert_eq!(
            bearer_token(&headers("Bearer secret-token")),
            Some("secret-token")
        );
        assert_eq!(
            bearer_token(&headers("bearer secret-token")),
            Some("secret-token")
        );
        assert_eq!(bearer_token(&headers("Token secret-token")), None);
        assert_eq!(bearer_token(&headers("Bearer ")), None);
        assert_eq!(bearer_token(&HeaderMap::new()), None);
    }
}
