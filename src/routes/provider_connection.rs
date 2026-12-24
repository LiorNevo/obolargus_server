//! Charles Schwab OAuth connection routes (API surface).
//!
//! Implements `specs/049-charles-schwab-data-source/contracts/data-load-api.md`.

#![forbid(unsafe_code)]

use axum::Json;
use axum::extract::{Extension, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use obolargus_core::market_data::error::MarketDataProviderError;

use crate::AppState;
use crate::auth::AuthUser;
use crate::market_data_provider::schwab_oauth::{
    ConnectionStart, PROVIDER_TYPE, ProviderConnectionStatus, SchwabConnectionService,
};
use crate::routes::{ApiResult, ErrorEnvelope};

const CONNECTION_PATH: &str = "/api/data-load/providers/charles_schwab/connection";

fn error(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
) -> (StatusCode, Json<ErrorEnvelope>) {
    (status, Json(ErrorEnvelope::new(code, message)))
}

fn map_flow_error(err: MarketDataProviderError) -> (StatusCode, Json<ErrorEnvelope>) {
    match err {
        MarketDataProviderError::Validation(message)
        | MarketDataProviderError::InvalidInput(message) => {
            let lower = message.to_ascii_lowercase();
            if lower.contains("redirect") && lower.contains("uri") && !lower.contains("past") {
                error(StatusCode::BAD_REQUEST, "invalid_redirect_uri", message)
            } else if lower.contains("state") {
                error(StatusCode::BAD_REQUEST, "invalid_state", message)
            } else {
                error(StatusCode::BAD_REQUEST, "oauth_callback_error", message)
            }
        }
        MarketDataProviderError::Unauthorized(message) => {
            error(StatusCode::BAD_GATEWAY, "oauth_exchange_failed", message)
        }
        MarketDataProviderError::Transient(_)
        | MarketDataProviderError::RateLimited { .. }
        | MarketDataProviderError::Infrastructure(_) => error(
            StatusCode::BAD_GATEWAY,
            "oauth_exchange_failed",
            "Charles Schwab token exchange failed; retry or reconnect.",
        ),
        MarketDataProviderError::NotFound(_) | MarketDataProviderError::Unsupported(_) => error(
            StatusCode::BAD_REQUEST,
            "oauth_callback_error",
            "Invalid connection request.",
        ),
        _ => error(
            StatusCode::BAD_REQUEST,
            "oauth_callback_error",
            "Invalid connection request.",
        ),
    }
}

fn service(
    state: &AppState,
) -> Result<&std::sync::Arc<SchwabConnectionService>, (StatusCode, Json<ErrorEnvelope>)> {
    state.schwab_connection.as_ref().ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "provider_not_configured",
            "Charles Schwab credentials are not configured on this server.",
        )
    })
}

fn require_primary_owner(
    state: &AppState,
    auth: &AuthUser,
) -> Result<(), (StatusCode, Json<ErrorEnvelope>)> {
    if state.auth.is_primary_owner(auth) {
        Ok(())
    } else {
        Err(error(
            StatusCode::FORBIDDEN,
            "primary_owner_required",
            "Only the primary owner may change Charles Schwab authorization.",
        ))
    }
}

/// Response body for connection status routes.
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ConnectionStatusBody {
    #[serde(flatten)]
    pub status: ProviderConnectionStatus,
}

/// Request body for completing a pasted redirect flow.
#[derive(Debug, Clone, Deserialize, utoipa::ToSchema)]
pub struct CompleteConnectionBody {
    /// Final redirect URL pasted from the browser.
    pub redirect_url: String,
}

/// `GET /api/data-load/providers/charles_schwab/connection`
#[utoipa::path(
    get,
    path = "/api/data-load/providers/charles_schwab/connection",
    tag = "data-load",
    summary = "Get Charles Schwab connection status",
    responses(
        (status = 200, description = "Safe connection status", body = ProviderConnectionStatus),
        (status = 401, description = "Unauthenticated", body = ErrorEnvelope)
    )
)]
pub async fn get_connection(
    State(state): State<AppState>,
    Extension(_auth): Extension<AuthUser>,
) -> ApiResult<ProviderConnectionStatus> {
    if let Some(service) = state.schwab_connection.as_ref() {
        return Ok(Json(service.status()));
    }
    Ok(Json(ProviderConnectionStatus {
        provider: PROVIDER_TYPE.to_string(),
        configured: false,
        credentials_present: false,
        state: obolargus_core::market_data::provider::SourceConnectionState::NotConnected,
        access_token_expires_at: None,
        refresh_token_expires_at: None,
        message: Some("Charles Schwab credentials are not configured.".to_string()),
    }))
}

/// `POST /api/data-load/providers/charles_schwab/connection/start`
#[utoipa::path(
    post,
    path = "/api/data-load/providers/charles_schwab/connection/start",
    tag = "data-load",
    summary = "Start Charles Schwab authorization flow",
    responses(
        (status = 200, description = "Authorize URL and state", body = ConnectionStart),
        (status = 401, description = "Unauthenticated", body = ErrorEnvelope),
        (status = 403, description = "Primary owner required", body = ErrorEnvelope),
        (status = 503, description = "Provider not configured", body = ErrorEnvelope)
    )
)]
pub async fn start_connection(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> ApiResult<ConnectionStart> {
    require_primary_owner(&state, &auth)?;
    let service = service(&state)?;
    let start = service.start(&auth.actor_id).map_err(map_flow_error)?;
    tracing::info!(provider = PROVIDER_TYPE, actor = %auth.actor_id, "charles schwab authorization flow started");
    Ok(Json(start))
}

/// `POST /api/data-load/providers/charles_schwab/connection/complete`
#[utoipa::path(
    post,
    path = "/api/data-load/providers/charles_schwab/connection/complete",
    tag = "data-load",
    summary = "Complete Charles Schwab authorization flow with pasted redirect URL",
    request_body = CompleteConnectionBody,
    responses(
        (status = 200, description = "Safe connection status", body = ProviderConnectionStatus),
        (status = 400, description = "Invalid redirect/callback/state", body = ErrorEnvelope),
        (status = 401, description = "Unauthenticated", body = ErrorEnvelope),
        (status = 403, description = "Primary owner required", body = ErrorEnvelope),
        (status = 502, description = "Token exchange failed", body = ErrorEnvelope),
        (status = 503, description = "Provider not configured", body = ErrorEnvelope)
    )
)]
pub async fn complete_connection(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(body): Json<CompleteConnectionBody>,
) -> ApiResult<ProviderConnectionStatus> {
    require_primary_owner(&state, &auth)?;
    let service = service(&state)?;
    let status = service
        .complete(&auth.actor_id, &body.redirect_url)
        .await
        .map_err(map_flow_error)?;
    tracing::info!(provider = PROVIDER_TYPE, actor = %auth.actor_id, state = ?status.state, "charles schwab authorization flow completed");
    Ok(Json(status))
}

/// `DELETE /api/data-load/providers/charles_schwab/connection`
#[utoipa::path(
    delete,
    path = "/api/data-load/providers/charles_schwab/connection",
    tag = "data-load",
    summary = "Disconnect Charles Schwab authorization",
    responses(
        (status = 200, description = "Safe connection status (not_connected)", body = ProviderConnectionStatus),
        (status = 401, description = "Unauthenticated", body = ErrorEnvelope),
        (status = 403, description = "Primary owner required", body = ErrorEnvelope),
        (status = 503, description = "Provider not configured", body = ErrorEnvelope)
    )
)]
pub async fn disconnect_connection(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> ApiResult<ProviderConnectionStatus> {
    require_primary_owner(&state, &auth)?;
    let service = service(&state)?;
    let status = service.disconnect().map_err(map_flow_error)?;
    tracing::info!(provider = PROVIDER_TYPE, actor = %auth.actor_id, state = ?status.state, "charles schwab authorization disconnected");
    Ok(Json(status))
}

/// Compile-time guard that documents the canonical route base.
pub const fn connection_path() -> &'static str {
    CONNECTION_PATH
}
