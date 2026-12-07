//! HTTP surface for the automation flow engine.
//!
//! Implements `specs/030-automation-workflow-engine/contracts/http-api.md`.

pub mod audit;
pub mod catalog;
pub mod events;
pub mod flows;
pub mod messages;
pub mod runs;
pub mod triggers;
pub mod versions;

use axum::Json;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use obolargus_core::automation::error::AutomationError;

use crate::AppState;

pub use crate::routes::{ApiError as ApiErrorDetail, ErrorEnvelope as ApiErrorBody};

/// Error response alias used by every automation handler.
pub type ApiError = (StatusCode, Json<Box<ApiErrorBody>>);

/// Successful JSON response alias.
pub type ApiResult<T> = Result<Json<T>, ApiError>;

/// Builds an error response.
pub fn api_error(status: StatusCode, code: &str, message: impl Into<String>) -> ApiError {
    (
        status,
        Json(Box::new(ApiErrorBody {
            error: ApiErrorDetail {
                code: code.to_string(),
                message: message.into(),
                details: None,
            },
        })),
    )
}

/// Maps a domain error to the contract envelope.
pub fn map_error(error: AutomationError) -> ApiError {
    match error {
        AutomationError::Validation(message) => {
            api_error(StatusCode::BAD_REQUEST, "validation_error", message)
        }
        AutomationError::NotFound(message) => {
            api_error(StatusCode::NOT_FOUND, "not_found", message)
        }
        AutomationError::Conflict(message) => api_error(StatusCode::CONFLICT, "conflict", message),
        AutomationError::Unsupported(message) => api_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_flow",
            message,
        ),
        AutomationError::PayloadTooLarge(message) => {
            api_error(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", message)
        }
        AutomationError::Infrastructure(message) => {
            tracing::error!(error = %message, "automation infrastructure failure");
            api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "service_unavailable",
                "The automation service is temporarily unavailable.",
            )
        }
        AutomationError::Internal(message) => {
            tracing::error!(error = %message, "automation internal failure");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "The automation request could not be completed.",
            )
        }
    }
}

/// Requires a configured database pool.
pub fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, ApiError> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "service_unavailable",
            "no database pool configured",
        )
    })
}

/// Requires the automation feature flag.
pub fn require_enabled(state: &AppState) -> Result<(), ApiError> {
    if state.config.automation_enabled {
        Ok(())
    } else {
        Err(api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "service_unavailable",
            "automation is disabled",
        ))
    }
}

/// Common pagination query.
#[derive(Debug, Clone, Copy, Deserialize, utoipa::IntoParams)]
pub struct Pagination {
    /// Page size (default 50, max 200).
    #[serde(default)]
    pub limit: Option<i64>,
    /// Offset (default 0).
    #[serde(default)]
    pub offset: Option<i64>,
}

impl Pagination {
    /// Returns `(limit, offset)` clamped to contract bounds.
    pub fn bounds(self) -> (i64, i64) {
        let limit = self.limit.unwrap_or(50).clamp(1, 200);
        let offset = self.offset.unwrap_or(0).max(0);
        (limit, offset)
    }
}

/// Paginated response envelope.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct Page<T> {
    /// Page items.
    pub items: Vec<T>,
    /// Total matching rows.
    pub total: i64,
    /// Page size.
    pub limit: i64,
    /// Offset.
    pub offset: i64,
}

impl<T> Page<T> {
    /// Builds a page.
    pub fn new(items: Vec<T>, total: i64, limit: i64, offset: i64) -> Self {
        Self {
            items,
            total,
            limit,
            offset,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AppConfig;

    #[test]
    fn pagination_clamps_limit_and_offset() {
        assert_eq!(
            Pagination {
                limit: None,
                offset: None
            }
            .bounds(),
            (50, 0)
        );
        assert_eq!(
            Pagination {
                limit: Some(0),
                offset: Some(-5)
            }
            .bounds(),
            (1, 0)
        );
        assert_eq!(
            Pagination {
                limit: Some(999),
                offset: Some(12)
            }
            .bounds(),
            (200, 12)
        );
    }

    #[test]
    fn page_builder_preserves_values() {
        let page = Page::new(vec![1, 2], 2, 50, 0);
        assert_eq!(page.items, vec![1, 2]);
        assert_eq!(page.total, 2);
        assert_eq!(page.limit, 50);
        assert_eq!(page.offset, 0);
    }

    #[test]
    fn map_error_covers_every_variant() {
        let cases = [
            (
                AutomationError::Validation("bad".into()),
                StatusCode::BAD_REQUEST,
            ),
            (
                AutomationError::NotFound("missing".into()),
                StatusCode::NOT_FOUND,
            ),
            (
                AutomationError::Conflict("conflict".into()),
                StatusCode::CONFLICT,
            ),
            (
                AutomationError::Unsupported("nope".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                AutomationError::PayloadTooLarge("big".into()),
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (
                AutomationError::Infrastructure("down".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                AutomationError::Internal("boom".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];
        for (error, status) in cases {
            assert_eq!(map_error(error).0, status);
        }
    }

    #[test]
    fn pool_and_enabled_guards_report_service_unavailable() {
        let config = AppConfig {
            automation_enabled: false,
            ..AppConfig::default()
        };
        let state = crate::AppState::new(config, None).expect("state");
        assert_eq!(
            require_pool(&state).expect_err("no pool").0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            require_enabled(&state).expect_err("disabled").0,
            StatusCode::SERVICE_UNAVAILABLE
        );

        let config = AppConfig {
            automation_enabled: true,
            ..AppConfig::default()
        };
        let state = crate::AppState::new(config, None).expect("state");
        assert!(require_enabled(&state).is_ok());
    }
}
