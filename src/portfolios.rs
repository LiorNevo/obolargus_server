//! Shared owner-scope and error mapping for the unified portfolio tree API.

use axum::Json;
use axum::http::StatusCode;
use chrono::Utc;
use sqlx::PgPool;

use obolargus_core::portfolio_tree::{
    PortfolioTreeError, PortfolioTreeRoots, ensure_portfolio_tree,
};

use crate::AppState;
use crate::auth::AuthUser;
use crate::routes::ErrorEnvelope;

/// Canonical tree owner for a request.
pub fn tree_owner(auth: &AuthUser) -> String {
    auth.owner_id.clone()
}

/// Ensure the caller's tree exists (adopting primary/local BX sentinel data).
pub async fn ensure_tree(
    pool: &PgPool,
    state: &AppState,
    auth: &AuthUser,
) -> Result<PortfolioTreeRoots, PortfolioTreeError> {
    let owner = tree_owner(auth);
    let adopt = crate::bx_wealth::owner::is_primary_owner(state, auth);
    ensure_portfolio_tree(pool, &owner, adopt, Utc::now()).await
}

/// Map a core portfolio tree error to the shared JSON error envelope.
pub fn map_error(error: PortfolioTreeError) -> (StatusCode, Json<ErrorEnvelope>) {
    let status = match &error {
        PortfolioTreeError::Validation(_) => StatusCode::BAD_REQUEST,
        PortfolioTreeError::NotFound(_) => StatusCode::NOT_FOUND,
        PortfolioTreeError::Forbidden(_) => StatusCode::FORBIDDEN,
        PortfolioTreeError::Conflict(_) => StatusCode::CONFLICT,
        PortfolioTreeError::Temporal(temporal) => match temporal {
            obolargus_core::temporal::error::TemporalError::InvalidTime { .. } => {
                StatusCode::BAD_REQUEST
            }
            obolargus_core::temporal::error::TemporalError::UnknownSubject { .. } => {
                StatusCode::NOT_FOUND
            }
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        },
        PortfolioTreeError::Database(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let message = match &error {
        PortfolioTreeError::Database(_) => "The portfolio tree could not be read.".to_string(),
        PortfolioTreeError::Temporal(_) if status == StatusCode::INTERNAL_SERVER_ERROR => {
            "The portfolio valuation could not be completed.".to_string()
        }
        other => other.to_string(),
    };
    let mut envelope = ErrorEnvelope::new(error.code(), message);
    if matches!(error, PortfolioTreeError::Database(_)) {
        tracing::error!(error = %error, "portfolio tree database failure");
        envelope = ErrorEnvelope::new("infrastructure", "The portfolio tree could not be read.");
    }
    (status, Json(envelope))
}

#[cfg(test)]
mod tests {
    use super::*;
    use obolargus_core::temporal::error::TemporalError;

    #[test]
    fn map_error_covers_not_found_temporal_and_database_branches() {
        let (status, Json(body)) = map_error(PortfolioTreeError::NotFound("missing".to_string()));
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body.error.code, "not_found");

        let (status, Json(body)) = map_error(PortfolioTreeError::Temporal(
            TemporalError::UnknownSubject {
                subject: "portfolio".to_string(),
                id: "missing".to_string(),
            },
        ));
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body.error.code, "not_found");

        let (status, Json(body)) =
            map_error(PortfolioTreeError::Temporal(TemporalError::Retention {
                detail: "unavailable".to_string(),
            }));
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body.error.code, "infrastructure");
        assert_eq!(
            body.error.message,
            "The portfolio valuation could not be completed."
        );

        let (status, Json(body)) =
            map_error(PortfolioTreeError::Database(sqlx::Error::RowNotFound));
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body.error.code, "infrastructure");
        assert_eq!(body.error.message, "The portfolio tree could not be read.");
    }
}
