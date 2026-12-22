//! Move a position or a portion of a position between portfolios.

use std::str::FromStr;

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use chrono::NaiveDate;
use obolargus_core::domain::event::{EventType, NewEvent, create_event};
use obolargus_core::domain::id::{AssetId, DomainId, PortfolioId};
use obolargus_core::portfolio_tree::resolve_portfolio_paths;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::require_primary_owner;
use crate::routes::ApiResult;
use crate::routes::bx_wealth::{api_error, map_bx_error};

/// A position movement request.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct TransferRequest {
    /// Asset whose quantity moves.
    pub asset_id: Uuid,
    /// Portfolio receiving the quantity.
    pub to_portfolio_id: Uuid,
    /// Positive quantity to move; may be a fraction of the holding.
    pub quantity: String,
    /// Effective date of the movement (`YYYY-MM-DD`).
    pub effective_date: String,
}

/// `POST /api/portfolios/{portfolio_id}/transfers`
#[utoipa::path(
    post,
    path = "/api/portfolios/{portfolio_id}/transfers",
    tag = "portfolios",
    summary = "Move a position or a portion of one to another portfolio",
    params(("portfolio_id" = Uuid, Path, description = "Source portfolio id")),
    request_body = TransferRequest,
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Invalid movement", body = String),
        (status = 401, description = "Unauthorized", body = String),
        (status = 415, description = "Unsupported media type", body = String),
        (status = 422, description = "Unprocessable request", body = String),
        (status = 500, description = "Infrastructure failure", body = String),
        (status = 502, description = "Bad gateway", body = String),
        (status = 503, description = "Database unavailable", body = String)
    )
)]
pub async fn transfer(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(portfolio_id): Path<Uuid>,
    Json(request): Json<TransferRequest>,
) -> ApiResult<Value> {
    let pool = state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let owner = crate::portfolios::tree_owner(&auth);
    let has_tree: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM portfolio_tree_nodes WHERE owner_id = $1)")
            .bind(&owner)
            .fetch_one(pool)
            .await
            .map_err(|error| {
                tracing::error!(%error, "portfolio transfer tree lookup failed");
                api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "infrastructure",
                    "The position movement could not be completed.",
                )
            })?;
    if has_tree {
        let ids = [portfolio_id, request.to_portfolio_id];
        let paths = resolve_portfolio_paths(pool, &owner, &ids)
            .await
            .map_err(crate::portfolios::map_error)?;
        if !paths.contains_key(&portfolio_id) || !paths.contains_key(&request.to_portfolio_id) {
            return Err(api_error(
                StatusCode::NOT_FOUND,
                "not_found",
                "portfolio not found in the owner tree",
            ));
        }
    }
    let quantity = Decimal::from_str(&request.quantity).map_err(|_| {
        api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "quantity must be a decimal",
        )
    })?;
    if quantity <= Decimal::ZERO {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "quantity must be positive",
        ));
    }
    let effective_date =
        NaiveDate::parse_from_str(&request.effective_date, "%Y-%m-%d").map_err(|_| {
            api_error(
                StatusCode::BAD_REQUEST,
                "invalid_time",
                "effective_date must be YYYY-MM-DD",
            )
        })?;
    let event = create_event(
        pool,
        NewEvent {
            event_type: EventType::Transfer,
            effective_date,
            quantity_delta: -quantity,
            portfolio_id: PortfolioId::from_uuid(portfolio_id),
            asset_id: AssetId::from_uuid(request.asset_id),
            to_portfolio_id: Some(PortfolioId::from_uuid(request.to_portfolio_id)),
        },
    )
    .await
    .map_err(|error| {
        api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            format!("the position movement was rejected: {}", error_kind(&error)),
        )
    })?;
    Ok(Json(json!({
        "event_id": event.id,
        "event_type": "transfer",
        "portfolio_id": portfolio_id,
        "to_portfolio_id": request.to_portfolio_id,
        "asset_id": request.asset_id,
        "quantity": quantity.to_string(),
        "effective_date": effective_date,
    })))
}

/// Stable, non-sensitive error label; internal detail is never echoed to clients.
fn error_kind(error: &obolargus_core::domain::error::DomainError) -> &'static str {
    match error {
        obolargus_core::domain::error::DomainError::Validation(_) => "invalid movement",
        obolargus_core::domain::error::DomainError::InvariantViolation { .. } => {
            "invariant violation"
        }
        obolargus_core::domain::error::DomainError::Immutable { .. } => "immutable record",
        obolargus_core::domain::error::DomainError::CannotDelete { .. } => "cannot delete",
        obolargus_core::domain::error::DomainError::UnsupportedEventType { .. } => {
            "unsupported event type"
        }
        _ => "infrastructure",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use obolargus_core::domain::error::DomainError;

    #[test]
    fn error_labels_are_stable_and_non_sensitive() {
        let cases = [
            (
                DomainError::Validation("secret sql".into()),
                "invalid movement",
            ),
            (
                DomainError::InvariantViolation {
                    invariant: "x",
                    detail: "secret".into(),
                },
                "invariant violation",
            ),
            (DomainError::immutable_record("Event"), "immutable record"),
            (
                DomainError::cannot_delete("Portfolio", "id", "hidden"),
                "cannot delete",
            ),
            (
                DomainError::UnsupportedEventType {
                    event_type: "dividend".into(),
                },
                "unsupported event type",
            ),
            (
                DomainError::Infrastructure(sqlx::Error::RowNotFound),
                "infrastructure",
            ),
            (DomainError::not_found("Portfolio", "id"), "infrastructure"),
        ];
        for (error, expected) in cases {
            assert_eq!(error_kind(&error), expected);
        }
    }

    #[test]
    fn transfer_request_deserializes_expected_shape() -> Result<(), serde_json::Error> {
        let request: TransferRequest = serde_json::from_value(json!({
            "asset_id": Uuid::nil(),
            "to_portfolio_id": Uuid::nil(),
            "quantity": "1",
            "effective_date": "2026-03-01",
        }))?;
        assert_eq!(request.quantity, "1");
        assert_eq!(request.effective_date, "2026-03-01");
        Ok(())
    }
}
