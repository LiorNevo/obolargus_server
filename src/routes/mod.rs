//! HTTP route modules for the API server.

pub mod assets;
pub mod auth;
pub mod automation;
pub mod bx_wealth;
pub mod calendar;
pub mod data_load;
pub mod documents;
pub mod domain;
pub mod health;
pub mod imports;
pub(crate) mod load_cancellation;
pub mod market_data;
pub mod morpheus;
pub mod portfolio_transfers;
pub mod portfolios;
pub mod provider_connection;
pub mod tax;
pub mod temporal;

use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Standard error envelope used by every API surface.
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ErrorEnvelope {
    /// Error payload.
    pub error: ApiError,
}

/// One API error.
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ApiError {
    /// Stable machine-readable code.
    pub code: String,
    /// Human-readable message.
    pub message: String,
    /// Optional structured context (field/limit/actual, existing id).
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub details: Option<Value>,
}

/// Feature-module alias for the shared envelope.
pub type ApiErrorBody = ErrorEnvelope;

/// Feature-module alias for the shared error payload.
pub type ApiErrorDetail = ApiError;

/// Canonical handler result alias for routes that return the shared envelope.
pub type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ErrorEnvelope>)>;

impl ApiError {
    /// Builds an error payload without details.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            details: None,
        }
    }
}

impl ErrorEnvelope {
    /// Builds an envelope without details.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error: ApiError::new(code, message),
        }
    }

    /// Adds structured details.
    pub fn with_details(mut self, details: Value) -> Self {
        self.error.details = Some(details);
        self
    }

    /// Builds a JSON response, optionally with `Retry-After`.
    pub fn response(self, status: StatusCode, retry_after: Option<u64>) -> Response {
        let mut response = (status, Json(self)).into_response();
        if let Some(seconds) = retry_after
            && let Ok(value) = HeaderValue::from_str(&seconds.to_string())
        {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
        response
    }

    /// Convenience for validation errors.
    pub fn validation(message: impl Into<String>) -> Self {
        Self::new("validation_error", message)
    }

    /// Convenience for limit errors with field/limit/actual.
    pub fn limit(field: &str, limit: i64, actual: i64, message: impl Into<String>) -> Self {
        Self::new("limit_exceeded", message).with_details(json!({
            "field": field,
            "limit": limit,
            "actual": actual,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    #[test]
    fn envelope_builders_carry_code_message_and_details() {
        let plain = ErrorEnvelope::new("not_found", "missing");
        assert_eq!(plain.error.code, "not_found");
        assert_eq!(plain.error.message, "missing");
        assert!(plain.error.details.is_none());

        let detailed = plain.with_details(json!({ "id": 7 }));
        assert_eq!(detailed.error.details.as_ref().expect("details")["id"], 7);

        assert_eq!(
            ErrorEnvelope::validation("bad").error.code,
            "validation_error"
        );
        let limit = ErrorEnvelope::limit("limit", 10, 11, "too many");
        assert_eq!(limit.error.code, "limit_exceeded");
        assert_eq!(limit.error.details.as_ref().expect("details")["actual"], 11);
    }

    #[tokio::test]
    async fn response_sets_retry_after_and_serializes_the_envelope() {
        let response = ErrorEnvelope::new("rate_limited", "wait")
            .response(StatusCode::TOO_MANY_REQUESTS, Some(7));
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            response
                .headers()
                .get(header::RETRY_AFTER)
                .expect("retry-after"),
            "7"
        );
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(value["error"]["code"], "rate_limited");
        assert_eq!(value["error"]["message"], "wait");
    }
}
