//! HTTP routes for the BX Wealth workspace.
//!
//! The route handlers are added incrementally by the feature tasks. Shared
//! error, pagination, and response helpers live here.

pub mod datasets;
pub mod documents;
pub mod migrations;
pub mod portfolios;
pub mod runs;
pub mod status;
pub mod tax;

use axum::Json;
use axum::http::StatusCode;
use obolargus_core::bx_wealth::BxWealthError;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Standard BX Wealth error body.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ApiErrorBody {
    /// Error details.
    pub error: ApiErrorDetail,
}

/// One BX Wealth error.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ApiErrorDetail {
    /// Stable machine-readable code.
    pub code: String,
    /// Human-readable message.
    pub message: String,
}

/// Result alias for BX Wealth handlers.
pub type BxApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiErrorBody>)>;

/// Build an error response.
pub fn api_error(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
) -> (StatusCode, Json<ApiErrorBody>) {
    (
        status,
        Json(ApiErrorBody {
            error: ApiErrorDetail {
                code: code.to_string(),
                message: message.into(),
            },
        }),
    )
}

/// Map a typed BX Wealth error to HTTP.
pub fn map_bx_error(error: BxWealthError) -> (StatusCode, Json<ApiErrorBody>) {
    let message = error.to_string();
    match error {
        BxWealthError::CorpusUnavailable(_) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "corpus_unavailable",
            message,
        ),
        BxWealthError::UnreadableDocument { .. }
        | BxWealthError::AmbiguousDocument { .. }
        | BxWealthError::UnknownFund(_)
        | BxWealthError::ParseError { .. }
        | BxWealthError::Validation(_) => {
            api_error(StatusCode::BAD_REQUEST, "validation_error", message)
        }
        BxWealthError::ReconciliationFailed(_) => api_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "verification_failed",
            message,
        ),
        BxWealthError::DatasetNotApproved(_) | BxWealthError::StaleDataset { .. } => {
            api_error(StatusCode::CONFLICT, "conflict", message)
        }
        BxWealthError::SchemaMismatch { .. } => {
            api_error(StatusCode::CONFLICT, "conflict", message)
        }
        BxWealthError::ChecksumMismatch { .. } | BxWealthError::PackageInvalid(_) => api_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "verification_failed",
            message,
        ),
        BxWealthError::DecryptionFailed(_) => api_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "verification_failed",
            message,
        ),
        BxWealthError::OwnerDenied(_) => api_error(StatusCode::FORBIDDEN, "forbidden", message),
        BxWealthError::NotFound(_) => api_error(StatusCode::NOT_FOUND, "not_found", message),
        BxWealthError::Conflict(_) => api_error(StatusCode::CONFLICT, "conflict", message),
        BxWealthError::StorageFailure(_) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_failure",
            message,
        ),
    }
}

/// Common pagination query.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct Pagination {
    /// Page size, 1–200.
    pub limit: Option<u32>,
    /// Offset.
    pub offset: Option<u32>,
}

impl Pagination {
    /// Normalized limit.
    pub fn limit(&self) -> i64 {
        self.limit.unwrap_or(50).clamp(1, 200) as i64
    }

    /// Normalized offset.
    pub fn offset(&self) -> i64 {
        self.offset.unwrap_or(0) as i64
    }
}

/// A paginated response.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Page<T> {
    /// Items.
    pub items: Vec<T>,
    /// Total count.
    pub total: i64,
    /// Page size.
    pub limit: i64,
    /// Offset.
    pub offset: i64,
}

impl<T> Page<T> {
    /// Build a page.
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
    use obolargus_core::bx_wealth::error::BxWealthError;

    #[test]
    fn every_bx_error_maps_to_an_http_status() {
        let cases = [
            (
                BxWealthError::CorpusUnavailable("missing".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                BxWealthError::UnreadableDocument {
                    document_key: "doc".into(),
                    reason: "bad".into(),
                },
                StatusCode::BAD_REQUEST,
            ),
            (
                BxWealthError::AmbiguousDocument {
                    document_key: "doc".into(),
                    reason: "bad".into(),
                },
                StatusCode::BAD_REQUEST,
            ),
            (
                BxWealthError::UnknownFund("X".into()),
                StatusCode::BAD_REQUEST,
            ),
            (
                BxWealthError::ParseError {
                    document_key: "doc".into(),
                    reason: "bad".into(),
                },
                StatusCode::BAD_REQUEST,
            ),
            (
                BxWealthError::Validation("bad".into()),
                StatusCode::BAD_REQUEST,
            ),
            (
                BxWealthError::ReconciliationFailed("bad".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                BxWealthError::DatasetNotApproved("bad".into()),
                StatusCode::CONFLICT,
            ),
            (
                BxWealthError::StaleDataset {
                    expected: 1,
                    actual: 2,
                },
                StatusCode::CONFLICT,
            ),
            (
                BxWealthError::SchemaMismatch {
                    expected: "0021".into(),
                    actual: "0022".into(),
                },
                StatusCode::CONFLICT,
            ),
            (
                BxWealthError::ChecksumMismatch {
                    subject: "doc".into(),
                    expected: "a".into(),
                    actual: "b".into(),
                },
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                BxWealthError::PackageInvalid("bad".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                BxWealthError::DecryptionFailed("bad".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                BxWealthError::OwnerDenied("bad".into()),
                StatusCode::FORBIDDEN,
            ),
            (BxWealthError::NotFound("bad".into()), StatusCode::NOT_FOUND),
            (BxWealthError::Conflict("bad".into()), StatusCode::CONFLICT),
            (
                BxWealthError::StorageFailure("bad".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];
        for (error, expected) in cases {
            assert_eq!(map_bx_error(error).0, expected);
        }
    }

    #[test]
    fn pagination_defaults_and_clamps() {
        let default = Pagination {
            limit: None,
            offset: None,
        };
        assert_eq!(default.limit(), 50);
        assert_eq!(default.offset(), 0);
        let high = Pagination {
            limit: Some(999),
            offset: Some(10),
        };
        assert_eq!(high.limit(), 200);
        assert_eq!(high.offset(), 10);
        let zero = Pagination {
            limit: Some(0),
            offset: Some(0),
        };
        assert_eq!(zero.limit(), 1);
    }
}
