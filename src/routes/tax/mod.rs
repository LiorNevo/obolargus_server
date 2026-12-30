//! US tax planning REST routes (spec 051).

pub mod documents;
pub mod forecasts;
pub mod overview;
pub mod returns;

use axum::Json;
use axum::http::StatusCode;
use obolargus_core::tax::error::TaxError;
use obolargus_core::tax::intake::{TaxRuntime, ensure_household};
use obolargus_core::tax::ocr::engine_from_models_dir;
use sqlx::PgPool;

use crate::AppState;
use crate::auth::AuthUser;
use crate::imports_state::ImportRuntime;
use crate::routes::{ApiErrorBody, ErrorEnvelope};

/// Map a tax-domain error into the shared JSON error envelope.
pub fn map_error(error: TaxError) -> (StatusCode, Json<ErrorEnvelope>) {
    let code = error.code();
    let message = error.user_message();
    let status = match error {
        TaxError::Validation(_) => StatusCode::BAD_REQUEST,
        TaxError::NotFound(_) => StatusCode::NOT_FOUND,
        TaxError::Conflict(_) => StatusCode::CONFLICT,
        TaxError::Unreadable(_) | TaxError::EfileValidation(_) => StatusCode::UNPROCESSABLE_ENTITY,
        TaxError::OcrUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        TaxError::Encryption(_) | TaxError::Database(_) | TaxError::Io(_) | TaxError::Json(_) => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    if status.is_server_error() {
        tracing::error!(%error, "tax request failed");
    }
    (status, Json(ErrorEnvelope::new(code, message)))
}

/// Error helper for missing database pool.
pub fn pool_error() -> (StatusCode, Json<ApiErrorBody>) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(ErrorEnvelope::new(
            "database_unavailable",
            "no database pool configured",
        )),
    )
}

/// Require a database pool.
pub fn require_pool(state: &AppState) -> Result<&PgPool, (StatusCode, Json<ApiErrorBody>)> {
    state.pool.as_ref().ok_or_else(pool_error)
}

/// Build the tax runtime (encrypted import storage + local OCR engine).
pub fn tax_runtime(state: &AppState) -> TaxRuntime {
    let import_runtime = ImportRuntime::from_config(&state.config);
    let models = state.config.tax_ocr_models_dir.trim();
    let ocr = engine_from_models_dir(if models.is_empty() {
        None
    } else {
        Some(models)
    });
    TaxRuntime {
        storage: import_runtime.storage,
        ocr,
    }
}

/// Ensure the caller's household exists, mapping errors.
pub async fn caller_household_id(
    pool: &PgPool,
    owner_id: &str,
) -> Result<uuid::Uuid, (StatusCode, Json<ApiErrorBody>)> {
    ensure_household(pool, owner_id)
        .await
        .map(|h| h.id)
        .map_err(map_error)
}

/// Ensure an owner id from authentication is present in handlers.
pub fn owner_of(auth: &AuthUser) -> &str {
    &auth.owner_id
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AppState;
    use crate::config::AppConfig;

    #[test]
    fn maps_every_tax_error_variant_to_its_status() {
        let json_error = serde_json::from_str::<serde_json::Value>("{").expect_err("json");
        let cases = [
            (TaxError::Validation("v".into()), StatusCode::BAD_REQUEST),
            (TaxError::NotFound("n".into()), StatusCode::NOT_FOUND),
            (TaxError::Conflict("c".into()), StatusCode::CONFLICT),
            (
                TaxError::Unreadable("u".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                TaxError::EfileValidation("e".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                TaxError::OcrUnavailable("o".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                TaxError::Encryption("x".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                TaxError::Database(sqlx::Error::RowNotFound),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                TaxError::Io(std::io::Error::other("io")),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                TaxError::Json(json_error),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];
        for (error, expected) in cases {
            let (status, _payload) = map_error(error);
            assert_eq!(status, expected);
        }
    }

    #[test]
    fn exposes_pool_error_owner_and_runtime_helpers() {
        let (status, _payload) = pool_error();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let user = AuthUser::dev();
        assert_eq!(owner_of(&user), user.owner_id);

        let config = AppConfig {
            tax_ocr_models_dir: "/nonexistent-tax-models".to_string(),
            ..AppConfig::default()
        };
        let state = AppState::new(config, None).expect("state");
        let runtime = tax_runtime(&state);
        assert!(!runtime.ocr.is_available());
    }
}
