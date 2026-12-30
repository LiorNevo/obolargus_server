//! Tax overview, archive ingestion, and baseline routes.

use std::collections::HashMap;

use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use obolargus_core::tax::intake::{
    baseline_response, create_ingest_job, ensure_household, overview, process_ingest_job,
};
use serde_json::{Value, json};

use crate::AppState;
use crate::auth::AuthUser;
use crate::routes::tax::{map_error, require_pool, tax_runtime};

/// `GET /api/tax/overview`
#[utoipa::path(
    get,
    path = "/api/tax/overview",
    tag = "tax",
    summary = "Tax workspace overview",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn get_overview(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let value = overview(pool, &auth.owner_id).await.map_err(map_error)?;
    Ok(Json(value))
}

/// `POST /api/tax/archive/ingest`
#[utoipa::path(
    post,
    path = "/api/tax/archive/ingest",
    tag = "tax",
    summary = "Ingest the US tax archive folder",
    responses(
        (status = 202, description = "Accepted", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 409, description = "Ingest already running", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn ingest_archive(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(body): Json<Value>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let requested_folder = body
        .get("folder")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string);
    let configured_folder = state.config.tax_archive_folder.trim();
    let folder = requested_folder
        .or_else(|| (!configured_folder.is_empty()).then(|| configured_folder.to_string()))
        .ok_or_else(|| {
            map_error(obolargus_core::tax::error::TaxError::Validation(
                "archive folder is required when TAX_ARCHIVE_FOLDER is unset".to_string(),
            ))
        })?;
    let tax_years: Vec<i32> = body
        .get("tax_years")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_i64().map(|n| n as i32))
                .collect()
        })
        .unwrap_or_default();
    let include_out_of_scope = body
        .get("include_out_of_scope_catalog")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let household = ensure_household(pool, &auth.owner_id)
        .await
        .map_err(map_error)?;
    // Reject concurrent running ingest for this owner.
    let running: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM tax_ingest_jobs WHERE owner_id=$1 AND kind='archive_ingest' AND status IN ('queued','running')",
    )
    .bind(&auth.owner_id)
    .fetch_one(pool)
    .await
    .map_err(|e| map_error(e.into()))?;
    if running > 0 {
        return Err(map_error(obolargus_core::tax::error::TaxError::Conflict(
            "an archive ingest job is already running for this owner".to_string(),
        )));
    }
    let job = create_ingest_job(
        pool,
        &auth.owner_id,
        household.id,
        "archive_ingest",
        json!({
            "folder": folder,
            "tax_years": tax_years,
            "include_out_of_scope_catalog": include_out_of_scope,
        }),
    )
    .await
    .map_err(map_error)?;
    let runtime = tax_runtime(&state);
    let processed = process_ingest_job(pool, job.id, &runtime, &auth.owner_id)
        .await
        .map_err(map_error)?;
    let discovered = processed
        .counts
        .get("discovered")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "job_id": processed.id,
            "status": processed.status,
            "files_discovered": discovered,
            "counts": processed.counts,
            "error": processed.error,
        })),
    ))
}

/// `GET /api/tax/baseline/{tax_year}`
#[utoipa::path(
    get,
    path = "/api/tax/baseline/{tax_year}",
    tag = "tax",
    summary = "Read a historical tax baseline",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 404, description = "Not found", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn get_baseline(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(tax_year): Path<i32>,
    Query(_query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let value = baseline_response(pool, &auth.owner_id, tax_year)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}
