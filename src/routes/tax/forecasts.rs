//! Tax forecast scenario routes.

use std::collections::HashMap;

use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use obolargus_core::tax::error::TaxError;
use obolargus_core::tax::forecast::{
    ForecastScenarioRequest, ForecastScenarioUpdate, create_scenario, get_scenario, list_scenarios,
    update_scenario,
};
use serde_json::Value;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::routes::tax::{map_error, require_pool};

/// `GET /api/tax/forecasts`
#[utoipa::path(
    get,
    path = "/api/tax/forecasts",
    tag = "tax",
    summary = "List tax forecast scenarios",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn list(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let tax_year = query
        .get("tax_year")
        .filter(|v| !v.trim().is_empty())
        .map(|v| v.parse::<i32>())
        .transpose()
        .map_err(|_| map_error(TaxError::Validation("invalid tax_year".to_string())))?;
    let value = list_scenarios(pool, &auth.owner_id, tax_year)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}

/// `POST /api/tax/forecasts`
#[utoipa::path(
    post,
    path = "/api/tax/forecasts",
    tag = "tax",
    summary = "Create a five-year tax forecast scenario",
    responses(
        (status = 201, description = "Created", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 404, description = "Not found", body = serde_json::Value),
        (status = 409, description = "Conflict", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn create(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(body): Json<Value>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let request: ForecastScenarioRequest = serde_json::from_value(body).map_err(|error| {
        map_error(TaxError::Validation(format!(
            "invalid forecast request: {error}"
        )))
    })?;
    let value = create_scenario(pool, &auth.owner_id, &auth.owner_id, &request)
        .await
        .map_err(map_error)?;
    Ok((StatusCode::CREATED, Json(value)))
}

/// `GET /api/tax/forecasts/{scenario_id}`
#[utoipa::path(
    get,
    path = "/api/tax/forecasts/{scenario_id}",
    tag = "tax",
    summary = "Read a forecast scenario and run history",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 404, description = "Not found", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn get(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(scenario_id): Path<Uuid>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let run_version = query
        .get("run_version")
        .filter(|v| !v.trim().is_empty())
        .map(|v| v.parse::<i32>())
        .transpose()
        .map_err(|_| map_error(TaxError::Validation("invalid run_version".to_string())))?;
    let value = get_scenario(pool, &auth.owner_id, scenario_id, run_version)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}

/// `PATCH /api/tax/forecasts/{scenario_id}`
#[utoipa::path(
    patch,
    path = "/api/tax/forecasts/{scenario_id}",
    tag = "tax",
    summary = "Update forecast assumptions and append a new run",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 404, description = "Not found", body = serde_json::Value),
        (status = 409, description = "Conflict", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn update(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(scenario_id): Path<Uuid>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let request: ForecastScenarioUpdate = serde_json::from_value(body).map_err(|error| {
        map_error(TaxError::Validation(format!(
            "invalid update request: {error}"
        )))
    })?;
    let value = update_scenario(pool, &auth.owner_id, &auth.owner_id, scenario_id, &request)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}
