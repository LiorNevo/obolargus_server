//! Tax return draft, review, approval, package, and e-file handoff routes.

use std::collections::HashMap;

use axum::Json;
use axum::body::Body;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::Response;
use obolargus_core::tax::efile::generate_efile_handoff;
use obolargus_core::tax::error::TaxError;
use obolargus_core::tax::package::ensure_package;
use obolargus_core::tax::review::{
    approve_return, create_drafts_response, list_returns_response, patch_return_response,
    return_detail_response, update_review_item,
};
use serde_json::Value;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::routes::tax::{map_error, require_pool};

/// `GET /api/tax/returns`
#[utoipa::path(
    get,
    path = "/api/tax/returns",
    tag = "tax",
    summary = "List tax return versions",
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
    let value = list_returns_response(
        pool,
        &auth.owner_id,
        tax_year,
        query.get("jurisdiction").map(String::as_str),
        query.get("status").map(String::as_str),
        query.get("kind").map(String::as_str),
    )
    .await
    .map_err(map_error)?;
    Ok(Json(value))
}

/// `POST /api/tax/returns`
#[utoipa::path(
    post,
    path = "/api/tax/returns",
    tag = "tax",
    summary = "Create draft federal and New York returns",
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
    let tax_year = body
        .get("tax_year")
        .and_then(|v| v.as_i64())
        .map(|v| v as i32)
        .ok_or_else(|| map_error(TaxError::Validation("tax_year is required".to_string())))?;
    let jurisdictions: Vec<String> = body
        .get("jurisdictions")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let base_return_version_id = body
        .get("base_return_version_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok());
    let value = create_drafts_response(
        pool,
        &auth.owner_id,
        &auth.owner_id,
        tax_year,
        &jurisdictions,
        base_return_version_id,
    )
    .await
    .map_err(map_error)?;
    Ok((StatusCode::CREATED, Json(value)))
}

/// `GET /api/tax/returns/{version_id}`
#[utoipa::path(
    get,
    path = "/api/tax/returns/{version_id}",
    tag = "tax",
    summary = "Read a tax return draft with provenance and review items",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 404, description = "Not found", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn detail(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(version_id): Path<Uuid>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let value = return_detail_response(pool, &auth.owner_id, version_id)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}

/// `PATCH /api/tax/returns/{version_id}`
#[utoipa::path(
    patch,
    path = "/api/tax/returns/{version_id}",
    tag = "tax",
    summary = "Edit draft return facts and regenerate lines",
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
pub async fn patch(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(version_id): Path<Uuid>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let facts = body
        .get("facts")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let value = patch_return_response(pool, &auth.owner_id, &auth.owner_id, version_id, &facts)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}

/// `POST /api/tax/returns/{version_id}/approve`
#[utoipa::path(
    post,
    path = "/api/tax/returns/{version_id}/approve",
    tag = "tax",
    summary = "Approve and lock a ready return version",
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
pub async fn approve(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(version_id): Path<Uuid>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let comment = body.get("comment").and_then(|v| v.as_str());
    let value = approve_return(pool, &auth.owner_id, &auth.owner_id, version_id, comment)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}

/// `GET /api/tax/returns/{version_id}/package`
#[utoipa::path(
    get,
    path = "/api/tax/returns/{version_id}/package",
    tag = "tax",
    summary = "Download print-ready or e-file handoff package",
    responses(
        (status = 200, description = "Package bytes", body = String),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 404, description = "Not found", body = serde_json::Value),
        (status = 409, description = "Conflict", body = serde_json::Value),
        (status = 422, description = "E-file validation failed", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn package(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(version_id): Path<Uuid>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Response, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let format = query.get("format").map(String::as_str).unwrap_or("html");
    let (bytes, content_type, filename) = match format {
        "html" | "json" => {
            let (rendered, content_type, _) =
                ensure_package(pool, &auth.owner_id, &auth.owner_id, version_id, format)
                    .await
                    .map_err(map_error)?;
            (
                rendered.into_bytes(),
                content_type,
                format!("tax-return-{version_id}.{format}"),
            )
        }
        "efile" => {
            let bundle = generate_efile_handoff(pool, &auth.owner_id, &auth.owner_id, version_id)
                .await
                .map_err(map_error)?;
            (
                bundle.bytes,
                bundle.content_type,
                format!("tax-efile-{version_id}.zip"),
            )
        }
        _ => {
            return Err(map_error(TaxError::Validation(
                "unsupported package format".to_string(),
            )));
        }
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{filename}\""),
        )
        .body(Body::from(bytes))
        .map_err(|_| map_error(TaxError::Validation("could not build response".to_string())))
}

/// `PATCH /api/tax/review-items/{item_id}`
#[utoipa::path(
    patch,
    path = "/api/tax/review-items/{item_id}",
    tag = "tax",
    summary = "Resolve or acknowledge a tax review item",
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
pub async fn patch_review_item(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(item_id): Path<Uuid>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let status = body
        .get("status")
        .and_then(|v| v.as_str())
        .ok_or_else(|| map_error(TaxError::Validation("status is required".to_string())))?;
    let note = body.get("resolution_note").and_then(|v| v.as_str());
    let value = update_review_item(pool, &auth.owner_id, &auth.owner_id, item_id, status, note)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}
