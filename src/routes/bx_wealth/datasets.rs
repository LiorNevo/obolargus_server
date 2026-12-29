//! BX Wealth dataset review routes.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use obolargus_core::bx_wealth::staging;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::{require_primary_owner, staging_owner_id};
use crate::routes::bx_wealth::{ApiErrorBody, Pagination, api_error, map_bx_error};

use crate::routes::ApiResult;

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, Json<ApiErrorBody>)> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })
}

/// `GET /api/bx-wealth/datasets`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/datasets",
    tag = "bx-wealth",
    summary = "List staged datasets",

    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn list_datasets(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let datasets = staging::list_staged_datasets(pool, &staging_owner_id(&state, &auth), None)
        .await
        .map_err(map_bx_error)?;
    Ok(Json(json!({
        "items": datasets,
        "total": datasets.len(),
        "limit": 50,
        "offset": 0,
    })))
}

/// `GET /api/bx-wealth/datasets/{dataset_id}`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/datasets/{dataset_id}",
    tag = "bx-wealth",
    summary = "Read a staged dataset",
    params(("dataset_id" = Uuid, Path, description = "Dataset id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn get_dataset(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(dataset_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let dataset = staging::get_staged_dataset(pool, dataset_id)
        .await
        .map_err(map_bx_error)?;
    let documents = staging::list_staged_documents(pool, dataset_id)
        .await
        .map_err(map_bx_error)?;
    let records = staging::list_staged_records(pool, dataset_id)
        .await
        .map_err(map_bx_error)?;
    let mut by_type = std::collections::BTreeMap::new();
    for record in &records {
        *by_type.entry(record.record_type.clone()).or_insert(0u64) += 1;
    }
    let exceptions: Vec<(uuid::Uuid, Option<String>, String, String, String, String)> =
        sqlx::query_as(
            "SELECT id, document_key, kind, severity, message, status
             FROM bx_exceptions WHERE dataset_id = $1
             ORDER BY created_at",
        )
        .bind(dataset_id)
        .fetch_all(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    Ok(Json(json!({
        "dataset": dataset,
        "documents": documents,
        "records": records,
        "record_counts": by_type,
        "exceptions": exceptions.into_iter().map(|(id, document_key, kind, severity, message, status)| json!({
            "id": id, "document_key": document_key, "kind": kind,
            "severity": severity, "message": message, "status": status
        })).collect::<Vec<_>>(),
        "can_approve": dataset.status == "draft",
    })))
}

/// `GET /api/bx-wealth/datasets/{dataset_id}/documents`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/datasets/{dataset_id}/documents",
    tag = "bx-wealth",
    summary = "List staged documents",
    params(("dataset_id" = Uuid, Path, description = "Dataset id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn list_documents(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(dataset_id): Path<Uuid>,
    axum::extract::Query(_pagination): axum::extract::Query<Pagination>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let documents = staging::list_staged_documents(pool, dataset_id)
        .await
        .map_err(map_bx_error)?;
    Ok(Json(json!({
        "items": documents,
        "total": documents.len(),
        "limit": 50,
        "offset": 0,
    })))
}

/// `GET /api/bx-wealth/datasets/{dataset_id}/records`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/datasets/{dataset_id}/records",
    tag = "bx-wealth",
    summary = "List staged records",
    params(("dataset_id" = Uuid, Path, description = "Dataset id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn list_records(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(dataset_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let records = staging::list_staged_records(pool, dataset_id)
        .await
        .map_err(map_bx_error)?;
    Ok(Json(json!({
        "items": records,
        "total": records.len(),
        "limit": 50,
        "offset": 0,
    })))
}

/// Request for a review decision.
#[derive(Debug, Deserialize)]
pub struct DecisionRequest {
    /// Subject type.
    pub subject_type: String,
    /// Subject key.
    pub subject_key: String,
    /// approve, exclude, or defer.
    pub decision: String,
    /// Reason.
    pub reason: String,
}

/// `POST /api/bx-wealth/datasets/{dataset_id}/decisions`
#[utoipa::path(
    post,
    path = "/api/bx-wealth/datasets/{dataset_id}/decisions",
    tag = "bx-wealth",
    summary = "Record a review decision",
    params(("dataset_id" = Uuid, Path, description = "Dataset id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn decide(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(dataset_id): Path<Uuid>,
    Json(request): Json<DecisionRequest>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    if !matches!(request.decision.as_str(), "approve" | "exclude" | "defer") {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "decision must be approve, exclude, or defer",
        ));
    }
    staging::insert_review_decision(
        pool,
        dataset_id,
        &staging::NewReviewDecision {
            subject_type: request.subject_type,
            subject_key: request.subject_key,
            decision: request.decision,
            reason: request.reason,
            decided_by: auth.owner_id.clone(),
        },
    )
    .await
    .map_err(map_bx_error)?;
    Ok(Json(json!({ "status": "recorded" })))
}

/// Request body for dataset approval.
#[derive(Debug, Default, Deserialize)]
pub struct ApproveRequest {
    /// Version the owner reviewed; a mismatch refuses the approval.
    #[serde(default)]
    pub expected_version: Option<i32>,
    /// Reconciliation exception natural keys the owner explicitly overrides.
    #[serde(default)]
    pub overrides: Vec<String>,
}

/// `POST /api/bx-wealth/datasets/{dataset_id}/approve`
#[utoipa::path(
    post,
    path = "/api/bx-wealth/datasets/{dataset_id}/approve",
    tag = "bx-wealth",
    summary = "Approve a dataset",
    params(("dataset_id" = Uuid, Path, description = "Dataset id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn approve(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(dataset_id): Path<Uuid>,
    body: Option<Json<ApproveRequest>>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let request = body.map(|Json(request)| request).unwrap_or_default();
    staging::approve_dataset_with_overrides(
        pool,
        dataset_id,
        &auth.owner_id,
        request.expected_version,
        &request.overrides,
    )
    .await
    .map_err(map_bx_error)?;
    let dataset = staging::get_staged_dataset(pool, dataset_id)
        .await
        .map_err(map_bx_error)?;
    Ok(Json(json!({
        "dataset": dataset,
        "migration_command": format!(
            "obolargus-cli bx-wealth migrations generate --dataset {dataset_id} --out bx_wealth_migrations --recipient age1..."
        ),
    })))
}

/// Request for excluding documents/records.
#[derive(Debug, Deserialize)]
pub struct ExcludeRequest {
    /// Document keys.
    #[serde(default)]
    pub document_keys: Vec<String>,
    /// Record ids.
    #[serde(default)]
    pub record_ids: Vec<String>,
    /// Reason.
    pub reason: String,
}

/// `POST /api/bx-wealth/datasets/{dataset_id}/exclude`
#[utoipa::path(
    post,
    path = "/api/bx-wealth/datasets/{dataset_id}/exclude",
    tag = "bx-wealth",
    summary = "Exclude documents or records",
    params(("dataset_id" = Uuid, Path, description = "Dataset id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn exclude(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(dataset_id): Path<Uuid>,
    Json(request): Json<ExcludeRequest>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    if request.reason.trim().len() < 3 {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "reason is required",
        ));
    }
    for document_key in &request.document_keys {
        sqlx::query(
            "UPDATE bx_staged_documents SET status = 'excluded', reason = $3
             WHERE dataset_id = $1 AND document_key = $2",
        )
        .bind(dataset_id)
        .bind(document_key)
        .bind(&request.reason)
        .execute(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    }
    for record_id in &request.record_ids {
        let Ok(record_id) = record_id.parse::<Uuid>() else {
            continue;
        };
        sqlx::query(
            "UPDATE bx_staged_records SET status = 'excluded', reason = $3
             WHERE dataset_id = $1 AND id = $2",
        )
        .bind(dataset_id)
        .bind(record_id)
        .bind(&request.reason)
        .execute(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    }
    if let Err(error) = obolargus_core::documents::index::reconcile_sources(pool).await {
        tracing::warn!(%error, "could not reconcile document index after exclusion");
    }
    Ok(Json(json!({ "status": "excluded" })))
}
