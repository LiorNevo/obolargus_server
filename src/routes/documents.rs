//! Document index, hybrid search, and lifecycle REST routes.

use axum::Json;
use axum::extract::{Extension, Query, State};
use axum::http::StatusCode;
use obolargus_core::bx_wealth::BX_WEALTH_OWNER_SENTINEL;
use obolargus_core::documents::error::DocumentIndexError;
use obolargus_core::documents::index::parse_optional_date;
use obolargus_core::documents::jobs::retry_failed_jobs;
use obolargus_core::documents::migration::{refresh_runs, reindex};
use obolargus_core::documents::model::{
    IndexStatusResponse, SearchFilters, SearchRequest, SearchResponse,
};
use obolargus_core::documents::search::search_documents_for_owners;
use serde::Deserialize;
use serde_json::{Value, json};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::{is_primary_owner, require_primary_owner};
use crate::document_providers::document_runtime;
use crate::routes::{ApiResult, ErrorEnvelope};

fn api_error(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
) -> (StatusCode, Json<ErrorEnvelope>) {
    (status, Json(ErrorEnvelope::new(code, message)))
}

fn map_error(error: DocumentIndexError) -> (StatusCode, Json<ErrorEnvelope>) {
    let code = error.code();
    let message = error.user_message();
    let status = match error {
        DocumentIndexError::NotConfigured(_) => StatusCode::SERVICE_UNAVAILABLE,
        DocumentIndexError::Validation(_) => StatusCode::BAD_REQUEST,
        DocumentIndexError::NotFound(_) => StatusCode::NOT_FOUND,
        DocumentIndexError::Conflict(_) => StatusCode::CONFLICT,
        DocumentIndexError::ProviderUnavailable(_) | DocumentIndexError::ProviderBadResponse(_) => {
            StatusCode::BAD_GATEWAY
        }
        DocumentIndexError::Unreadable(_) => StatusCode::UNPROCESSABLE_ENTITY,
        DocumentIndexError::Database(_)
        | DocumentIndexError::Io(_)
        | DocumentIndexError::Json(_)
        | DocumentIndexError::Encryption(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    if status.is_server_error() {
        tracing::error!(%error, "document index request failed");
    }
    api_error(status, code, message)
}

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, Json<ErrorEnvelope>)> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })
}

/// Search request JSON.
#[derive(Debug, Deserialize, ToSchema)]
pub struct SearchRequestDto {
    /// Query text.
    pub query: String,
    /// Result limit.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Rerank toggle.
    #[serde(default)]
    pub rerank: Option<bool>,
    /// Optional metadata filters.
    #[serde(default)]
    pub filters: Option<SearchFiltersDto>,
}

/// Search filters JSON.
#[derive(Debug, Deserialize, ToSchema)]
pub struct SearchFiltersDto {
    /// Document family.
    pub document_family: Option<String>,
    /// Fund code.
    pub fund_code: Option<String>,
    /// Lower date bound.
    pub date_from: Option<String>,
    /// Upper date bound.
    pub date_to: Option<String>,
    /// Tax year.
    pub tax_year: Option<i32>,
    /// Source kind.
    pub source_kind: Option<String>,
}

/// Pagination query.
#[derive(Debug, Deserialize)]
pub struct PuppyPagination {
    /// Limit.
    pub limit: Option<i64>,
    /// Offset.
    pub offset: Option<i64>,
}

/// Retry request JSON.
#[derive(Debug, Deserialize, ToSchema)]
pub struct RetryRequestDto {
    /// Optional document id.
    pub document_id: Option<Uuid>,
}

/// Reindex request JSON.
#[derive(Debug, Deserialize, ToSchema)]
pub struct ReindexRequestDto {
    /// Reindex every indexed document.
    pub all: Option<bool>,
    /// Source kind for a single document.
    pub source_kind: Option<String>,
    /// Source id for a single document.
    pub source_id: Option<Uuid>,
}

/// `POST /api/documents/search`
#[utoipa::path(
    post,
    path = "/api/documents/search",
    tag = "documents",
    summary = "Hybrid document search",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 502, description = "Retrieval provider failure", body = serde_json::Value),
        (status = 503, description = "Document index not configured", body = serde_json::Value)
    )
)]
pub async fn search(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(request): Json<SearchRequestDto>,
) -> ApiResult<SearchResponse> {
    let pool = require_pool(&state)?;
    let filters = match request.filters {
        Some(dto) => SearchFilters {
            document_family: dto.document_family,
            fund_code: dto.fund_code,
            date_from: parse_optional_date(dto.date_from.as_deref()).map_err(map_error)?,
            date_to: parse_optional_date(dto.date_to.as_deref()).map_err(map_error)?,
            tax_year: dto.tax_year,
            source_kind: dto.source_kind,
        },
        None => SearchFilters::default(),
    };
    let limit = request.limit.unwrap_or(8);
    let search_request = SearchRequest {
        query: request.query,
        limit,
        rerank: request.rerank.unwrap_or(true),
        filters,
    };
    let runtime = document_runtime(&state.config);
    let mut owners = vec![auth.owner_id.clone()];
    if is_primary_owner(&state, &auth) {
        let sentinel = BX_WEALTH_OWNER_SENTINEL.to_string();
        if !owners.contains(&sentinel) {
            owners.push(sentinel);
        }
    }
    let response =
        search_documents_for_owners(pool, &runtime, &owners, &auth.owner_id, search_request)
            .await
            .map_err(map_error)?;
    Ok(Json(response))
}

/// `GET /api/documents/index/status`
#[utoipa::path(
    get,
    path = "/api/documents/index/status",
    tag = "documents",
    summary = "Document indexing coverage and progress",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn index_status(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Query(pagination): Query<PuppyPagination>,
) -> ApiResult<IndexStatusResponse> {
    let pool = require_pool(&state)?;
    let limit = pagination.limit.unwrap_or(50);
    let offset = pagination.offset.unwrap_or(0);
    if !(1..=200).contains(&limit) || offset < 0 {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "limit must be between 1 and 200 and offset must be non-negative",
        ));
    }
    let _ = refresh_runs(pool).await;
    let response =
        obolargus_core::documents::index::index_status(pool, &auth.owner_id, limit, offset)
            .await
            .map_err(map_error)?;
    Ok(Json(response))
}

/// `POST /api/documents/index/reindex`
#[utoipa::path(
    post,
    path = "/api/documents/index/reindex",
    tag = "documents",
    summary = "Reindex one source document or all indexed documents",
    responses(
        (status = 202, description = "Accepted", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 403, description = "Primary owner required", body = serde_json::Value),
        (status = 404, description = "Source document not indexed", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn reindex_handler(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(request): Json<ReindexRequestDto>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let all = request.all.unwrap_or(false);
    let has_single = request.source_kind.is_some() || request.source_id.is_some();
    if all == has_single {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "provide either all=true or source_kind with source_id",
        ));
    }
    if all {
        require_primary_owner(&state, &auth).map_err(|_| {
            api_error(
                StatusCode::FORBIDDEN,
                "forbidden",
                "only the primary owner can reindex all documents",
            )
        })?;
    }
    if !all && (request.source_kind.is_none() || request.source_id.is_none()) {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "source_kind and source_id are required together",
        ));
    }
    let (run_id, queued, skipped) = reindex(
        pool,
        &auth.owner_id,
        request.source_kind.as_deref(),
        request.source_id,
        all,
        all && is_primary_owner(&state, &auth),
    )
    .await
    .map_err(map_error)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "run_id": run_id,
            "queued": queued,
            "skipped": skipped,
        })),
    ))
}

/// `POST /api/documents/index/retry`
#[utoipa::path(
    post,
    path = "/api/documents/index/retry",
    tag = "documents",
    summary = "Retry failed document indexing jobs",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn retry_handler(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(request): Json<RetryRequestDto>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let requeued = retry_failed_jobs(pool, &auth.owner_id, request.document_id)
        .await
        .map_err(map_error)?;
    Ok(Json(json!({ "requeued": requeued })))
}
