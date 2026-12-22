//! Generic document-import API.

use std::str::FromStr;

use axum::Json;
use axum::body::Body;
use axum::extract::{Extension, Multipart, Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use obolargus_core::imports::commit::{commit_session, discard_session};
use obolargus_core::imports::error::ImportError;
use obolargus_core::imports::review::{
    approve_all_records, decide_document, decide_record, preview, save_mapping,
};
use obolargus_core::imports::session::{
    create_session_with_destination, get_session, list_sessions, process_session,
    scan_watched_folder, set_session_destination,
};
use obolargus_core::imports::storage::{delete_upload, read_upload, store_upload};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::imports_state::{ImportRuntime, current_watched_folder, watched_folder};
use crate::routes::ErrorEnvelope;

use crate::routes::ApiResult;

fn api_error(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
) -> (StatusCode, Json<ErrorEnvelope>) {
    (status, Json(ErrorEnvelope::new(code, message)))
}

fn map_error(error: ImportError) -> (StatusCode, Json<ErrorEnvelope>) {
    let message = error.to_string();
    match error {
        ImportError::NotFound(_) => api_error(StatusCode::NOT_FOUND, "not_found", message),
        ImportError::Conflict(_) => api_error(StatusCode::CONFLICT, "conflict", message),
        ImportError::Unsupported(_) => api_error(StatusCode::BAD_REQUEST, "unsupported", message),
        ImportError::NotConfigured(_) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "import_storage_unconfigured",
            message,
        ),
        ImportError::Validation(_) => {
            api_error(StatusCode::BAD_REQUEST, "validation_error", message)
        }
        ImportError::Storage(_) | ImportError::Encryption(_) => {
            tracing::error!(error = %message, "import storage/encryption failure");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "storage_failure",
                "The import could not be stored.",
            )
        }
        ImportError::Database(_) | ImportError::Io(_) | ImportError::Json(_) => {
            tracing::error!(error = %message, "import infrastructure failure");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "infrastructure",
                "import infrastructure failure",
            )
        }
    }
}

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, Json<ErrorEnvelope>)> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool",
        )
    })
}

/// Request for creating an import session.
#[derive(Debug, Deserialize)]
pub struct CreateSessionRequest {
    #[serde(default = "default_kind")]
    pub kind: String,
    #[serde(default)]
    pub adapter_id: Option<String>,
    #[serde(default)]
    pub destination_portfolio_id: Option<Uuid>,
}

fn default_kind() -> String {
    "upload".to_string()
}

/// `POST /api/imports`
#[utoipa::path(post, path = "/api/imports", tag = "imports", summary = "Create an import session", responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn create(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(request): Json<CreateSessionRequest>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    if !matches!(request.kind.as_str(), "upload" | "watched_folder") {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "kind must be upload or watched_folder",
        ));
    }
    let session = create_session_with_destination(
        pool,
        &auth.owner_id,
        &request.kind,
        request.adapter_id.as_deref(),
        request.destination_portfolio_id,
    )
    .await
    .map_err(map_error)?;
    Ok(Json(json!(session)))
}

/// `GET /api/imports`
#[utoipa::path(get, path = "/api/imports", tag = "imports", summary = "List import sessions", responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn list(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Query(pagination): Query<Pagination>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let sessions = list_sessions(
        pool,
        &auth.owner_id,
        pagination.limit(),
        pagination.offset(),
    )
    .await
    .map_err(map_error)?;
    Ok(Json(json!({
        "items": sessions,
        "total": sessions.len(),
        "limit": pagination.limit(),
        "offset": pagination.offset(),
    })))
}

/// `GET /api/imports/adapters`
#[utoipa::path(get, path = "/api/imports/adapters", tag = "imports", summary = "List import adapters", responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn adapters(State(state): State<AppState>) -> Json<Value> {
    let runtime = ImportRuntime::from_config(&state.config);
    Json(json!({ "items": runtime.registry.descriptors() }))
}

/// `GET /api/imports/{session_id}`
#[utoipa::path(get, path = "/api/imports/{session_id}", tag = "imports", summary = "Read an import session", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn detail(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let session = get_session(pool, &auth.owner_id, session_id)
        .await
        .map_err(map_error)?;
    let preview = preview(pool, &auth.owner_id, session_id)
        .await
        .map_err(map_error)?;
    Ok(Json(json!({
        "session": session,
        "files": preview.files,
        "documents": preview.documents,
        "records": preview.records,
        "exceptions": preview.exceptions,
        "record_counts": preview.record_counts,
        "can_commit": preview.can_commit,
        "destination_portfolio_id": preview.destination_portfolio_id,
        "portfolios": preview.portfolios,
        "record_assignments": preview.record_assignments,
        "commit_blockers": preview.commit_blockers,
    })))
}

/// Upload options.
#[derive(Debug, Deserialize)]
pub struct UploadOptions {
    /// Store files and return before parsing starts.
    #[serde(default)]
    pub defer: bool,
}

/// `POST /api/imports/{session_id}/files`
#[utoipa::path(post, path = "/api/imports/{session_id}/files", tag = "imports", summary = "Upload files to an import session", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn upload(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
    Query(options): Query<UploadOptions>,
    mut multipart: Multipart,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let session = get_session(pool, &auth.owner_id, session_id)
        .await
        .map_err(map_error)?;
    if !matches!(
        session.status.as_str(),
        "created" | "review" | "partial" | "failed"
    ) {
        return Err(api_error(
            StatusCode::CONFLICT,
            "conflict",
            "session is not accepting uploads",
        ));
    }
    let runtime = ImportRuntime::from_config(&state.config);
    let mut stored = Vec::new();
    while let Some(field) = multipart.next_field().await.map_err(|error| {
        api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            error.to_string(),
        )
    })? {
        if field.name() != Some("file") {
            continue;
        }
        let filename = field.file_name().unwrap_or("upload").to_string();
        let declared_mime = field.content_type().map(|value| value.to_string());
        let bytes = field.bytes().await.map_err(|error| {
            api_error(
                StatusCode::BAD_REQUEST,
                "validation_error",
                error.to_string(),
            )
        })?;
        let result = store_upload(
            pool,
            &runtime.storage,
            &auth.owner_id,
            session_id,
            &filename,
            declared_mime.as_deref(),
            &bytes,
        )
        .await
        .map_err(map_error)?;
        stored.push(json!({
            "file_id": result.file_id,
            "sha256": result.sha256,
            "size_bytes": result.size_bytes,
            "mime_type": result.mime_type,
            "status": result.status,
            "duplicate_of": result.duplicate_of,
        }));
    }
    if stored.is_empty() {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "no file field was uploaded",
        ));
    }
    if options.defer {
        let session = get_session(pool, &auth.owner_id, session_id)
            .await
            .map_err(map_error)?;
        return Ok(Json(json!({ "session": session, "files": stored })));
    }
    let processed = process_session(
        pool,
        &runtime.storage,
        &runtime.registry,
        &auth.owner_id,
        session_id,
    )
    .await
    .map_err(map_error)?;
    Ok(Json(json!({ "session": processed, "files": stored })))
}

/// `POST /api/imports/{session_id}/process`
#[utoipa::path(post, path = "/api/imports/{session_id}/process", tag = "imports", summary = "Start background parsing", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn process(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?.clone();
    let session = get_session(&pool, &auth.owner_id, session_id)
        .await
        .map_err(map_error)?;
    if matches!(session.status.as_str(), "complete" | "discarded") {
        return Err(api_error(
            StatusCode::CONFLICT,
            "conflict",
            "session cannot be processed",
        ));
    }
    let runtime = ImportRuntime::from_config(&state.config);
    let owner = auth.owner_id.clone();
    tokio::spawn(async move {
        if let Err(error) = process_session(
            &pool,
            &runtime.storage,
            &runtime.registry,
            &owner,
            session_id,
        )
        .await
        {
            tracing::error!(%error, "background import processing failed");
        }
    });
    Ok(Json(json!({ "status": "processing" })))
}

/// `POST /api/imports/{session_id}/detect`
#[utoipa::path(post, path = "/api/imports/{session_id}/detect", tag = "imports", summary = "Re-run detection and parsing", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn detect(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let runtime = ImportRuntime::from_config(&state.config);
    let session = process_session(
        pool,
        &runtime.storage,
        &runtime.registry,
        &auth.owner_id,
        session_id,
    )
    .await
    .map_err(map_error)?;
    Ok(Json(json!(session)))
}

/// Request for setting a session destination portfolio.
#[derive(Debug, Deserialize)]
pub struct DestinationRequest {
    pub portfolio_id: Option<Uuid>,
}

/// `PATCH /api/imports/{session_id}/destination`
#[utoipa::path(
    patch,
    path = "/api/imports/{session_id}/destination",
    tag = "imports",
    summary = "Set the destination portfolio for an import session",
    params(("session_id" = Uuid, Path)),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn set_destination(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
    Json(request): Json<DestinationRequest>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let session = set_session_destination(pool, &auth.owner_id, session_id, request.portfolio_id)
        .await
        .map_err(map_error)?;
    Ok(Json(json!({
        "session_id": session.id,
        "destination_portfolio_id": session.destination_portfolio_id,
    })))
}

/// `GET /api/imports/{session_id}/preview`
#[utoipa::path(get, path = "/api/imports/{session_id}/preview", tag = "imports", summary = "Read the staged preview", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn get_preview(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let preview = preview(pool, &auth.owner_id, session_id)
        .await
        .map_err(map_error)?;
    Ok(Json(json!(preview)))
}

/// Request for a record or document decision.
#[derive(Debug, Deserialize)]
pub struct DecisionRequest {
    pub subject_type: String,
    #[serde(default)]
    pub subject_id: Option<Uuid>,
    pub decision: String,
    pub reason: String,
    /// Approve every staged record in the session.
    #[serde(default)]
    pub all: bool,
}

/// `POST /api/imports/{session_id}/decisions`
#[utoipa::path(post, path = "/api/imports/{session_id}/decisions", tag = "imports", summary = "Record a review decision", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn decide(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
    Json(request): Json<DecisionRequest>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    if request.all {
        if request.subject_type != "record" || request.decision != "approve" {
            return Err(api_error(
                StatusCode::BAD_REQUEST,
                "validation_error",
                "bulk decisions support record approval only",
            ));
        }
        let approved = approve_all_records(pool, &auth.owner_id, session_id, &request.reason)
            .await
            .map_err(map_error)?;
        return Ok(Json(json!({ "status": "recorded", "approved": approved })));
    }
    let Some(subject_id) = request.subject_id else {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "subject_id is required",
        ));
    };
    match request.subject_type.as_str() {
        "record" => decide_record(
            pool,
            &auth.owner_id,
            session_id,
            subject_id,
            &request.decision,
            &request.reason,
        )
        .await
        .map_err(map_error)?,
        "document" => decide_document(
            pool,
            &auth.owner_id,
            session_id,
            subject_id,
            &request.decision,
            &request.reason,
        )
        .await
        .map_err(map_error)?,
        _ => {
            return Err(api_error(
                StatusCode::BAD_REQUEST,
                "validation_error",
                "subject_type must be record or document",
            ));
        }
    }
    Ok(Json(json!({ "status": "recorded" })))
}

/// Request for saving a mapping.
#[derive(Debug, Deserialize)]
pub struct MappingRequest {
    pub source_type: String,
    pub source_key: String,
    pub target_entity_type: String,
    pub target_entity_id: Uuid,
    /// Optional allocation share (decimal string, 0..1) for position records.
    pub share: Option<String>,
}

/// `POST /api/imports/{session_id}/mappings`
#[utoipa::path(post, path = "/api/imports/{session_id}/mappings", tag = "imports", summary = "Confirm a source mapping", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn mappings(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
    Json(request): Json<MappingRequest>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let share = match request.share.as_deref() {
        Some(raw) => Some(rust_decimal::Decimal::from_str(raw).map_err(|_| {
            api_error(
                StatusCode::BAD_REQUEST,
                "validation_error",
                "share must be a decimal",
            )
        })?),
        None => None,
    };
    save_mapping(
        pool,
        &auth.owner_id,
        session_id,
        &request.source_type,
        &request.source_key,
        &request.target_entity_type,
        request.target_entity_id,
        share,
    )
    .await
    .map_err(map_error)?;
    Ok(Json(json!({ "status": "mapped" })))
}

/// `POST /api/imports/{session_id}/commit`
#[utoipa::path(post, path = "/api/imports/{session_id}/commit", tag = "imports", summary = "Commit an approved import", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn commit(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let report = commit_session(pool, &auth.owner_id, session_id)
        .await
        .map_err(map_error)?;
    Ok(Json(json!(report)))
}

/// `POST /api/imports/{session_id}/discard`
#[utoipa::path(post, path = "/api/imports/{session_id}/discard", tag = "imports", summary = "Discard an import", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn discard(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    discard_session(pool, &auth.owner_id, session_id)
        .await
        .map_err(map_error)?;
    Ok(Json(json!({ "status": "discarded" })))
}

/// `GET /api/imports/{session_id}/report`
#[utoipa::path(get, path = "/api/imports/{session_id}/report", tag = "imports", summary = "Read the commit report", params(("session_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn report(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(session_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    let report = obolargus_core::imports::report::get_commit(pool, &auth.owner_id, session_id)
        .await
        .map_err(map_error)?;
    Ok(Json(json!(report)))
}

/// `GET /api/imports/{session_id}/files/{file_id}/content`
#[utoipa::path(get, path = "/api/imports/{session_id}/files/{file_id}/content", tag = "imports", summary = "Download an uploaded source file", params(("session_id" = Uuid, Path), ("file_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn content(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path((_session_id, file_id)): Path<(Uuid, Uuid)>,
) -> Result<Response, (StatusCode, Json<ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let runtime = ImportRuntime::from_config(&state.config);
    let bytes = read_upload(pool, &runtime.storage, &auth.owner_id, file_id)
        .await
        .map_err(map_error)?;
    let row: Option<(String, String, String)> = sqlx::query_as(
        "SELECT validated_mime_type, display_filename, sha256 FROM import_files WHERE id = $1 AND owner_id = $2",
    )
    .bind(file_id)
    .bind(&auth.owner_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| map_error(ImportError::Database(error)))?;
    let (mime, filename, sha) =
        row.ok_or_else(|| api_error(StatusCode::NOT_FOUND, "not_found", "file not found"))?;
    let mut response = Response::new(Body::from(bytes));
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&mime)
            .unwrap_or(HeaderValue::from_static("application/octet-stream")),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!("attachment; filename=\"{filename}\""))
            .unwrap_or(HeaderValue::from_static("attachment")),
    );
    headers.insert(
        header::ETAG,
        HeaderValue::from_str(&format!("\"{sha}\"")).unwrap_or(HeaderValue::from_static("\"\"")),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=0, must-revalidate"),
    );
    Ok(response)
}

/// `DELETE /api/imports/{session_id}/files/{file_id}`
#[utoipa::path(delete, path = "/api/imports/{session_id}/files/{file_id}", tag = "imports", summary = "Delete an uploaded source file", params(("session_id" = Uuid, Path), ("file_id" = Uuid, Path)), responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn delete_file(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path((_session_id, file_id)): Path<(Uuid, Uuid)>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    delete_upload(pool, &auth.owner_id, file_id)
        .await
        .map_err(map_error)?;
    Ok(Json(json!({ "status": "deleted" })))
}

/// Request for updating the watched source.
#[derive(Debug, Deserialize)]
pub struct SourceLocationRequest {
    pub path: Option<String>,
}

/// `PATCH /api/imports/settings/source-location`
#[utoipa::path(patch, path = "/api/imports/settings/source-location", tag = "imports", summary = "Update the watched-folder source", responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn update_source_location(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(request): Json<SourceLocationRequest>,
) -> ApiResult<Value> {
    if !state.auth.is_primary_owner(&auth) {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "primary_owner_required",
            "Only the primary owner may change or scan import sources.",
        ));
    }
    let mut watched = watched_folder().lock().map_err(|_| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "infrastructure",
            "import runtime lock poisoned",
        )
    })?;
    *watched = request.path.filter(|path| !path.trim().is_empty());
    Ok(Json(json!({ "watched_folder": *watched })))
}

/// `POST /api/imports/scan`
#[utoipa::path(post, path = "/api/imports/scan", tag = "imports", summary = "Scan the configured watched folder", responses((status = 200, description = "OK", body = serde_json::Value)))]
pub async fn scan(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> ApiResult<Value> {
    if !state.auth.is_primary_owner(&auth) {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "primary_owner_required",
            "Only the primary owner may change or scan import sources.",
        ));
    }
    let pool = require_pool(&state)?;
    let folder = current_watched_folder().or_else(|| {
        let configured = state.config.import_watched_folder.trim();
        if configured.is_empty() {
            None
        } else {
            Some(configured.to_string())
        }
    });
    let Some(folder) = folder else {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "no watched folder is configured",
        ));
    };
    let runtime = ImportRuntime::from_config(&state.config);
    let sessions = scan_watched_folder(
        pool,
        &runtime.storage,
        &runtime.registry,
        &auth.owner_id,
        &folder,
    )
    .await
    .map_err(map_error)?;
    Ok(Json(json!({ "sessions": sessions })))
}

/// Pagination query.
#[derive(Debug, Deserialize)]
pub struct Pagination {
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

impl Pagination {
    fn limit(&self) -> i64 {
        self.limit.unwrap_or(50).clamp(1, 200)
    }
    fn offset(&self) -> i64 {
        self.offset.unwrap_or(0).max(0)
    }
}
