//! BX Wealth run routes: organize and import-run inspection.

use std::path::PathBuf;

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use obolargus_core::bx_wealth::staging;
use obolargus_core::bx_wealth::{import, organize};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::{require_primary_owner, staging_owner_id};
use crate::routes::bx_wealth::status::corpus_root;
use crate::routes::bx_wealth::{ApiErrorBody, api_error, map_bx_error};

/// Request to start an organization run.
#[derive(Debug, Deserialize, ToSchema)]
pub struct OrganizeRequest {
    /// `dry_run` (default) or `apply`.
    #[serde(default)]
    pub mode: Option<String>,
}

/// Response for a started run.
#[derive(Debug, Serialize, ToSchema)]
pub struct StartRunResponse {
    /// Run id.
    pub run_id: Uuid,
}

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

/// `POST /api/bx-wealth/organize`
#[utoipa::path(
    post,
    path = "/api/bx-wealth/organize",
    tag = "bx-wealth",
    summary = "Start a BX Wealth organization run",
    description = "Inventories and, when mode=apply, moves the corpus into the canonical library.",
    request_body = OrganizeRequest,
    responses(
        (status = 202, description = "Run accepted", body = StartRunResponse),
        (status = 409, description = "A run is already active", body = ApiErrorBody),
        (status = 503, description = "Corpus or database unavailable", body = ApiErrorBody)
    )
)]
pub async fn organize_corpus(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(request): Json<OrganizeRequest>,
) -> ApiResult<StartRunResponse> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let mode = request.mode.unwrap_or_else(|| "dry_run".to_string());
    if mode != "dry_run" && mode != "apply" {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "mode must be dry_run or apply",
        ));
    }
    let root = PathBuf::from(corpus_root(&state));
    let inputs = serde_json::json!({ "mode": mode });
    let owner = staging_owner_id(&state, &auth);
    let run_id = staging::create_import_run(
        pool,
        &owner,
        "organize",
        "inventory",
        &root.display().to_string(),
        &inputs,
    )
    .await
    .map_err(map_bx_error)?;

    let pool = pool.clone();
    let root = root.clone();
    let apply = mode == "apply";
    tokio::spawn(async move {
        let result = tokio::task::spawn_blocking(move || organize::organize(&root, apply)).await;
        match result {
            Ok(Ok((manifest, report))) => {
                let counts =
                    serde_json::to_value(&report).unwrap_or_else(|_| serde_json::json!({}));
                let status = if report.errors.is_empty() {
                    "complete"
                } else {
                    "partial"
                };
                let _ = staging::finish_import_run(
                    &pool,
                    run_id,
                    status,
                    "report",
                    Some(&manifest.corpus_fingerprint),
                    &counts,
                    None,
                )
                .await;
            }
            Ok(Err(error)) => {
                let _ = staging::finish_import_run(
                    &pool,
                    run_id,
                    "failed",
                    "report",
                    None,
                    &serde_json::json!({}),
                    Some(&error.to_string()),
                )
                .await;
            }
            Err(error) => {
                let _ = staging::finish_import_run(
                    &pool,
                    run_id,
                    "failed",
                    "report",
                    None,
                    &serde_json::json!({}),
                    Some(&error.to_string()),
                )
                .await;
            }
        }
    });

    Ok(Json(StartRunResponse { run_id }))
}

/// Request to start an extraction/import run.
#[derive(Debug, Deserialize, ToSchema)]
pub struct ImportRequest {
    /// Optional corpus root override.
    pub corpus_root: Option<String>,
    /// Resume a failed run instead of creating a new one.
    #[serde(default)]
    pub resume_run_id: Option<Uuid>,
}

/// `POST /api/bx-wealth/imports`
#[utoipa::path(
    post,
    path = "/api/bx-wealth/imports",
    tag = "bx-wealth",
    summary = "Start a BX Wealth extraction/import run",
    description = "Inventories, classifies, extracts, and stages the corpus for review.",
    request_body = ImportRequest,
    responses(
        (status = 202, description = "Run accepted", body = StartRunResponse),
        (status = 503, description = "Corpus or database unavailable", body = ApiErrorBody)
    )
)]
pub async fn start_import(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Json(request): Json<ImportRequest>,
) -> ApiResult<StartRunResponse> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let root = request
        .corpus_root
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(corpus_root(&state)));
    let owner = staging_owner_id(&state, &auth);
    let run_id = match request.resume_run_id {
        Some(run_id) => {
            let run = staging::get_import_run(pool, run_id)
                .await
                .map_err(map_bx_error)?;
            if run.owner_id != owner {
                return Err(api_error(
                    StatusCode::NOT_FOUND,
                    "not_found",
                    "run not found",
                ));
            }
            run_id
        }
        None => staging::create_import_run(
            pool,
            &owner,
            "extract",
            "inventory",
            &root.display().to_string(),
            &serde_json::json!({ "mode": "extract" }),
        )
        .await
        .map_err(map_bx_error)?,
    };
    let pool = pool.clone();
    let root = root.clone();
    tokio::spawn(async move {
        let result = import::import_corpus_with_run(&pool, &owner, &root, run_id).await;
        if let Err(error) = result {
            let _ = staging::finish_import_run(
                &pool,
                run_id,
                "failed",
                "report",
                None,
                &serde_json::json!({}),
                Some(&error.to_string()),
            )
            .await;
        }
    });
    Ok(Json(StartRunResponse { run_id }))
}

/// One run response.
#[derive(Debug, Serialize, ToSchema)]
pub struct ImportRunResponse {
    /// Run id.
    pub id: Uuid,
    /// Run kind.
    pub kind: String,
    /// Run status.
    pub status: String,
    /// Current phase.
    pub phase: String,
    /// Corpus root.
    pub corpus_root: String,
    /// Corpus fingerprint.
    pub corpus_fingerprint: Option<String>,
    /// Start time.
    pub started_at: Option<DateTime<Utc>>,
    /// End time.
    pub ended_at: Option<DateTime<Utc>>,
    /// Counts.
    pub counts: serde_json::Value,
    /// Error, when failed.
    pub error: Option<String>,
}

/// `GET /api/bx-wealth/imports/{run_id}`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/imports/{run_id}",
    tag = "bx-wealth",
    summary = "Read a BX Wealth run",
    params(("run_id" = Uuid, Path, description = "Run id")),
    responses(
        (status = 200, description = "Run detail", body = ImportRunResponse),
        (status = 404, description = "Run not found", body = ApiErrorBody)
    )
)]
pub async fn get_run(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(run_id): Path<Uuid>,
) -> ApiResult<ImportRunResponse> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let run = staging::get_import_run(pool, run_id)
        .await
        .map_err(map_bx_error)?;
    if run.owner_id != staging_owner_id(&state, &auth) {
        return Err(api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "run not found",
        ));
    }
    Ok(Json(ImportRunResponse {
        id: run.id,
        kind: run.kind,
        status: run.status,
        phase: run.phase,
        corpus_root: run.corpus_root,
        corpus_fingerprint: run.corpus_fingerprint,
        started_at: run.started_at,
        ended_at: run.ended_at,
        counts: run.counts,
        error: run.error,
    }))
}
