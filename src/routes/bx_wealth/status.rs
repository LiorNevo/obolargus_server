//! BX Wealth status route.

use axum::Json;
use axum::extract::{Extension, State};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use serde::Serialize;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::require_primary_owner;
use crate::routes::bx_wealth::{ApiErrorBody, api_error, map_bx_error};

/// Last import run summary.
#[derive(Debug, Serialize, ToSchema)]
pub struct StatusRun {
    /// Run id.
    pub id: Uuid,
    /// Run kind.
    pub kind: String,
    /// Run status.
    pub status: String,
    /// End time.
    pub ended_at: Option<DateTime<Utc>>,
}

/// Last approved dataset summary.
#[derive(Debug, Serialize, ToSchema)]
pub struct StatusDataset {
    /// Dataset id.
    pub id: Uuid,
    /// Dataset version.
    pub version: i32,
    /// Approval time.
    pub approved_at: DateTime<Utc>,
}

/// BX Wealth counts.
#[derive(Debug, Serialize, ToSchema)]
pub struct StatusCounts {
    /// Documents.
    pub documents: i64,
    /// Funds.
    pub funds: i64,
    /// Portfolios.
    pub portfolios: i64,
    /// Contributions.
    pub contributions: i64,
    /// Distributions.
    pub distributions: i64,
    /// Valuation snapshots.
    pub valuations: i64,
    /// Tax records.
    pub tax_records: i64,
}

/// Overall BX Wealth status.
#[derive(Debug, Serialize, ToSchema)]
pub struct BxWealthStatusResponse {
    /// Configured corpus root.
    pub corpus_root: String,
    /// Whether the corpus directory exists.
    pub corpus_present: bool,
    /// Schema marker version.
    pub schema_version: Option<String>,
    /// Final-data owner scope.
    pub owner_scope: String,
    /// Last import run.
    pub last_import_run: Option<StatusRun>,
    /// Last approved dataset.
    pub last_approved_dataset: Option<StatusDataset>,
    /// Counts.
    pub counts: StatusCounts,
}

type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiErrorBody>)>;

/// `GET /api/bx-wealth/status`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/status",
    tag = "bx-wealth",
    summary = "Read BX Wealth status",
    responses(
        (status = 200, description = "BX Wealth status", body = BxWealthStatusResponse),
        (status = 503, description = "Database unavailable", body = ApiErrorBody)
    )
)]
pub async fn status(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> ApiResult<BxWealthStatusResponse> {
    let pool = state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;

    let schema_version: Option<String> = sqlx::query_scalar(
        "SELECT version FROM bx_wealth_schema_marker ORDER BY applied_at DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;

    let last_run: Option<(Uuid, String, String, Option<DateTime<Utc>>)> = sqlx::query_as(
        "SELECT id, kind, status, ended_at FROM bx_import_runs ORDER BY created_at DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;

    let last_dataset: Option<(Uuid, i32, DateTime<Utc>)> = sqlx::query_as(
        "SELECT id, version, approved_at FROM bx_approved_datasets ORDER BY approved_at DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;

    let documents: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bx_documents")
        .fetch_one(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    let funds: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bx_funds")
        .fetch_one(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    let portfolios: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bx_wealth_portfolios")
        .fetch_one(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    let contributions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bx_contributions")
        .fetch_one(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    let distributions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bx_distributions")
        .fetch_one(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    let valuations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bx_valuation_snapshots")
        .fetch_one(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;
    let tax_records: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bx_tax_records")
        .fetch_one(pool)
        .await
        .map_err(|error| map_bx_error(error.into()))?;

    Ok(Json(BxWealthStatusResponse {
        corpus_root: state.config.bx_wealth_corpus_dir.clone(),
        corpus_present: std::path::Path::new(&state.config.bx_wealth_corpus_dir).is_dir(),
        schema_version,
        owner_scope: "primary".to_string(),
        last_import_run: last_run.map(|(id, kind, status, ended_at)| StatusRun {
            id,
            kind,
            status,
            ended_at,
        }),
        last_approved_dataset: last_dataset.map(|(id, version, approved_at)| StatusDataset {
            id,
            version,
            approved_at,
        }),
        counts: StatusCounts {
            documents,
            funds,
            portfolios,
            contributions,
            distributions,
            valuations,
            tax_records,
        },
    }))
}
