//! Unified portfolio tree routes.

use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use uuid::Uuid;

use obolargus_core::portfolio_tree::{
    CreatePortfolioNode, PortfolioDetail, PortfolioTreeError, PortfolioTreeResponse,
    PortfolioWriteResult, UpdatePortfolioNode, create_portfolio_node, parse_known, parse_valid,
    resolve_portfolio_at, resolve_tree_at, update_portfolio_node,
};

use crate::AppState;
use crate::auth::AuthUser;
use crate::portfolios::{ensure_tree, map_error, tree_owner};
use crate::routes::ApiResult;
use crate::routes::ErrorEnvelope;

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, Json<ErrorEnvelope>)> {
    state.pool.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorEnvelope::new(
                "database_unavailable",
                "no database pool configured",
            )),
        )
    })
}

/// Time-travel query parameters.
#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
pub struct PortfolioQuery {
    /// Effective date or RFC 3339 instant. A date means end of that day UTC.
    pub as_of: Option<String>,
    /// Optional knowledge cutoff date or RFC 3339 instant.
    pub known_as_of: Option<String>,
}

/// Request for creating a child portfolio.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct CreatePortfolioRequest {
    /// Existing parent portfolio in the owner tree.
    pub parent_id: Uuid,
    /// Display name.
    pub name: String,
    /// Optional purpose.
    pub purpose: Option<String>,
}

/// Request for renaming or moving a portfolio.
#[derive(Debug, Default, Deserialize, utoipa::ToSchema)]
pub struct UpdatePortfolioRequest {
    /// New display name.
    pub name: Option<String>,
    /// New purpose.
    pub purpose: Option<String>,
    /// New parent portfolio.
    pub parent_id: Option<Uuid>,
}

fn parse_times(
    query: &PortfolioQuery,
) -> Result<
    (
        obolargus_core::temporal::ValidAt,
        Option<obolargus_core::temporal::KnownAt>,
    ),
    (StatusCode, Json<ErrorEnvelope>),
> {
    let valid = parse_valid(query.as_of.as_deref())
        .map_err(|error| map_error(PortfolioTreeError::Temporal(error)))?;
    let known = parse_known(query.known_as_of.as_deref())
        .map_err(|error| map_error(PortfolioTreeError::Temporal(error)))?;
    Ok((valid, known))
}

/// `GET /api/portfolios` — read the unified three-root portfolio tree.
#[utoipa::path(
    get,
    path = "/api/portfolios",
    tag = "portfolios",
    summary = "Read the unified portfolio tree at a selected date",
    params(PortfolioQuery),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn tree(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Query(query): Query<PortfolioQuery>,
) -> ApiResult<PortfolioTreeResponse> {
    let pool = require_pool(&state)?;
    ensure_tree(pool, &state, &auth).await.map_err(map_error)?;
    let (valid_at, known_at) = parse_times(&query)?;
    let owner = tree_owner(&auth);
    let response = resolve_tree_at(pool, &owner, valid_at, known_at)
        .await
        .map_err(map_error)?;
    Ok(Json(response))
}

/// `GET /api/portfolios/{portfolio_id}` — read one portfolio and subtree.
#[utoipa::path(
    get,
    path = "/api/portfolios/{portfolio_id}",
    tag = "portfolios",
    summary = "Read one portfolio node and its descendant subtree at a selected date",
    params(("portfolio_id" = Uuid, Path, description = "Portfolio id"), PortfolioQuery),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn detail(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(portfolio_id): Path<Uuid>,
    Query(query): Query<PortfolioQuery>,
) -> ApiResult<PortfolioDetail> {
    let pool = require_pool(&state)?;
    ensure_tree(pool, &state, &auth).await.map_err(map_error)?;
    let (valid_at, known_at) = parse_times(&query)?;
    let owner = tree_owner(&auth);
    let response = resolve_portfolio_at(pool, &owner, portfolio_id, valid_at, known_at)
        .await
        .map_err(map_error)?;
    Ok(Json(response))
}

/// `POST /api/portfolios` — create a child portfolio.
#[utoipa::path(
    post,
    path = "/api/portfolios",
    tag = "portfolios",
    summary = "Create a child portfolio in the owner tree",
    request_body = CreatePortfolioRequest,
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn create(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    payload: Result<Json<CreatePortfolioRequest>, JsonRejection>,
) -> ApiResult<PortfolioWriteResult> {
    let Json(request) = payload.map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorEnvelope::validation("Invalid portfolio request body.")),
        )
    })?;
    let pool = require_pool(&state)?;
    ensure_tree(pool, &state, &auth).await.map_err(map_error)?;
    let owner = tree_owner(&auth);
    let result = create_portfolio_node(
        pool,
        &owner,
        CreatePortfolioNode {
            parent_id: request.parent_id,
            name: request.name,
            purpose: request.purpose,
        },
    )
    .await
    .map_err(map_error)?;
    Ok(Json(result))
}

/// `PATCH /api/portfolios/{portfolio_id}` — rename or move a portfolio.
#[utoipa::path(
    patch,
    path = "/api/portfolios/{portfolio_id}",
    tag = "portfolios",
    summary = "Rename or move a portfolio in the owner tree",
    params(("portfolio_id" = Uuid, Path, description = "Portfolio id")),
    request_body = UpdatePortfolioRequest,
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn update(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(portfolio_id): Path<Uuid>,
    payload: Result<Json<UpdatePortfolioRequest>, JsonRejection>,
) -> ApiResult<PortfolioWriteResult> {
    let Json(request) = payload.map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorEnvelope::validation("Invalid portfolio request body.")),
        )
    })?;
    let pool = require_pool(&state)?;
    ensure_tree(pool, &state, &auth).await.map_err(map_error)?;
    let owner = tree_owner(&auth);
    let result = update_portfolio_node(
        pool,
        &owner,
        portfolio_id,
        UpdatePortfolioNode {
            name: request.name,
            purpose: request.purpose,
            parent_id: request.parent_id,
        },
    )
    .await
    .map_err(map_error)?;
    Ok(Json(result))
}
