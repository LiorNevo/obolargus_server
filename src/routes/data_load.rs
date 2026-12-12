//! HTTP handlers for the Data Load page.
//!
//! Implements the read/control surface of
//! `specs/022-market-data-load-ui/contracts/data-load-api.md`.

#![forbid(unsafe_code)]

use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use obolargus_core::market_data::audit::get_load_range_group;
use obolargus_core::market_data::data_domain::DataDomain;
use obolargus_core::market_data::error::MarketDataProviderError;
use obolargus_core::market_data::history::{
    HistoryFilter, LoadHistoryDetail, LoadHistoryPage, RangeProgress, get_history_detail_for_owner,
    list_history, range_progress_for_owner, sweep_stale_groups,
};
use obolargus_core::market_data::identifier_search::{
    IdentifierSearchError, IdentifierSearchRequest, IdentifierSearchResult, search_identifiers,
};
use obolargus_core::market_data::registry::SourceCatalogEntry;
use obolargus_core::market_data::source_state::{SourceStateChangeResult, set_source_enabled};

use crate::AppState;
use crate::auth::AuthUser;
use crate::routes::ApiResult;
pub use crate::routes::{ApiError as ApiErrorDetail, ErrorEnvelope as ApiErrorBody};

fn api_error(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
) -> (StatusCode, Json<ApiErrorBody>) {
    (
        status,
        Json(ApiErrorBody {
            error: ApiErrorDetail {
                code: code.to_string(),
                message: message.into(),
                details: None,
            },
        }),
    )
}

fn map_error(error: MarketDataProviderError) -> (StatusCode, Json<ApiErrorBody>) {
    match error {
        MarketDataProviderError::NotFound(message) => {
            api_error(StatusCode::NOT_FOUND, "not_found", message)
        }
        MarketDataProviderError::Validation(message)
        | MarketDataProviderError::InvalidInput(message) => {
            api_error(StatusCode::BAD_REQUEST, "validation_error", message)
        }
        MarketDataProviderError::Unsupported(message) => {
            api_error(StatusCode::BAD_REQUEST, "validation_error", message)
        }
        // The browser did not fail authentication; the server's upstream
        // credentials did. Report a bad gateway, not 401.
        MarketDataProviderError::Unauthorized(message) => {
            tracing::error!(error = %message, "market-data provider rejected credentials");
            api_error(
                StatusCode::BAD_GATEWAY,
                "upstream_unauthorized",
                "The market-data provider rejected the server credentials.",
            )
        }
        MarketDataProviderError::RateLimited { msg, .. } => {
            tracing::warn!(error = %msg, "market-data provider rate limited");
            api_error(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "The market-data provider is rate limiting requests; retry later.",
            )
        }
        MarketDataProviderError::Transient(message) => {
            tracing::warn!(error = %message, "market-data provider transient failure");
            api_error(
                StatusCode::BAD_GATEWAY,
                "upstream_unavailable",
                "The market-data provider is temporarily unavailable.",
            )
        }
        MarketDataProviderError::Infrastructure(message) => {
            tracing::error!(error = %message, "market-data infrastructure failure");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "storage_failure",
                "The load request could not be completed.",
            )
        }
        _ => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_failure",
            "unexpected server error",
        ),
    }
}

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, Json<ApiErrorBody>)> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })
}

/// One domain in the catalog.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct DomainEntry {
    /// Wire id.
    pub id: String,
    /// Human-readable label.
    pub label: String,
    /// Whether it can be loaded in this release.
    pub loadable: bool,
    /// Why it cannot be loaded, when it cannot.
    pub unavailable_reason: Option<String>,
}

/// Response of `GET /api/data-load/domains`.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct DomainCatalog {
    /// Declared domains.
    pub domains: Vec<DomainEntry>,
}

/// `GET /api/data-load/domains`
#[utoipa::path(
    get,
    path = "/api/data-load/domains",
    tag = "data-load",
    summary = "List data domains",
    description = "Returns every declared data domain and whether it is loadable in this release.",
    responses((status = 200, description = "The domain catalog", body = DomainCatalog))
)]
pub async fn list_domains() -> Json<DomainCatalog> {
    let domains = [DataDomain::MarketData, DataDomain::Holdings]
        .into_iter()
        .map(|domain| DomainEntry {
            id: domain.as_str().to_string(),
            label: domain.label().to_string(),
            loadable: domain.is_loadable(),
            unavailable_reason: domain.unavailable_reason().map(str::to_string),
        })
        .collect();
    Json(DomainCatalog { domains })
}

/// Query for the source catalog.
#[derive(Debug, Deserialize)]
pub struct SourceQuery {
    /// Optional domain filter.
    pub domain: Option<String>,
}

/// Response of `GET /api/data-load/sources`.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct SourceCatalogResponse {
    /// Domain the selectability was computed for.
    pub domain: Option<String>,
    /// Configured sources.
    pub sources: Vec<SourceCatalogEntry>,
}

/// `GET /api/data-load/sources`
#[utoipa::path(
    get,
    path = "/api/data-load/sources",
    tag = "data-load",
    summary = "List configured sources",
    description = "Returns every configured source, including disabled ones, with runtime state and domain metadata.",
    params(("domain" = Option<String>, Query, description = "Optional data domain")),
    responses(
        (status = 200, description = "The source catalog", body = SourceCatalogResponse),
        (status = 400, description = "Unknown domain", body = ApiErrorBody)
    )
)]
pub async fn list_sources(
    State(state): State<AppState>,
    Query(query): Query<SourceQuery>,
) -> ApiResult<SourceCatalogResponse> {
    let domain = match query.domain.as_deref() {
        Some(raw) => Some(
            raw.parse::<DataDomain>()
                .map_err(|error| api_error(StatusCode::BAD_REQUEST, "validation_error", error))?,
        ),
        None => None,
    };
    Ok(Json(SourceCatalogResponse {
        domain: domain.map(|value| value.as_str().to_string()),
        sources: state.market_data.catalog(domain),
    }))
}

/// Query for the read-only identifier search.
#[derive(Debug, Deserialize)]
pub struct IdentifierSearchQuery {
    /// Free-text ticker or company-name query.
    pub q: Option<String>,
    /// Optional data domain (defaults to `market_data`).
    pub domain: Option<String>,
    /// Optional single-source filter.
    pub source: Option<String>,
    /// Optional canonical asset-type filter.
    pub asset_type: Option<String>,
    /// Optional MIC or raw-exchange filter.
    pub exchange: Option<String>,
    /// Page size.
    pub limit: Option<i64>,
    /// Zero-based page offset.
    pub offset: Option<i64>,
}

fn map_identifier_search_error(error: IdentifierSearchError) -> (StatusCode, Json<ApiErrorBody>) {
    match error {
        IdentifierSearchError::Validation(message) => {
            api_error(StatusCode::BAD_REQUEST, "validation_error", message)
        }
        IdentifierSearchError::Storage(message) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_failure",
            message,
        ),
    }
}

/// `GET /api/data-load/identifier-search`
#[utoipa::path(
    get,
    path = "/api/data-load/identifier-search",
    tag = "data-load",
    summary = "Search external identifiers",
    description = "Read-only discovery across enabled sources that can serve the domain. Upstream failures are reported in the 200 body so partial failure stays visible; the operation never writes.",
    params(
        ("q" = String, Query, description = "Free-text ticker or company name (2..=120 characters)"),
        ("domain" = Option<String>, Query, description = "Data domain; defaults to market_data"),
        ("source" = Option<String>, Query, description = "Single answering-source filter"),
        ("asset_type" = Option<String>, Query, description = "Single canonical asset-type filter"),
        ("exchange" = Option<String>, Query, description = "Single MIC or raw-exchange filter"),
        ("limit" = Option<i64>, Query, description = "Page size (1..=100, default 25)"),
        ("offset" = Option<i64>, Query, description = "Zero-based page offset")
    ),
    responses(
        (status = 200, description = "Search outcomes, consolidated candidates, and a page of results", body = IdentifierSearchResult),
        (status = 400, description = "Invalid query, domain, limit, or offset", body = ApiErrorBody),
        (status = 500, description = "Known-state storage failure", body = ApiErrorBody),
        (status = 503, description = "No database pool", body = ApiErrorBody)
    )
)]
pub async fn identifier_search(
    State(state): State<AppState>,
    Query(query): Query<IdentifierSearchQuery>,
) -> ApiResult<IdentifierSearchResult> {
    let request = IdentifierSearchRequest::new(
        query.q.as_deref().unwrap_or(""),
        query.domain.as_deref(),
        query.source,
        query.asset_type,
        query.exchange,
        query.limit,
        query.offset,
    )
    .map_err(map_identifier_search_error)?;
    let pool = require_pool(&state)?;
    let result = search_identifiers(&state.market_data.snapshot(), pool, &request)
        .await
        .map_err(map_identifier_search_error)?;
    Ok(Json(result))
}

/// Body of `PATCH /api/data-load/sources/{source_id}`.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct SourceToggleBody {
    /// Desired state.
    pub enabled: bool,
    /// Optional operator note.
    #[serde(default)]
    pub reason: Option<String>,
}

/// `PATCH /api/data-load/sources/{source_id}`
#[utoipa::path(
    patch,
    path = "/api/data-load/sources/{source_id}",
    tag = "data-load",
    summary = "Enable or disable a configured source",
    description = "Persists the runtime enable state and appends an audit entry. A no-op request returns changed=false and writes no audit row.",
    request_body = SourceToggleBody,
    responses(
        (status = 200, description = "The resulting source state", body = SourceStateChangeResult),
        (status = 400, description = "Invalid body", body = ApiErrorBody),
        (status = 403, description = "Primary owner required", body = ApiErrorBody),
        (status = 404, description = "Unknown source", body = ApiErrorBody),
        (status = 409, description = "Source configuration cannot be enabled", body = ApiErrorBody),
        (status = 500, description = "Storage failure", body = ApiErrorBody),
        (status = 503, description = "No database pool", body = ApiErrorBody)
    )
)]
pub async fn toggle_source(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(source_id): Path<String>,
    Json(body): Json<SourceToggleBody>,
) -> ApiResult<SourceStateChangeResult> {
    if !state.auth.is_primary_owner(&auth) {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "primary_owner_required",
            "Only the primary owner may change data sources.",
        ));
    }
    let pool = require_pool(&state)?;
    let result = set_source_enabled(
        pool,
        &state.market_data,
        &source_id,
        body.enabled,
        Some(&auth.actor_id),
        body.reason.as_deref(),
    )
    .await
    .map_err(map_error)?;
    Ok(Json(result))
}

/// Query for the history list.
#[derive(Debug, Deserialize)]
pub struct HistoryQuery {
    /// Inclusive lower date.
    pub from: Option<String>,
    /// Inclusive upper date.
    pub to: Option<String>,
    /// Data domain.
    pub domain: Option<String>,
    /// Requested/answering/source-change source.
    pub source: Option<String>,
    /// Derived status.
    pub status: Option<String>,
    /// Entry type.
    pub entry_type: Option<String>,
    /// Page size.
    pub limit: Option<u32>,
    /// Offset.
    pub offset: Option<u32>,
}

/// `GET /api/data-load/history`
#[utoipa::path(
    get,
    path = "/api/data-load/history",
    tag = "data-load",
    summary = "List load history",
    description = "Returns paginated load runs, range groups, and source configuration changes, newest first.",
    responses(
        (status = 200, description = "A page of history", body = LoadHistoryPage),
        (status = 400, description = "Invalid filter", body = ApiErrorBody),
        (status = 503, description = "No database pool", body = ApiErrorBody)
    )
)]
pub async fn list_history_handler(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Query(query): Query<HistoryQuery>,
) -> ApiResult<LoadHistoryPage> {
    let pool = require_pool(&state)?;
    let filter = build_filter(query, &auth.owner_id)?;
    let page = list_history(pool, &filter, state.config.data_load_stale_after_seconds)
        .await
        .map_err(map_error)?;
    Ok(Json(page))
}

fn build_filter(
    query: HistoryQuery,
    owner_id: &str,
) -> Result<HistoryFilter, (StatusCode, Json<ApiErrorBody>)> {
    let parse_date = |value: Option<String>,
                      name: &str|
     -> Result<Option<chrono::NaiveDate>, (StatusCode, Json<ApiErrorBody>)> {
        value
            .map(|raw| {
                chrono::NaiveDate::parse_from_str(raw.trim(), "%Y-%m-%d").map_err(|_| {
                    api_error(
                        StatusCode::BAD_REQUEST,
                        "validation_error",
                        format!("invalid {name} date '{raw}'"),
                    )
                })
            })
            .transpose()
    };
    let from = parse_date(query.from, "from")?;
    let to = parse_date(query.to, "to")?;
    if let (Some(from), Some(to)) = (from, to)
        && from > to
    {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "from is later than to",
        ));
    }
    if let Some(domain) = query.domain.as_deref()
        && domain.parse::<DataDomain>().is_err()
    {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            format!("unknown data domain '{domain}'"),
        ));
    }
    if let Some(status) = query.status.as_deref()
        && !matches!(
            status,
            "complete"
                | "partial"
                | "failed"
                | "cancelled"
                | "interrupted"
                | "running"
                | "incomplete"
                | "source_enabled"
                | "source_disabled"
        )
    {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            format!("unknown status '{status}'"),
        ));
    }
    if let Some(entry_type) = query.entry_type.as_deref()
        && !matches!(
            entry_type,
            "load_run" | "range_run" | "source_change" | "run"
        )
    {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            format!("unknown entry type '{entry_type}'"),
        ));
    }
    let limit = query.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "validation_error",
            "limit must be between 1 and 200",
        ));
    }
    Ok(HistoryFilter {
        from,
        to,
        domain: query.domain,
        source: query.source,
        status: query.status,
        entry_type: query.entry_type,
        owner_id: Some(owner_id.to_string()),
        limit: i64::from(limit),
        offset: i64::from(query.offset.unwrap_or(0)),
    })
}

/// `GET /api/data-load/history/{entry_id}`
#[utoipa::path(
    get,
    path = "/api/data-load/history/{entry_id}",
    tag = "data-load",
    summary = "Read one history entry",
    description = "Returns the summary and the complete read-only detail for a run, range, or source change.",
    responses(
        (status = 200, description = "The entry detail", body = LoadHistoryDetail),
        (status = 400, description = "Invalid entry id", body = ApiErrorBody),
        (status = 404, description = "Unknown entry", body = ApiErrorBody),
        (status = 503, description = "No database pool", body = ApiErrorBody)
    )
)]
pub async fn get_history_handler(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(entry_id): Path<Uuid>,
) -> ApiResult<LoadHistoryDetail> {
    let pool = require_pool(&state)?;
    let detail = get_history_detail_for_owner(
        pool,
        entry_id,
        state.config.data_load_stale_after_seconds,
        Some(&auth.owner_id),
    )
    .await
    .map_err(map_error)?;
    Ok(Json(detail))
}

/// `GET /api/data-load/history/groups/{group_id}/progress`
#[utoipa::path(
    get,
    path = "/api/data-load/history/groups/{group_id}/progress",
    tag = "data-load",
    summary = "Read range progress",
    description = "Counts a range group's completed child runs. Returns starting before the first child exists.",
    responses(
        (status = 200, description = "The progress snapshot", body = RangeProgress),
        (status = 400, description = "Invalid group id", body = ApiErrorBody),
        (status = 503, description = "No database pool", body = ApiErrorBody)
    )
)]
pub async fn get_progress_handler(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(group_id): Path<Uuid>,
) -> ApiResult<RangeProgress> {
    let pool = require_pool(&state)?;
    let progress = range_progress_for_owner(
        pool,
        group_id,
        Some(&auth.owner_id),
        state.config.data_load_stale_after_seconds,
    )
    .await
    .map_err(map_error)?;
    Ok(Json(progress))
}

/// Result of a stop request.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct StopRangeResult {
    /// Whether this request durably recorded an accepted stop.
    ///
    /// `false` for an unknown, terminal, stale, or other-owner group; those
    /// cases change nothing and reveal no existence information.
    pub stopped: bool,
}

/// Records an accepted stop before the response is sent.
///
/// The network registry is only a fast-path signal; the durable
/// `cancel_requested_at` marker is what survives a restart.
///
/// Implements FR-018 / FR-020 of `specs/034-production-hardening/spec.md`.
async fn mark_group_stopped(
    pool: &sqlx::PgPool,
    group_id: Uuid,
    owner_id: &str,
    stale_after_seconds: i64,
) -> Result<bool, (StatusCode, Json<ApiErrorBody>)> {
    let group = match get_load_range_group(pool, group_id).await {
        Ok(group) => group,
        Err(MarketDataProviderError::NotFound(_)) => return Ok(false),
        Err(error) => return Err(map_error(error)),
    };
    if group.owner_id != owner_id || group.status != "running" || group.ended_at.is_some() {
        return Ok(false);
    }
    if group.heartbeat_at
        < chrono::Utc::now() - chrono::Duration::seconds(stale_after_seconds.max(0))
    {
        // A dead in-process run is finalized by the stale sweep, not stopped.
        sweep_stale_groups(pool, stale_after_seconds)
            .await
            .map_err(map_error)?;
        return Ok(false);
    }
    let completed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM reference_data_load_runs \
         WHERE range_group_id = $1 AND ended_at IS NOT NULL",
    )
    .bind(group_id)
    .fetch_one(pool)
    .await
    .map_err(|error| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_failure",
            format!("stop lookup failed: {error}"),
        )
    })?;
    if completed >= i64::from(group.dates_requested) {
        // Every requested date already persisted: a late stop must not
        // relabel the run `cancelled`.
        return Ok(false);
    }
    let updated = sqlx::query(
        "UPDATE load_range_groups
         SET cancel_requested_at = NOW()
         WHERE id = $1 AND owner_id = $2 AND status = 'running'
           AND cancel_requested_at IS NULL",
    )
    .bind(group_id)
    .bind(owner_id)
    .execute(pool)
    .await
    .map_err(|error| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_failure",
            format!("stop write failed: {error}"),
        )
    })?;
    Ok(updated.rows_affected() == 1)
}

/// `POST /api/data-load/history/groups/{group_id}/stop`
#[utoipa::path(
    post,
    path = "/api/data-load/history/groups/{group_id}/stop",
    tag = "data-load",
    summary = "Stop a running range load",
    description = "Durably records a stop marker, then requests cooperative cancellation of the live task. In-flight dates are allowed to finish; no new dates start. Returns stopped=false for unknown, terminal, stale, or other-owner groups without changing anything.",
    responses(
        (status = 200, description = "The stop request outcome", body = StopRangeResult),
        (status = 400, description = "Invalid group id", body = ApiErrorBody),
        (status = 503, description = "No database pool", body = ApiErrorBody)
    )
)]
pub async fn stop_range_handler(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(group_id): Path<Uuid>,
) -> ApiResult<StopRangeResult> {
    let pool = require_pool(&state)?;
    let stopped = mark_group_stopped(
        pool,
        group_id,
        &auth.owner_id,
        state.config.data_load_stale_after_seconds,
    )
    .await?;
    if stopped {
        // Fast path only: a missing registry entry still leaves the durable
        // marker that the task or the restart sweep honors.
        let _ = crate::routes::load_cancellation::cancel(group_id);
    }
    Ok(Json(StopRangeResult { stopped }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifier_search_errors_map_to_contract_statuses() {
        let (status, Json(body)) =
            map_identifier_search_error(IdentifierSearchError::Validation("bad query".into()));
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body.error.code, "validation_error");
        assert_eq!(body.error.message, "bad query");

        let (status, Json(body)) =
            map_identifier_search_error(IdentifierSearchError::Storage("database down".into()));
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body.error.code, "storage_failure");
        assert_eq!(body.error.message, "database down");
    }

    #[test]
    fn provider_errors_map_to_contract_statuses() {
        let cases = [
            (
                MarketDataProviderError::NotFound("missing".into()),
                StatusCode::NOT_FOUND,
                "not_found",
            ),
            (
                MarketDataProviderError::Validation("bad".into()),
                StatusCode::BAD_REQUEST,
                "validation_error",
            ),
            (
                MarketDataProviderError::InvalidInput("bad".into()),
                StatusCode::BAD_REQUEST,
                "validation_error",
            ),
            (
                MarketDataProviderError::Unauthorized("denied".into()),
                StatusCode::BAD_GATEWAY,
                "upstream_unauthorized",
            ),
            (
                MarketDataProviderError::Transient("down".into()),
                StatusCode::BAD_GATEWAY,
                "upstream_unavailable",
            ),
            (
                MarketDataProviderError::Infrastructure("down".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
                "storage_failure",
            ),
            (
                MarketDataProviderError::RateLimited {
                    msg: "budget".into(),
                    retry_after: None,
                },
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
            ),
            (
                MarketDataProviderError::Unsupported("no".into()),
                StatusCode::BAD_REQUEST,
                "validation_error",
            ),
        ];

        for (error, expected_status, expected_code) in cases {
            let (status, Json(body)) = map_error(error);
            assert_eq!(status, expected_status);
            assert_eq!(body.error.code, expected_code);
        }
    }
}
