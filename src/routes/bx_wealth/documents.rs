//! BX Wealth document index and content routes.

use axum::body::Body;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use chrono::NaiveDate;
use obolargus_core::bx_wealth::extract::spreadsheet::extract_sheet_page_bytes;
use obolargus_core::imports::storage::display_filename;
use obolargus_core::portfolio_tree::resolve_portfolio_paths;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::FromRow;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::{final_owner_id, require_primary_owner};
use crate::routes::bx_wealth::{ApiErrorBody, api_error, map_bx_error};

use crate::routes::ApiResult;

#[derive(Debug, FromRow)]
struct DocumentRow {
    id: Uuid,
    canonical_filename: String,
    document_family: String,
    fund_code: Option<String>,
    document_date: Option<NaiveDate>,
    tax_year: Option<i32>,
    jurisdiction: Option<String>,
    size_bytes: i64,
    mime_type: String,
    page_count: Option<i32>,
    portfolio_id: Option<Uuid>,
}

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, axum::Json<ApiErrorBody>)> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })
}

/// `GET /api/bx-wealth/documents`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/documents",
    tag = "bx-wealth",
    summary = "List documents",

    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn list(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let rows = sqlx::query_as::<_, DocumentRow>(
        r#"SELECT d.id, d.canonical_filename, d.document_family,
                  f.short_code AS fund_code, d.document_date, d.tax_year,
                  d.jurisdiction, d.size_bytes, d.mime_type, d.page_count,
                  d.portfolio_id
           FROM bx_documents d
           LEFT JOIN bx_funds f ON f.id = d.fund_id
           WHERE d.owner_id = $1
           ORDER BY d.document_date DESC NULLS LAST, d.canonical_filename"#,
    )
    .bind(final_owner_id(&state, &auth))
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
    let portfolio_ids: Vec<Uuid> = rows.iter().filter_map(|row| row.portfolio_id).collect();
    let paths = resolve_portfolio_paths(pool, &auth.owner_id, &portfolio_ids)
        .await
        .map_err(|error| {
            tracing::error!(%error, "portfolio path lookup failed");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "infrastructure",
                "The document list could not be read.",
            )
        })?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|row| {
            json!({
                "id": row.id,
                "canonical_filename": row.canonical_filename,
                "display_filename": display_filename(&row.canonical_filename),
                "document_family": row.document_family,
                "fund_code": row.fund_code,
                "document_date": row.document_date,
                "tax_year": row.tax_year,
                "jurisdiction": row.jurisdiction,
                "size_bytes": row.size_bytes,
                "mime_type": row.mime_type,
                "page_count": row.page_count,
                "portfolio_id": row.portfolio_id,
                "portfolio_path": row.portfolio_id.and_then(|id| paths.get(&id)),
                "content_url": format!("/bx-wealth/documents/{}/content", row.id),
            })
        })
        .collect();
    Ok(axum::Json(json!({
        "items": items,
        "total": items.len(),
        "limit": 50,
        "offset": 0,
    })))
}

/// `GET /api/bx-wealth/documents/{document_id}`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/documents/{document_id}",
    tag = "bx-wealth",
    summary = "Read document metadata",
    params(("document_id" = Uuid, Path, description = "Document id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn detail(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(document_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let row = sqlx::query_as::<
        _,
        (
            Uuid,
            String,
            String,
            Option<String>,
            Option<NaiveDate>,
            Option<i32>,
            Option<String>,
            i64,
            String,
            Option<i32>,
            Option<Uuid>,
        ),
    >(
        r#"SELECT d.id, d.canonical_filename, d.document_family,
                  f.short_code, d.document_date, d.tax_year, d.jurisdiction,
                  d.size_bytes, d.mime_type, d.page_count, d.portfolio_id
           FROM bx_documents d LEFT JOIN bx_funds f ON f.id = d.fund_id
           WHERE d.id = $1 AND d.owner_id = $2"#,
    )
    .bind(document_id)
    .bind(final_owner_id(&state, &auth))
    .fetch_optional(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?
    .ok_or_else(|| api_error(StatusCode::NOT_FOUND, "not_found", "document not found"))?;
    let paths = resolve_portfolio_paths(pool, &auth.owner_id, row.10.as_slice())
        .await
        .map_err(|error| {
            tracing::error!(%error, "portfolio path lookup failed");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "infrastructure",
                "The document could not be read.",
            )
        })?;
    Ok(axum::Json(json!({
        "id": row.0,
        "canonical_filename": row.1,
        "display_filename": display_filename(&row.1),
        "document_family": row.2,
        "fund_code": row.3,
        "document_date": row.4,
        "tax_year": row.5,
        "jurisdiction": row.6,
        "size_bytes": row.7,
        "mime_type": row.8,
        "page_count": row.9,
        "portfolio_id": row.10,
        "portfolio_path": row.10.and_then(|id| paths.get(&id)),
        "content_url": format!("/bx-wealth/documents/{}/content", row.0),
    })))
}

/// `GET /api/bx-wealth/documents/{document_id}/content`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/documents/{document_id}/content",
    tag = "bx-wealth",
    summary = "Read document content",
    params(("document_id" = Uuid, Path, description = "Document id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn content(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(document_id): Path<Uuid>,
) -> Result<Response, (StatusCode, axum::Json<ApiErrorBody>)> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let row = sqlx::query_as::<_, (String, String, String, Vec<u8>)>(
        r#"SELECT d.mime_type, d.canonical_filename, c.sha256, c.content
           FROM bx_documents d
           JOIN bx_document_content c ON c.document_id = d.id
           WHERE d.id = $1 AND d.owner_id = $2"#,
    )
    .bind(document_id)
    .bind(final_owner_id(&state, &auth))
    .fetch_optional(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?
    .ok_or_else(|| api_error(StatusCode::NOT_FOUND, "not_found", "document not found"))?;
    let disposition = if row.0 == "application/pdf" {
        format!("inline; filename=\"{}\"", row.1)
    } else {
        format!("attachment; filename=\"{}\"", row.1)
    };
    let mut response = Response::new(Body::from(row.3));
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&row.0)
            .unwrap_or(HeaderValue::from_static("application/octet-stream")),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&disposition).unwrap_or(HeaderValue::from_static("attachment")),
    );
    headers.insert(
        header::ETAG,
        HeaderValue::from_str(&format!("\"{}\"", row.2))
            .unwrap_or(HeaderValue::from_static("\"\"")),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=0, must-revalidate"),
    );
    headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    Ok(response)
}

/// A spreadsheet sheet's row window for the in-app viewer.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SheetPreview {
    /// Sheet names in workbook order.
    pub sheets: Vec<String>,
    /// Zero-based index of the returned sheet.
    pub sheet_index: usize,
    /// Name of the returned sheet.
    pub name: String,
    /// Rows in the requested window.
    pub rows: Vec<Vec<String>>,
    /// Rows in the sheet.
    pub total_rows: usize,
    /// Columns in the sheet.
    pub total_columns: usize,
    /// Columns included in a window.
    pub column_limit: usize,
    /// Rows omitted before the window.
    pub offset: usize,
    /// Maximum rows in a window.
    pub limit: usize,
}

/// Paging request for a sheet preview.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct SheetPreviewQuery {
    /// Zero-based sheet index.
    pub sheet: Option<u32>,
    /// Rows to skip.
    pub offset: Option<u32>,
    /// Rows per window, 1-500.
    pub limit: Option<u32>,
}

// shortcut: only the requested sheet is parsed; wide sheets stay capped.
const PREVIEW_MAX_ROWS: u32 = 500;
const PREVIEW_MAX_COLUMNS: usize = 100;

impl SheetPreviewQuery {
    fn sheet(&self) -> usize {
        self.sheet.unwrap_or(0) as usize
    }

    fn offset(&self) -> usize {
        self.offset.unwrap_or(0) as usize
    }

    fn limit(&self) -> usize {
        self.limit
            .unwrap_or(PREVIEW_MAX_ROWS)
            .clamp(1, PREVIEW_MAX_ROWS) as usize
    }
}

/// `GET /api/bx-wealth/documents/{document_id}/preview`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/documents/{document_id}/preview",
    tag = "bx-wealth",
    summary = "Preview one sheet of a spreadsheet document",
    params(
        ("document_id" = Uuid, Path, description = "Document id"),
        ("sheet" = Option<u32>, Query, description = "Zero-based sheet index"),
        ("offset" = Option<u32>, Query, description = "Rows to skip"),
        ("limit" = Option<u32>, Query, description = "Rows per window, 1-500")
    ),
    responses(
        (status = 200, description = "OK", body = SheetPreview),
        (status = 400, description = "Not a readable spreadsheet", body = ApiErrorBody),
        (status = 404, description = "Not found", body = ApiErrorBody)
    )
)]
pub async fn preview(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(document_id): Path<Uuid>,
    Query(query): Query<SheetPreviewQuery>,
) -> ApiResult<SheetPreview> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let row = sqlx::query_as::<_, (String, Vec<u8>)>(
        r#"SELECT d.canonical_filename, c.content
           FROM bx_documents d
           JOIN bx_document_content c ON c.document_id = d.id
           WHERE d.id = $1 AND d.owner_id = $2"#,
    )
    .bind(document_id)
    .bind(final_owner_id(&state, &auth))
    .fetch_optional(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?
    .ok_or_else(|| api_error(StatusCode::NOT_FOUND, "not_found", "document not found"))?;
    let page = extract_sheet_page_bytes(
        &row.0,
        &row.1,
        query.sheet(),
        query.offset(),
        query.limit(),
        PREVIEW_MAX_COLUMNS,
    )
    .map_err(map_bx_error)?;
    Ok(axum::Json(SheetPreview {
        sheets: page.sheets,
        sheet_index: page.index,
        name: page.name,
        rows: page.rows,
        total_rows: page.total_rows,
        total_columns: page.total_columns,
        column_limit: PREVIEW_MAX_COLUMNS,
        offset: query.offset(),
        limit: query.limit(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_query_defaults_and_clamps() {
        let default = SheetPreviewQuery::default();
        assert_eq!(default.sheet(), 0);
        assert_eq!(default.offset(), 0);
        assert_eq!(default.limit(), PREVIEW_MAX_ROWS as usize);

        let high = SheetPreviewQuery {
            sheet: Some(3),
            offset: Some(7),
            limit: Some(9_999),
        };
        assert_eq!(high.sheet(), 3);
        assert_eq!(high.offset(), 7);
        assert_eq!(high.limit(), PREVIEW_MAX_ROWS as usize);

        let zero = SheetPreviewQuery {
            sheet: None,
            offset: None,
            limit: Some(0),
        };
        assert_eq!(zero.limit(), 1);
    }
}
