//! BX Wealth document index and content routes.

use axum::body::Body;
use axum::extract::{Extension, Path, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use chrono::NaiveDate;
use serde_json::{Value, json};
use sqlx::FromRow;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::{final_owner_id, require_primary_owner};
use crate::routes::bx_wealth::{ApiErrorBody, api_error, map_bx_error};

type ApiResult<T> = Result<axum::Json<T>, (StatusCode, axum::Json<ApiErrorBody>)>;

fn display_filename(filename: &str) -> String {
    let chars: Vec<char> = filename.chars().collect();
    let mut out = String::with_capacity(filename.len());
    let mut index = 0;
    while index < chars.len() {
        if chars[index].is_ascii_digit() {
            let start = index;
            while index < chars.len() && chars[index].is_ascii_digit() {
                index += 1;
            }
            if index - start >= 5 {
                out.push_str("[account]");
            } else {
                out.extend(&chars[start..index]);
            }
        } else {
            out.push(chars[index]);
            index += 1;
        }
    }
    out
}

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
                  d.jurisdiction, d.size_bytes, d.mime_type, d.page_count
           FROM bx_documents d
           LEFT JOIN bx_funds f ON f.id = d.fund_id
           WHERE d.owner_id = $1
           ORDER BY d.document_date DESC NULLS LAST, d.canonical_filename"#,
    )
    .bind(final_owner_id(&state, &auth))
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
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
                "content_url": format!("/api/bx-wealth/documents/{}/content", row.id),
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
        ),
    >(
        r#"SELECT d.id, d.canonical_filename, d.document_family,
                  f.short_code, d.document_date, d.tax_year, d.jurisdiction,
                  d.size_bytes, d.mime_type, d.page_count
           FROM bx_documents d LEFT JOIN bx_funds f ON f.id = d.fund_id
           WHERE d.id = $1 AND d.owner_id = $2"#,
    )
    .bind(document_id)
    .bind(final_owner_id(&state, &auth))
    .fetch_optional(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?
    .ok_or_else(|| api_error(StatusCode::NOT_FOUND, "not_found", "document not found"))?;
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
        "content_url": format!("/api/bx-wealth/documents/{}/content", row.0),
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
