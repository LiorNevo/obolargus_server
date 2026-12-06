//! BX Wealth tax read routes.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::{final_owner_id, require_primary_owner};
use crate::routes::bx_wealth::{ApiErrorBody, api_error, map_bx_error};

type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiErrorBody>)>;
type TaxRow = (
    Uuid,
    i32,
    Option<String>,
    String,
    Option<String>,
    String,
    Value,
    Uuid,
    i32,
);
type TaxLineRow = (String, Option<String>, String, Option<String>, String, i32);

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, Json<ApiErrorBody>)> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })
}

/// `GET /api/bx-wealth/tax`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/tax",
    tag = "bx-wealth",
    summary = "List tax records",

    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn list(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let rows: Vec<TaxRow> = sqlx::query_as(
        r#"SELECT t.id, t.tax_year, f.short_code, t.document_type, t.jurisdiction,
                  t.form_type, t.key_totals, t.source_document_id, t.source_page
           FROM bx_tax_records t LEFT JOIN bx_funds f ON f.id = t.fund_id
           WHERE t.owner_id = $1 ORDER BY t.tax_year DESC, f.short_code"#,
    )
    .bind(final_owner_id(&state, &auth))
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
    let items: Vec<Value> = rows.into_iter().map(|(id, tax_year, fund, document_type, jurisdiction, form_type, key_totals, source_document_id, source_page)| json!({
        "id": id, "tax_year": tax_year, "fund_code": fund, "document_type": document_type,
        "jurisdiction": jurisdiction, "form_type": form_type, "key_totals": key_totals,
        "source_document_id": source_document_id, "source_page": source_page,
    })).collect();
    Ok(Json(
        json!({ "items": items, "total": items.len(), "limit": 50, "offset": 0 }),
    ))
}

/// `GET /api/bx-wealth/tax/{tax_record_id}`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/tax/{tax_record_id}",
    tag = "bx-wealth",
    summary = "Read a tax record",
    params(("tax_record_id" = Uuid, Path, description = "Tax record id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn detail(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(tax_record_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let row: Option<TaxRow> = sqlx::query_as(
        r#"SELECT t.id, t.tax_year, f.short_code, t.document_type, t.jurisdiction,
                  t.form_type, t.key_totals, t.source_document_id, t.source_page
           FROM bx_tax_records t LEFT JOIN bx_funds f ON f.id = t.fund_id
           WHERE t.id = $1 AND t.owner_id = $2"#,
    )
    .bind(tax_record_id)
    .bind(final_owner_id(&state, &auth))
    .fetch_optional(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
    let Some((
        id,
        tax_year,
        fund,
        document_type,
        jurisdiction,
        form_type,
        key_totals,
        source_document_id,
        source_page,
    )) = row
    else {
        return Err(api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "tax record not found",
        ));
    };
    let lines: Vec<TaxLineRow> = sqlx::query_as(
        "SELECT line_id, line_box, line_description, country_code, amount::text, sort_order FROM bx_tax_line_items WHERE tax_record_id = $1 ORDER BY sort_order, line_id",
    )
    .bind(tax_record_id)
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
    Ok(Json(json!({
        "id": id, "tax_year": tax_year, "fund_code": fund, "document_type": document_type,
        "jurisdiction": jurisdiction, "form_type": form_type, "key_totals": key_totals,
        "source_document_id": source_document_id, "source_page": source_page,
        "lines": lines.into_iter().map(|(line_id, line_box, description, country, amount, order)| json!({
            "line_id": line_id, "line_box": line_box, "line_description": description,
            "country_code": country, "amount": amount, "sort_order": order
        })).collect::<Vec<_>>(),
    })))
}
