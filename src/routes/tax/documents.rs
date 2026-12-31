//! Tax document list/detail and extracted-field confirmation routes.

use std::collections::HashMap;

use axum::Json;
use axum::extract::{Extension, Multipart, Path, Query, State};
use axum::http::StatusCode;
use obolargus_core::tax::error::TaxError;
use obolargus_core::tax::intake::{
    DocumentFilters, document_detail_response, list_documents_response, update_field,
    upload_pay_slip as upload_pay_slip_core,
};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::routes::tax::{map_error, require_pool, tax_runtime};

/// `GET /api/tax/documents`
#[utoipa::path(
    get,
    path = "/api/tax/documents",
    tag = "tax",
    summary = "List tax documents",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn list_documents(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let tax_year = query
        .get("tax_year")
        .filter(|v| !v.trim().is_empty())
        .map(|v| v.parse::<i32>())
        .transpose()
        .map_err(|_| map_error(TaxError::Validation("invalid tax_year".to_string())))?;
    let superseded = query
        .get("superseded")
        .filter(|v| !v.trim().is_empty())
        .map(|v| match v.as_str() {
            "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => Err(map_error(TaxError::Validation(
                "superseded must be a boolean".to_string(),
            ))),
        })
        .transpose()?;
    let limit = query
        .get("limit")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(50);
    let offset = query
        .get("offset")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);
    if !(1..=200).contains(&limit) || offset < 0 {
        return Err(map_error(TaxError::Validation(
            "limit must be 1-200 and offset >= 0".to_string(),
        )));
    }
    let filters = DocumentFilters {
        tax_year,
        document_family: query.get("document_family").cloned(),
        jurisdiction: query.get("jurisdiction").cloned(),
        extraction_status: query.get("extraction_status").cloned(),
        superseded,
        limit,
        offset,
    };
    let value = list_documents_response(pool, &auth.owner_id, &filters)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}

/// `GET /api/tax/documents/{document_id}`
#[utoipa::path(
    get,
    path = "/api/tax/documents/{document_id}",
    tag = "tax",
    summary = "Read one tax document with extracted fields",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 404, description = "Not found", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn get_document(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(document_id): Path<Uuid>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let value = document_detail_response(pool, &auth.owner_id, document_id)
        .await
        .map_err(map_error)?;
    Ok(Json(value))
}

/// `PATCH /api/tax/documents/{document_id}/fields/{field_id}`
#[utoipa::path(
    patch,
    path = "/api/tax/documents/{document_id}/fields/{field_id}",
    tag = "tax",
    summary = "Confirm, correct, or reject an extracted field",
    responses(
        (status = 200, description = "OK", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 404, description = "Not found", body = serde_json::Value),
        (status = 409, description = "Conflict", body = serde_json::Value),
        (status = 422, description = "Unreadable document", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn patch_field(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path((document_id, field_id)): Path<(Uuid, Uuid)>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let action = body
        .get("action")
        .and_then(|v| v.as_str())
        .ok_or_else(|| map_error(TaxError::Validation("action is required".to_string())))?;
    let value = body.get("value").and_then(|v| v.as_str());
    let field = update_field(
        pool,
        &auth.owner_id,
        document_id,
        field_id,
        &auth.owner_id,
        action,
        value,
    )
    .await
    .map_err(map_error)?;
    Ok(Json(field))
}

/// `GET /api/tax/fields` is intentionally not exposed; fields are embedded in
/// document detail and updated through the document route.
pub fn _field_contract_anchor() -> Value {
    json!({"action": "confirm"})
}

/// `POST /api/tax/pay-slips`
#[utoipa::path(
    post,
    path = "/api/tax/pay-slips",
    tag = "tax",
    summary = "Upload a pay slip for a household member",
    responses(
        (status = 201, description = "Created", body = serde_json::Value),
        (status = 200, description = "Existing duplicate pay slip", body = serde_json::Value),
        (status = 400, description = "Validation error", body = serde_json::Value),
        (status = 401, description = "Unauthorized", body = serde_json::Value),
        (status = 422, description = "Unreadable document", body = serde_json::Value),
        (status = 500, description = "Infrastructure failure", body = serde_json::Value),
        (status = 503, description = "Database unavailable", body = serde_json::Value)
    )
)]
pub async fn upload_pay_slip(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    mut multipart: Multipart,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<crate::routes::ErrorEnvelope>)> {
    let pool = require_pool(&state)?;
    let runtime = tax_runtime(&state);
    let multipart_error = || {
        map_error(TaxError::Validation(
            "invalid multipart pay slip upload".to_string(),
        ))
    };
    let mut member_key = String::new();
    let mut file: Option<(String, Vec<u8>)> = None;
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|_| multipart_error())?
    {
        match field.name() {
            Some("member_key") => {
                member_key = field
                    .text()
                    .await
                    .map_err(|_| multipart_error())?
                    .trim()
                    .to_string();
            }
            Some("file") => {
                if file.is_some() {
                    return Err(map_error(TaxError::Validation(
                        "upload one pay slip per request".to_string(),
                    )));
                }
                let filename = field.file_name().unwrap_or("pay-slip").to_string();
                let bytes = field
                    .bytes()
                    .await
                    .map_err(|_| {
                        map_error(TaxError::Validation(
                            "could not read uploaded file".to_string(),
                        ))
                    })?
                    .to_vec();
                file = Some((filename, bytes));
            }
            _ => {}
        }
    }
    if member_key.is_empty() {
        return Err(map_error(TaxError::Validation(
            "member_key is required".to_string(),
        )));
    }
    let Some((filename, bytes)) = file else {
        return Err(map_error(TaxError::Validation(
            "file is required".to_string(),
        )));
    };
    let (detail, created) = upload_pay_slip_core(
        pool,
        &auth.owner_id,
        &runtime,
        &auth.owner_id,
        &member_key,
        &filename,
        &bytes,
    )
    .await
    .map_err(map_error)?;
    Ok((
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(detail),
    ))
}
