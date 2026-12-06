//! Read-only migration status routes.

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
type MigrationRow = (
    Uuid,
    String,
    Uuid,
    String,
    String,
    String,
    chrono::DateTime<chrono::Utc>,
    Option<chrono::DateTime<chrono::Utc>>,
    Option<chrono::DateTime<chrono::Utc>>,
);
type MigrationDetailRow = (
    Uuid,
    String,
    Uuid,
    String,
    String,
    String,
    Value,
    chrono::DateTime<chrono::Utc>,
    Option<chrono::DateTime<chrono::Utc>>,
    Option<chrono::DateTime<chrono::Utc>>,
);

fn require_pool(state: &AppState) -> Result<&sqlx::PgPool, (StatusCode, Json<ApiErrorBody>)> {
    state.pool.as_ref().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database_unavailable",
            "no database pool configured",
        )
    })
}

/// `GET /api/bx-wealth/migrations`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/migrations",
    tag = "bx-wealth",
    summary = "List migration sets",

    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn list(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let rows: Vec<MigrationRow> = sqlx::query_as(
        r#"SELECT id, package_version, dataset_id, schema_version, corpus_fingerprint, status, generated_at, applied_at, verified_at
           FROM bx_migration_sets WHERE owner_id = $1 ORDER BY generated_at DESC"#,
    )
    .bind(final_owner_id(&state, &auth))
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(
            |(
                id,
                package_version,
                dataset_id,
                schema_version,
                fingerprint,
                status,
                generated_at,
                applied_at,
                verified_at,
            )| {
                json!({
                    "id": id,
                    "package_version": package_version,
                    "dataset_id": dataset_id,
                    "schema_version": schema_version,
                    "corpus_fingerprint": fingerprint,
                    "status": status,
                    "generated_at": generated_at,
                    "applied_at": applied_at,
                    "verified_at": verified_at,
                })
            },
        )
        .collect();
    Ok(Json(
        json!({ "items": items, "total": items.len(), "limit": 50, "offset": 0 }),
    ))
}

/// `GET /api/bx-wealth/migrations/{migration_set_id}`
#[utoipa::path(
    get,
    path = "/api/bx-wealth/migrations/{migration_set_id}",
    tag = "bx-wealth",
    summary = "Read a migration set",
    params(("migration_set_id" = Uuid, Path, description = "Migration set id")),
    responses((status = 200, description = "OK", body = serde_json::Value))
)]
pub async fn detail(
    State(state): State<AppState>,
    Extension(auth): Extension<AuthUser>,
    Path(migration_set_id): Path<Uuid>,
) -> ApiResult<Value> {
    let pool = require_pool(&state)?;
    require_primary_owner(&state, &auth).map_err(map_bx_error)?;
    let row: Option<MigrationDetailRow> = sqlx::query_as(
        r#"SELECT id, package_version, dataset_id, schema_version, corpus_fingerprint, status, manifest, generated_at, applied_at, verified_at
           FROM bx_migration_sets WHERE id = $1 AND owner_id = $2"#,
    )
    .bind(migration_set_id)
    .bind(final_owner_id(&state, &auth))
    .fetch_optional(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
    let Some((
        id,
        package_version,
        dataset_id,
        schema_version,
        fingerprint,
        status,
        manifest,
        generated_at,
        applied_at,
        verified_at,
    )) = row
    else {
        return Err(api_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "migration set not found",
        ));
    };
    let files: Vec<(i32, String, String, String, String, String)> = sqlx::query_as(
        "SELECT ordinal, kind, relative_path, plaintext_sha256, status, COALESCE(ciphertext_sha256, '') FROM bx_migration_files WHERE migration_set_id = $1 ORDER BY ordinal",
    )
    .bind(migration_set_id)
    .fetch_all(pool)
    .await
    .map_err(|error| map_bx_error(error.into()))?;
    Ok(Json(json!({
        "id": id,
        "package_version": package_version,
        "dataset_id": dataset_id,
        "schema_version": schema_version,
        "corpus_fingerprint": fingerprint,
        "status": status,
        "manifest": manifest,
        "generated_at": generated_at,
        "applied_at": applied_at,
        "verified_at": verified_at,
        "files": files.into_iter().map(|(ordinal, kind, path, plaintext, status, ciphertext)| json!({
            "ordinal": ordinal, "kind": kind, "relative_path": path,
            "plaintext_sha256": plaintext, "ciphertext_sha256": ciphertext, "status": status
        })).collect::<Vec<_>>(),
    })))
}
