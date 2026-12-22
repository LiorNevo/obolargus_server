//! Durable two-phase audit for MCP tool invocations.

use std::time::Instant;

use sqlx::PgPool;
use uuid::Uuid;

use crate::auth::AuthUser;
use crate::mcp::error::ToolError;

/// Records the start of a tool invocation and returns its audit row id.
///
/// Execution must not proceed if this insert fails.
pub async fn start(
    pool: &PgPool,
    auth: &AuthUser,
    tool_name: &str,
) -> Result<(Uuid, Instant), ToolError> {
    let started = Instant::now();
    let id: Uuid = sqlx::query_scalar(
        r#"INSERT INTO mcp_tool_invocations (actor_id, owner_id, tool_name, outcome)
           VALUES ($1, $2, $3, 'started')
           RETURNING id"#,
    )
    .bind(&auth.actor_id)
    .bind(&auth.owner_id)
    .bind(tool_name)
    .fetch_one(pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, tool_name, "mcp audit start insert failed");
        ToolError::audit_unavailable()
    })?;
    Ok((id, started))
}

/// Records the terminal outcome of an invocation.
///
/// A update failure is logged and leaves the durable `started` row intact.
pub async fn finish(
    pool: &PgPool,
    id: Uuid,
    tool_name: &str,
    outcome: &str,
    error_code: Option<&str>,
    started: Instant,
) {
    let duration_ms = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
    let result = sqlx::query(
        r#"UPDATE mcp_tool_invocations
              SET outcome = $2,
                  error_code = $3,
                  duration_ms = $4,
                  completed_at = NOW()
            WHERE id = $1"#,
    )
    .bind(id)
    .bind(outcome)
    .bind(error_code)
    .bind(duration_ms)
    .execute(pool)
    .await;
    if let Err(error) = result {
        tracing::error!(error = %error, tool_name, audit_id = %id, "mcp audit completion update failed");
    }
}

/// Finishes an invocation as `success`.
pub async fn finish_success(pool: &PgPool, id: Uuid, tool_name: &str, started: Instant) {
    finish(pool, id, tool_name, "success", None, started).await;
}

/// Finishes an invocation as `error`.
pub async fn finish_error(
    pool: &PgPool,
    id: Uuid,
    tool_name: &str,
    error: &ToolError,
    started: Instant,
) {
    finish(pool, id, tool_name, "error", Some(error.code), started).await;
}
