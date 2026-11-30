//! Startup and periodic cleanup for Morpheus turns, approvals, and images.

use sqlx::PgPool;

use obolargus_core::morpheus::error::MorpheusError;
use obolargus_core::morpheus::persistence;

/// Marks interrupted turns, expires approvals, clears leaked images, and
/// removes stale leases.
pub async fn run(pool: &PgPool) -> Result<(), MorpheusError> {
    let interrupted = persistence::mark_interrupted(pool).await?;
    if interrupted > 0 {
        tracing::warn!(interrupted, "marked interrupted Morpheus turns");
    }
    sqlx::query(
        "UPDATE morpheus_approval_requests SET status = 'expired', decided_at = NOW() \
         WHERE status = 'pending'",
    )
    .execute(pool)
    .await
    .map_err(MorpheusError::db)?;
    sqlx::query(
        "UPDATE morpheus_observations SET status = 'expired', image = NULL, elements = NULL, \
                deleted_at = COALESCE(deleted_at, NOW()) \
         WHERE status = 'requested' AND expires_at < NOW()",
    )
    .execute(pool)
    .await
    .map_err(MorpheusError::db)?;
    sqlx::query(
        "UPDATE morpheus_observations SET image = NULL, elements = NULL, \
                deleted_at = COALESCE(deleted_at, NOW()) \
         WHERE image IS NOT NULL AND (expires_at < NOW() OR turn_id IN ( \
             SELECT id FROM morpheus_turns WHERE status IN ('completed','stopped','failed')))",
    )
    .execute(pool)
    .await
    .map_err(MorpheusError::db)?;
    sqlx::query(
        "UPDATE morpheus_compactions SET status = 'failed', error_code = 'interrupted', \
                error_message = 'The compaction was interrupted. Try again.', \
                completed_at = COALESCE(completed_at, NOW()), updated_at = NOW() \
         WHERE status IN ('queued', 'running')",
    )
    .execute(pool)
    .await
    .map_err(MorpheusError::db)?;
    sqlx::query(
        "UPDATE morpheus_skill_loads SET status = 'timed_out', error_code = 'skill_unavailable', \
                error_message = 'The browser did not provide the skill in time.', \
                completed_at = COALESCE(completed_at, NOW()) \
         WHERE status = 'requested' AND expires_at < NOW()",
    )
    .execute(pool)
    .await
    .map_err(MorpheusError::db)?;
    sqlx::query(
        "UPDATE morpheus_skill_loads SET content = NULL, content_bytes = 0 \
         WHERE content IS NOT NULL AND turn_id IN ( \
             SELECT id FROM morpheus_turns WHERE status IN ('completed','stopped','failed'))",
    )
    .execute(pool)
    .await
    .map_err(MorpheusError::db)?;
    sqlx::query("DELETE FROM morpheus_control_leases WHERE expires_at < NOW()")
        .execute(pool)
        .await
        .map_err(MorpheusError::db)?;
    sqlx::query(
        "UPDATE morpheus_surfaces SET status = 'failed', updated_at = NOW() \
         WHERE status = 'streaming'",
    )
    .execute(pool)
    .await
    .map_err(MorpheusError::db)?;
    sqlx::query(
        "UPDATE morpheus_tool_calls SET status = 'failed', error_code = 'interrupted', \
                error_message = 'The surface render was interrupted.', completed_at = NOW() \
         WHERE kind LIKE 'surface%' AND status IN ('proposed', 'approved', 'running')",
    )
    .execute(pool)
    .await
    .map_err(MorpheusError::db)?;
    Ok(())
}
