//! Startup actor bootstrap and legacy ownership backfill.
//!
//! Runs after migrations and before the HTTP listener. It seeds the primary
//! actor from `PRIMARY_OWNER_EMAIL` with an unbound Google subject, reassigns
//! legacy `dev-user` / `NULL` ownership to that actor when authentication is
//! enabled, and loads the actor cache. All statements are idempotent, and any
//! failure aborts startup rather than serving with half-loaded identity state.
//!
//! Contract: `specs/034-production-hardening/data-model.md` §9.

use std::fmt;

use sqlx::PgPool;
use uuid::Uuid;

use obolargus_core::bx_wealth::BX_WEALTH_OWNER_SENTINEL;

use super::AuthState;

/// Why startup bootstrap failed.
#[derive(Debug)]
pub enum BootstrapError {
    /// Actor registry or ownership backfill failed.
    Database(String),
}

impl fmt::Display for BootstrapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(detail) => write!(f, "authentication bootstrap failed: {detail}"),
        }
    }
}

impl std::error::Error for BootstrapError {}

impl From<sqlx::Error> for BootstrapError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error.to_string())
    }
}

/// An ownership table and the statement that reassigns legacy owners to the
/// primary actor. The table names are internal constants, never user input.
///
/// `automation_flows` is handled separately because its `(owner_id, lower(name))`
/// unique index can collide with an existing primary-owner flow of the same
/// name while legacy data is being reassigned.
const REASSIGN_STATEMENTS: &[(&str, &str)] = &[
    (
        "automation_context",
        "UPDATE automation_context SET owner_id = $1
         WHERE owner_id IS NULL OR owner_id = 'dev-user'",
    ),
    (
        "morpheus_conversations",
        "UPDATE morpheus_conversations SET owner_id = $1
         WHERE owner_id IS NULL OR owner_id = 'dev-user'",
    ),
    (
        "reference_data_load_runs",
        "UPDATE reference_data_load_runs SET owner_id = $1
         WHERE owner_id IS NULL OR owner_id = 'dev-user'",
    ),
    (
        "load_range_groups",
        "UPDATE load_range_groups SET owner_id = $1
         WHERE owner_id = 'dev-user'",
    ),
    (
        "automation_runs",
        "UPDATE automation_runs SET owner_id = $1
         WHERE owner_id IS NULL OR owner_id = 'dev-user'",
    ),
    (
        "import_sessions",
        "UPDATE import_sessions SET owner_id = $1
         WHERE owner_id IS NULL OR owner_id = 'dev-user'",
    ),
    (
        "import_files",
        "UPDATE import_files SET owner_id = $1
         WHERE owner_id IS NULL OR owner_id = 'dev-user'",
    ),
    (
        "import_commits",
        "UPDATE import_commits SET owner_id = $1
         WHERE owner_id IS NULL OR owner_id = 'dev-user'",
    ),
];

/// Reassigns legacy import records that do not collide with an existing
/// primary-owner record. Colliding records stay with their session for audit
/// but are marked duplicates so the primary owner does not inherit a second
/// row with the same identity.
async fn reassign_legacy_import_records(pool: &PgPool, owner: &str) -> Result<u64, sqlx::Error> {
    let reassigned = sqlx::query(
        "UPDATE import_records r SET owner_id = $1
         WHERE (r.owner_id IS NULL OR r.owner_id = 'dev-user')
           AND NOT EXISTS (
               SELECT 1 FROM import_records p
               WHERE p.owner_id = $1
                 AND p.record_type = r.record_type
                 AND p.natural_key = r.natural_key
           )",
    )
    .bind(owner)
    .execute(pool)
    .await?
    .rows_affected();

    let duplicates = sqlx::query(
        "UPDATE import_records r
         SET status = 'duplicate',
             reason = 'legacy duplicate after auth migration'
         WHERE (r.owner_id IS NULL OR r.owner_id = 'dev-user')
           AND EXISTS (
               SELECT 1 FROM import_records p
               WHERE p.owner_id = $1
                 AND p.record_type = r.record_type
                 AND p.natural_key = r.natural_key
           )",
    )
    .bind(owner)
    .execute(pool)
    .await?
    .rows_affected();

    Ok(reassigned + duplicates)
}

/// Reassigns BX staging rows written in local development mode.
///
/// `bx_staged_datasets` has `UNIQUE (owner_id, version)` and only one approved
/// dataset per owner, so each legacy row gets the next free version and an
/// approved row is superseded when the primary owner already has one.
async fn reassign_legacy_bx_staging(pool: &PgPool, owner: &str) -> Result<u64, sqlx::Error> {
    let runs = sqlx::query(
        "UPDATE bx_import_runs SET owner_id = $1
         WHERE owner_id = 'dev-user' OR owner_id = $2",
    )
    .bind(owner)
    .bind(BX_WEALTH_OWNER_SENTINEL)
    .execute(pool)
    .await?
    .rows_affected();

    let legacy: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM bx_staged_datasets
         WHERE owner_id = 'dev-user' OR owner_id = $1
         ORDER BY version",
    )
    .bind(BX_WEALTH_OWNER_SENTINEL)
    .fetch_all(pool)
    .await?;
    let mut reassigned = 0;
    for id in legacy {
        let has_approved: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM bx_staged_datasets
                           WHERE owner_id = $1 AND status = 'approved')",
        )
        .bind(owner)
        .fetch_one(pool)
        .await?;
        let version: i32 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(version), 0) + 1 FROM bx_staged_datasets WHERE owner_id = $1",
        )
        .bind(owner)
        .fetch_one(pool)
        .await?;
        sqlx::query(
            "UPDATE bx_staged_datasets
             SET owner_id = $1, version = $2,
                 status = CASE WHEN status = 'approved' AND $3 THEN 'superseded' ELSE status END
             WHERE id = $4",
        )
        .bind(owner)
        .bind(version)
        .bind(has_approved)
        .bind(id)
        .execute(pool)
        .await?;
        reassigned += 1;
    }
    Ok(runs + reassigned)
}

/// Reassigns legacy automation flows, renaming only the flows whose names
/// collide with a flow already owned by the primary actor.
///
/// The unique index is on `(owner_id, lower(name))`. A plain bulk update can
/// violate it when both owners have a flow named the same. Colliding legacy
/// flows get a stable `(legacy <id>)` suffix instead of being deleted.
async fn reassign_legacy_flows(pool: &PgPool, owner: &str) -> Result<u64, sqlx::Error> {
    let legacy: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT id, name FROM automation_flows \
         WHERE owner_id IS NULL OR owner_id = 'dev-user'",
    )
    .fetch_all(pool)
    .await?;

    let mut reassigned = 0;
    for (flow_id, name) in legacy {
        let collides: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM automation_flows
                WHERE owner_id = $1
                  AND lower(name) = lower($2)
                  AND id <> $3
                  AND deleted_at IS NULL
             )",
        )
        .bind(owner)
        .bind(&name)
        .bind(flow_id)
        .fetch_one(pool)
        .await?;

        if collides {
            let renamed = format!("{name} (legacy {flow_id})");
            sqlx::query("UPDATE automation_flows SET name = $1 WHERE id = $2")
                .bind(renamed)
                .bind(flow_id)
                .execute(pool)
                .await?;
        }

        let result = sqlx::query("UPDATE automation_flows SET owner_id = $1 WHERE id = $2")
            .bind(owner)
            .bind(flow_id)
            .execute(pool)
            .await?;
        reassigned += result.rows_affected();
    }
    Ok(reassigned)
}

/// Seeds the primary actor, backfills legacy ownership, and loads the cache.
pub async fn run(pool: &PgPool, auth: &AuthState) -> Result<(), BootstrapError> {
    let tree_owner = if auth.settings.enabled {
        let primary = auth
            .store
            .seed_primary(&auth.settings.primary_owner_email)
            .await
            .map_err(|error| BootstrapError::Database(error.to_string()))?;
        let owner = primary.id.to_string();

        // Runs without an owner inherit their flow's owner first; anything
        // still unowned is legacy data and moves to the primary actor.
        sqlx::query(
            "UPDATE automation_runs r SET owner_id = f.owner_id
             FROM automation_flows f
             WHERE r.flow_id = f.id AND r.owner_id IS NULL",
        )
        .execute(pool)
        .await?;

        let flows = reassign_legacy_flows(pool, &owner).await?;
        if flows > 0 {
            tracing::info!(
                rows = flows,
                owner_id = %owner,
                "reassigned legacy automation flows"
            );
        }

        let import_records = reassign_legacy_import_records(pool, &owner).await?;
        if import_records > 0 {
            tracing::info!(
                rows = import_records,
                owner_id = %owner,
                "reassigned legacy import records"
            );
        }

        let bx_staging = reassign_legacy_bx_staging(pool, &owner).await?;
        if bx_staging > 0 {
            tracing::info!(
                rows = bx_staging,
                owner_id = %owner,
                "reassigned legacy BX staging rows"
            );
        }

        for (table, statement) in REASSIGN_STATEMENTS {
            let result = sqlx::query(sqlx::AssertSqlSafe(*statement))
                .bind(&owner)
                .execute(pool)
                .await?;
            if result.rows_affected() > 0 {
                tracing::info!(
                    table = *table,
                    rows = result.rows_affected(),
                    owner_id = %owner,
                    "reassigned legacy ownership to the primary actor"
                );
            }
        }
        tracing::info!(
            actor_id = %primary.id,
            email = %primary.email,
            "seeded primary authentication actor"
        );
        Some(owner)
    } else {
        Some(super::DEV_USER_ID.to_string())
    };

    if let Some(owner) = tree_owner {
        obolargus_core::portfolio_tree::ensure_portfolio_tree(
            pool,
            &owner,
            true,
            chrono::Utc::now(),
        )
        .await
        .map_err(|error| {
            BootstrapError::Database(format!("portfolio tree bootstrap failed: {error}"))
        })?;
    }

    let actors = auth
        .store
        .load()
        .await
        .map_err(|error| BootstrapError::Database(error.to_string()))?;
    let count = actors.len();
    auth.actors.replace_all(actors);
    tracing::info!(count, "loaded authentication actor cache");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_error_names_the_phase() {
        let error = BootstrapError::Database("boom".to_string());
        assert!(
            error
                .to_string()
                .contains("authentication bootstrap failed")
        );
    }

    #[test]
    fn every_reassign_statement_targets_its_table() {
        for (table, statement) in REASSIGN_STATEMENTS {
            assert!(statement.contains(table), "statement must target {table}");
            assert!(statement.contains("dev-user"));
        }
    }
}
