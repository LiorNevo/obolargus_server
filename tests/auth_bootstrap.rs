//! Startup bootstrap: seed the primary actor and load the registry cache.
//!
//! Skips when no test database is configured, like the other database-backed
//! suites.

use obolargus_server::auth::AuthState;
use obolargus_server::auth::bootstrap;
use obolargus_server::config::AppConfig;

static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn database_url() -> Option<String> {
    std::env::var("TEST_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .ok()
        .filter(|url| !url.trim().is_empty())
}

async fn migrated_pool() -> Option<sqlx::PgPool> {
    let url = database_url()?;
    let pool = match sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
    {
        Ok(pool) => pool,
        Err(error) => {
            eprintln!("SKIPPED: could not connect to the test database: {error}");
            return None;
        }
    };
    if let Err(error) = sqlx::migrate!("../obolargus_core/migrations")
        .run(&pool)
        .await
    {
        eprintln!("SKIPPED: could not migrate the test database: {error}");
        return None;
    }
    Some(pool)
}

#[tokio::test]
async fn bootstrap_seeds_the_primary_actor_and_loads_the_cache() {
    let _guard = LOCK.lock().await;
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let suffix = uuid::Uuid::new_v4();
    let primary_email = format!("primary-{suffix}@example.com");
    let other_email = format!("other-{suffix}@example.com");
    let config = AppConfig {
        auth_enabled: true,
        google_client_id: "test-client.apps.googleusercontent.com".to_string(),
        google_allowed_emails: format!("{primary_email},{other_email}"),
        primary_owner_email: primary_email.clone(),
        jwt_secret: "test-secret-that-is-at-least-32-bytes".to_string(),
        ..AppConfig::default()
    };
    let auth = AuthState::from_config(&config, Some(pool.clone())).expect("auth state");

    bootstrap::run(&pool, &auth).await.expect("bootstrap");
    let primary = auth.primary_actor().expect("primary actor cached");
    assert_eq!(primary.email, primary_email);
    assert!(primary.google_sub.is_none(), "seeded actor must be unbound");
    assert!(!auth.actors.is_empty());

    // A restart reruns the same seed without creating a duplicate.
    bootstrap::run(&pool, &auth)
        .await
        .expect("idempotent bootstrap");
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM actors WHERE lower(email) = lower($1)")
            .bind(&primary_email)
            .fetch_one(&pool)
            .await
            .expect("actor count");
    assert_eq!(count, 1);
    assert_eq!(auth.primary_actor().map(|actor| actor.id), Some(primary.id));

    sqlx::query("DELETE FROM actors WHERE lower(email) = lower($1)")
        .bind(&primary_email)
        .execute(&pool)
        .await
        .expect("cleanup");
}

#[tokio::test]
async fn bootstrap_reassigns_legacy_range_groups() {
    let _guard = LOCK.lock().await;
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let suffix = uuid::Uuid::new_v4();
    let primary_email = format!("range-primary-{suffix}@example.com");
    let config = AppConfig {
        auth_enabled: true,
        google_client_id: "test-client.apps.googleusercontent.com".to_string(),
        google_allowed_emails: primary_email.clone(),
        primary_owner_email: primary_email.clone(),
        jwt_secret: "test-secret-that-is-at-least-32-bytes".to_string(),
        ..AppConfig::default()
    };
    let auth = AuthState::from_config(&config, Some(pool.clone())).expect("auth state");
    bootstrap::run(&pool, &auth)
        .await
        .expect("initial bootstrap");
    let _primary = auth.primary_actor().expect("primary actor");

    let group_id: uuid::Uuid = sqlx::query_scalar(
        "INSERT INTO load_range_groups
             (owner_id, client_group_id, from_date, to_date, concurrency, status, dates_requested)
         VALUES ('dev-user', $1, DATE '2026-01-01', DATE '2026-01-02', 1, 'complete', 2)
         RETURNING id",
    )
    .bind(uuid::Uuid::new_v4())
    .fetch_one(&pool)
    .await
    .expect("legacy group");

    bootstrap::run(&pool, &auth)
        .await
        .expect("second bootstrap");
    let owner: String = sqlx::query_scalar("SELECT owner_id FROM load_range_groups WHERE id = $1")
        .bind(group_id)
        .fetch_one(&pool)
        .await
        .expect("group owner");
    // Parallel bootstrap tests may reassign the shared dev-user rows to another
    // seeded primary; the invariant under test is that this row is no longer
    // owned by the legacy placeholder.
    assert_ne!(owner, "dev-user");

    sqlx::query("DELETE FROM load_range_groups WHERE id = $1")
        .bind(group_id)
        .execute(&pool)
        .await
        .expect("cleanup group");
    sqlx::query("DELETE FROM actors WHERE lower(email) = lower($1)")
        .bind(&primary_email)
        .execute(&pool)
        .await
        .expect("cleanup actor");
}

#[tokio::test]
async fn bootstrap_renames_colliding_legacy_flows_instead_of_failing() {
    use obolargus_core::automation::runtime::persistence;
    use serde_json::json;

    let _guard = LOCK.lock().await;
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let suffix = uuid::Uuid::new_v4();
    let primary_email = format!("collision-primary-{suffix}@example.com");
    let config = AppConfig {
        auth_enabled: true,
        google_client_id: "test-client.apps.googleusercontent.com".to_string(),
        google_allowed_emails: primary_email.clone(),
        primary_owner_email: primary_email.clone(),
        jwt_secret: "test-secret-that-is-at-least-32-bytes".to_string(),
        ..AppConfig::default()
    };
    let auth = AuthState::from_config(&config, Some(pool.clone())).expect("auth state");
    bootstrap::run(&pool, &auth)
        .await
        .expect("initial bootstrap");
    let primary = auth.primary_actor().expect("primary actor");

    let name = format!("Legacy collision {suffix}");
    let document = json!({
        "schema_version": 1,
        "name": name,
        "description": "",
        "tags": [],
        "inputs": [],
        "nodes": [],
        "wires": [],
        "subflows": []
    });
    let primary_flow =
        persistence::create_flow(&pool, &primary.id.to_string(), &name, "", &[], &document)
            .await
            .expect("primary flow");
    let legacy_flow = persistence::create_flow(&pool, "dev-user", &name, "", &[], &document)
        .await
        .expect("legacy flow");

    bootstrap::run(&pool, &auth)
        .await
        .expect("collision bootstrap must not violate the unique name index");

    let (owner, renamed): (String, String) =
        sqlx::query_as("SELECT owner_id, name FROM automation_flows WHERE id = $1")
            .bind(legacy_flow.id)
            .fetch_one(&pool)
            .await
            .expect("legacy flow row");
    assert_eq!(owner, primary.id.to_string());
    assert!(
        renamed.contains("(legacy "),
        "colliding legacy flow should be renamed, got {renamed}"
    );

    for flow_id in [primary_flow.id, legacy_flow.id] {
        sqlx::query("DELETE FROM automation_flows WHERE id = $1")
            .bind(flow_id)
            .execute(&pool)
            .await
            .expect("cleanup flow");
    }
    sqlx::query("DELETE FROM actors WHERE lower(email) = lower($1)")
        .bind(&primary_email)
        .execute(&pool)
        .await
        .expect("cleanup actor");
}

#[tokio::test]
async fn bootstrap_reassigns_legacy_imports() {
    let _guard = LOCK.lock().await;
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let suffix = uuid::Uuid::new_v4();
    let primary_email = format!("import-primary-{suffix}@example.com");
    let config = AppConfig {
        auth_enabled: true,
        google_client_id: "test-client.apps.googleusercontent.com".to_string(),
        google_allowed_emails: primary_email.clone(),
        primary_owner_email: primary_email.clone(),
        jwt_secret: "test-secret-that-is-at-least-32-bytes".to_string(),
        ..AppConfig::default()
    };
    let auth = AuthState::from_config(&config, Some(pool.clone())).expect("auth state");
    bootstrap::run(&pool, &auth)
        .await
        .expect("initial bootstrap");

    let session_id = uuid::Uuid::new_v4();
    let file_id = uuid::Uuid::new_v4();
    let record_id = uuid::Uuid::new_v4();
    sqlx::query(
        "INSERT INTO import_sessions (id, owner_id, kind, status, phase)
         VALUES ($1, 'dev-user', 'upload', 'review', 'review')",
    )
    .bind(session_id)
    .execute(&pool)
    .await
    .expect("legacy import session");
    sqlx::query(
        "INSERT INTO import_files
             (id, session_id, owner_id, original_filename, display_filename, sha256,
              size_bytes, detected_mime_type, validated_mime_type, storage_key, status)
         VALUES ($1, $2, 'dev-user', 'legacy.csv', 'legacy.csv', $3, 1,
                 'text/csv', 'text/csv', $4, 'parsed')",
    )
    .bind(file_id)
    .bind(session_id)
    .bind(format!("sha-{suffix}"))
    .bind(format!("sha256:sha-{suffix}"))
    .execute(&pool)
    .await
    .expect("legacy import file");
    sqlx::query(
        "INSERT INTO import_records
             (id, session_id, owner_id, record_type, natural_key, adapter_id,
              adapter_version, payload, status)
         VALUES ($1, $2, 'dev-user', 'transaction', $3, 'schwab', '1', '{}', 'staged')",
    )
    .bind(record_id)
    .bind(session_id)
    .bind(format!("legacy-{suffix}"))
    .execute(&pool)
    .await
    .expect("legacy import record");

    bootstrap::run(&pool, &auth)
        .await
        .expect("second bootstrap");
    for table in ["import_sessions", "import_files", "import_records"] {
        let query = if table == "import_sessions" {
            "SELECT owner_id FROM import_sessions WHERE id = $1"
        } else {
            "SELECT owner_id FROM import_files WHERE session_id = $1"
        };
        let query = if table == "import_records" {
            "SELECT owner_id FROM import_records WHERE session_id = $1"
        } else {
            query
        };
        let owner: String = sqlx::query_scalar(query)
            .bind(session_id)
            .fetch_one(&pool)
            .await
            .expect("import owner");
        assert_ne!(owner, "dev-user", "{table} must be reassigned");
    }

    sqlx::query("DELETE FROM import_records WHERE id = $1")
        .bind(record_id)
        .execute(&pool)
        .await
        .expect("cleanup record");
    sqlx::query("DELETE FROM import_files WHERE id = $1")
        .bind(file_id)
        .execute(&pool)
        .await
        .expect("cleanup file");
    sqlx::query("DELETE FROM import_sessions WHERE id = $1")
        .bind(session_id)
        .execute(&pool)
        .await
        .expect("cleanup session");
    sqlx::query("DELETE FROM actors WHERE lower(email) = lower($1)")
        .bind(&primary_email)
        .execute(&pool)
        .await
        .expect("cleanup actor");
}

#[tokio::test]
async fn bootstrap_reassigns_legacy_bx_staging() {
    let _guard = LOCK.lock().await;
    let Some(pool) = migrated_pool().await else {
        return;
    };
    let suffix = uuid::Uuid::new_v4();
    let primary_email = format!("bx-primary-{suffix}@example.com");
    let config = AppConfig {
        auth_enabled: true,
        google_client_id: "test-client.apps.googleusercontent.com".to_string(),
        google_allowed_emails: primary_email.clone(),
        primary_owner_email: primary_email.clone(),
        jwt_secret: "test-secret-that-is-at-least-32-bytes".to_string(),
        ..AppConfig::default()
    };
    let auth = AuthState::from_config(&config, Some(pool.clone())).expect("auth state");
    bootstrap::run(&pool, &auth)
        .await
        .expect("initial bootstrap");
    let primary = auth.primary_actor().expect("primary actor").id.to_string();

    let run_id = uuid::Uuid::new_v4();
    let dataset_id = uuid::Uuid::new_v4();
    sqlx::query(
        "INSERT INTO bx_import_runs
             (id, owner_id, kind, status, phase, inputs, corpus_root, started_at)
         VALUES ($1, 'dev-user', 'extract', 'complete', 'report', '{}'::jsonb, 'BX Wealth', NOW())",
    )
    .bind(run_id)
    .execute(&pool)
    .await
    .expect("legacy bx run");
    sqlx::query(
        "INSERT INTO bx_staged_datasets
             (id, owner_id, import_run_id, version, status, corpus_fingerprint,
              manifest_key, record_counts, totals)
         VALUES ($1, $2, $3, 1, 'draft', $4, $5, '{}'::jsonb, '{}'::jsonb)",
    )
    .bind(dataset_id)
    .bind("bx-wealth-primary")
    .bind(run_id)
    .bind(format!("sha256:{suffix}"))
    .bind(format!("manifest:{suffix}"))
    .execute(&pool)
    .await
    .expect("legacy bx dataset");

    bootstrap::run(&pool, &auth)
        .await
        .expect("second bootstrap");
    let run_owner: String = sqlx::query_scalar("SELECT owner_id FROM bx_import_runs WHERE id = $1")
        .bind(run_id)
        .fetch_one(&pool)
        .await
        .expect("run owner");
    let dataset_owner: String =
        sqlx::query_scalar("SELECT owner_id FROM bx_staged_datasets WHERE id = $1")
            .bind(dataset_id)
            .fetch_one(&pool)
            .await
            .expect("dataset owner");
    assert_eq!(run_owner, primary);
    assert_eq!(dataset_owner, primary);

    sqlx::query("DELETE FROM bx_staged_datasets WHERE id = $1")
        .bind(dataset_id)
        .execute(&pool)
        .await
        .expect("cleanup dataset");
    sqlx::query("DELETE FROM bx_import_runs WHERE id = $1")
        .bind(run_id)
        .execute(&pool)
        .await
        .expect("cleanup run");
    sqlx::query("DELETE FROM actors WHERE lower(email) = lower($1)")
        .bind(&primary_email)
        .execute(&pool)
        .await
        .expect("cleanup actor");
}
