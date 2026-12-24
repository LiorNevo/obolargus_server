//! Durable audit integration tests for MCP tool invocations.

#[path = "mcp_support/mod.rs"]
mod common;

use std::str::FromStr;

use serde_json::json;
use sqlx::postgres::PgConnectOptions;
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

use common::mcp::{McpSession, auth_fixture, is_tool_error, test_pool};

async fn fault_pool(schema: &str) -> Option<PgPool> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let options = PgConnectOptions::from_str(&url)
        .ok()?
        .options([("search_path", &format!("{schema}, public"))]);
    PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options)
        .await
        .ok()
}

#[tokio::test]
async fn initialize_and_list_are_not_audited_but_calls_are() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool.clone()));
    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;
    let _ = session.list_tools().await;

    let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM mcp_tool_invocations")
        .fetch_one(&pool)
        .await
        .expect("count before");
    assert_eq!(before, 0, "initialize/tools/list must not be audited");

    let _ = session
        .call_tool_data("data_dictionary_schema_get", json!({}))
        .await;
    let failed = session
        .call_tool("asset_get", json!({ "asset_id": Uuid::new_v4() }))
        .await;
    assert!(is_tool_error(&failed, "not_found"));

    let rows: Vec<(String, String, String, String, Option<i64>)> = sqlx::query_as(
        "SELECT actor_id, owner_id, tool_name, outcome, duration_ms
         FROM mcp_tool_invocations ORDER BY invoked_at ASC, id ASC",
    )
    .fetch_all(&pool)
    .await
    .expect("audit rows");
    assert_eq!(rows.len(), 2);
    let alice = fixture.alice_id.to_string();
    assert_eq!(rows[0].0, alice);
    assert_eq!(rows[0].1, alice);
    assert_eq!(rows[0].2, "data_dictionary_schema_get");
    assert_eq!(rows[0].3, "success");
    assert!(rows[0].4.is_some_and(|duration| duration >= 0));
    assert_eq!(rows[1].2, "asset_get");
    assert_eq!(rows[1].3, "error");
    assert!(rows[1].4.is_some());

    let error_code: Option<String> = sqlx::query_scalar(
        "SELECT error_code FROM mcp_tool_invocations WHERE tool_name = 'asset_get'",
    )
    .fetch_one(&pool)
    .await
    .expect("error code");
    assert_eq!(error_code.as_deref(), Some("not_found"));
}

#[tokio::test]
async fn unknown_tool_failure_is_audited_without_payloads() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let fixture = auth_fixture(Some(pool.clone()));
    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;
    let result = session
        .call_tool("no_such_tool", json!({ "secret": "x" }))
        .await;
    assert!(is_tool_error(&result, "unknown_tool"));

    let columns: Vec<String> = sqlx::query_scalar(
        "SELECT column_name::text FROM information_schema.columns
         WHERE table_name = 'mcp_tool_invocations' ORDER BY ordinal_position",
    )
    .fetch_all(&pool)
    .await
    .expect("columns");
    assert_eq!(
        columns,
        vec![
            "id",
            "actor_id",
            "owner_id",
            "tool_name",
            "outcome",
            "error_code",
            "duration_ms",
            "invoked_at",
            "completed_at",
        ]
    );
    let row = sqlx::query_as::<_, (String, String, Option<String>)>(
        "SELECT tool_name, outcome, error_code FROM mcp_tool_invocations",
    )
    .fetch_one(&pool)
    .await
    .expect("row");
    assert_eq!(
        row,
        (
            "no_such_tool".to_string(),
            "error".to_string(),
            Some("unknown_tool".to_string())
        )
    );
    assert!(!format!("{row:?}").contains(&fixture.alice_token));
    assert!(!format!("{row:?}").contains(common::auth::ALICE));
}

#[tokio::test]
async fn audit_insert_failure_prevents_execution() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let schema = format!("mcp_audit_fault_{}", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&pool)
        .await
        .expect("create schema");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {schema}.mcp_tool_invocations (id UUID)"
    )))
    .execute(&pool)
    .await
    .expect("create fault table");
    let Some(broken_pool) = fault_pool(&schema).await else {
        return;
    };
    let fixture = auth_fixture(Some(broken_pool));
    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;
    let result = session
        .call_tool("data_dictionary_schema_get", json!({}))
        .await;
    assert!(
        is_tool_error(&result, "audit_unavailable"),
        "audit failure must prevent execution: {result}"
    );
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&pool)
        .await;
}

#[tokio::test]
async fn started_row_is_retained_when_completion_update_fails() {
    let Some((pool, _guard)) = test_pool().await else {
        return;
    };
    let schema = format!("mcp_audit_update_fault_{}", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&pool)
        .await
        .expect("create schema");
    for statement in [
        format!(
            "CREATE TABLE {schema}.mcp_tool_invocations (
                id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                actor_id TEXT NOT NULL,
                owner_id TEXT NOT NULL,
                tool_name TEXT NOT NULL,
                outcome TEXT NOT NULL DEFAULT 'started',
                error_code TEXT NULL,
                duration_ms BIGINT NULL,
                invoked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                completed_at TIMESTAMPTZ NULL
            )"
        ),
        format!(
            "CREATE FUNCTION {schema}.reject_audit_update() RETURNS trigger AS $$
             BEGIN RAISE EXCEPTION 'audit update denied'; END;
             $$ LANGUAGE plpgsql"
        ),
        format!(
            "CREATE TRIGGER reject_audit_update BEFORE UPDATE ON {schema}.mcp_tool_invocations
             FOR EACH ROW EXECUTE FUNCTION {schema}.reject_audit_update()"
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&pool)
            .await
            .expect("fault setup");
    }
    let Some(fault_pool) = fault_pool(&schema).await else {
        return;
    };
    let fixture = auth_fixture(Some(fault_pool));
    let mut session = McpSession::new(fixture.state.clone(), Some(&fixture.alice_token));
    session.initialize().await;
    let result = session
        .call_tool_data("data_dictionary_schema_get", json!({}))
        .await;
    assert!(result.is_object());

    let outcome = sqlx::query_as::<_, (String, Option<i64>)>(sqlx::AssertSqlSafe(format!(
        "SELECT outcome, duration_ms FROM {schema}.mcp_tool_invocations"
    )))
    .fetch_one(&pool)
    .await
    .expect("started row");
    assert_eq!(outcome, ("started".to_string(), None));

    let _ = sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&pool)
        .await;
}
