//! Command-line entry points for the standalone MCP service and supervisor.

use std::process::Command;

use obolargus_server::mcp::config::TEST_LOCAL_TOKEN;

fn mcp_command() -> Command {
    Command::new(env!("CARGO_BIN_EXE_obolargus-mcp"))
}

#[test]
fn print_version_reports_package_version_and_build_id() {
    let output = mcp_command()
        .arg("--print-version")
        .output()
        .expect("run --print-version");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains(env!("CARGO_PKG_VERSION")), "{stdout}");
}

#[test]
fn check_config_rejects_missing_local_token_and_accepts_valid_env() {
    let rejected = mcp_command()
        .arg("--check-config")
        .env("AUTH_ENABLED", "true")
        .env("JWT_SECRET", "test-jwt-secret-that-is-at-least-32-bytes")
        .env("GOOGLE_CLIENT_ID", "test-client")
        .env("PRIMARY_OWNER_EMAIL", "alice@example.com")
        .env("DATABASE_URL", "postgres://localhost/obolargus")
        .env("MCP_LOCAL_TOKEN", "too-short")
        .env("MCP_LOCAL_ACTOR_EMAIL", "alice@example.com")
        .env("MCP_HOST", "127.0.0.1")
        .output()
        .expect("run --check-config");
    assert!(!rejected.status.success());
    let stderr = String::from_utf8_lossy(&rejected.stderr);
    assert!(stderr.contains("MCP_LOCAL_TOKEN"), "{stderr}");

    let accepted = mcp_command()
        .arg("--check-config")
        .env("AUTH_ENABLED", "true")
        .env("JWT_SECRET", "test-jwt-secret-that-is-at-least-32-bytes")
        .env("GOOGLE_CLIENT_ID", "test-client")
        .env("PRIMARY_OWNER_EMAIL", "alice@example.com")
        .env("DATABASE_URL", "postgres://localhost/obolargus")
        .env("MCP_LOCAL_TOKEN", TEST_LOCAL_TOKEN)
        .env("MCP_LOCAL_ACTOR_EMAIL", "alice@example.com")
        .env("MCP_HOST", "127.0.0.1")
        .env("MCP_PORT", "8090")
        .output()
        .expect("run --check-config");
    assert!(
        accepted.status.success(),
        "{}",
        String::from_utf8_lossy(&accepted.stderr)
    );
    let stdout = String::from_utf8_lossy(&accepted.stdout);
    assert!(stdout.contains("configuration ok"), "{stdout}");
    assert!(stdout.contains("alice@example.com"), "{stdout}");
}
