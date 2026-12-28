//! Shared Charles Schwab wiremock/token-store test helpers.
//!
//! Implements T003 of `specs/049-charles-schwab-data-source/tasks.md`.

#![allow(dead_code)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use obolargus_core::market_data::config::DataSourceConfig;
use obolargus_server::market_data_provider::schwab::SchwabProvider;
use obolargus_server::market_data_provider::schwab_oauth::{SchwabEndpoints, SchwabOAuthConfig};
use uuid::Uuid;

/// Creates an isolated temp token-store file path.
pub fn temp_token_path(label: &str) -> PathBuf {
    std::env::temp_dir()
        .join(format!("obo-schwab-test-{label}-{}", Uuid::new_v4()))
        .join("token.json")
}

/// Writes a connected v1 token file with future expiries.
pub fn seed_connected_token(path: &PathBuf, access: &str, refresh: &str) {
    seed_token_with_expiry(
        path,
        access,
        refresh,
        Utc::now() + ChronoDuration::minutes(30),
        Utc::now() + ChronoDuration::days(7),
    );
}

/// Writes a connected token file with explicit expiries.
pub fn seed_token_with_expiry(
    path: &PathBuf,
    access: &str,
    refresh: &str,
    access_expires_at: DateTime<Utc>,
    refresh_expires_at: DateTime<Utc>,
) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
        let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
    }
    let body = serde_json::json!({
        "version": 1,
        "provider": "charles_schwab",
        "state": "connected",
        "access_token": access,
        "refresh_token": refresh,
        "token_type": "Bearer",
        "scope": "api",
        "connected_at": Utc::now(),
        "access_expires_at": access_expires_at,
        "refresh_expires_at": refresh_expires_at,
        "updated_at": Utc::now(),
        "message": null
    });
    fs::write(path, serde_json::to_vec_pretty(&body).unwrap()).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

/// OAuth config pointed at a mock server base URL.
pub fn oauth_config(base_url: &str, token_path: PathBuf) -> SchwabOAuthConfig {
    SchwabOAuthConfig::from_values(
        "test-client".to_string(),
        "test-secret".to_string(),
        "https://liorplayground.mooo.com".to_string(),
        token_path,
    )
    .expect("oauth config")
    .with_timeout(Duration::from_secs(5))
    .with_endpoints(SchwabEndpoints {
        authorize_url: format!("{base_url}/oauth/authorize"),
        token_url: format!("{base_url}/oauth/token"),
        market_data_base_url: format!("{base_url}/marketdata/v1"),
        trader_base_url: format!("{base_url}/trader/v1"),
    })
}

/// Default source config for provider tests.
pub fn source_config() -> DataSourceConfig {
    DataSourceConfig::default_charles_schwab()
}

/// Builds a connected provider against a mock server.
pub fn connected_provider(base_url: &str, token_path: PathBuf) -> SchwabProvider {
    seed_connected_token(&token_path, "access-token", "refresh-token");
    let oauth = oauth_config(base_url, token_path);
    SchwabProvider::build_with_oauth(&source_config(), oauth).expect("provider")
}

/// Builds a provider with no stored token.
pub fn unconnected_provider(base_url: &str, token_path: PathBuf) -> SchwabProvider {
    let _ = fs::remove_file(&token_path);
    let oauth = oauth_config(base_url, token_path);
    SchwabProvider::build_with_oauth(&source_config(), oauth).expect("provider")
}

/// Milliseconds for a UTC datetime.
pub fn epoch_ms(at: DateTime<Utc>) -> i64 {
    at.timestamp_millis()
}
