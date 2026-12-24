//! End-to-end auto-registration/skip/failover tests for Charles Schwab.
//!
//! Implements T018 of `specs/049-charles-schwab-data-source/tasks.md`.

#[path = "support/schwab.rs"]
mod schwab_support;

use std::sync::Arc;

use obolargus_core::market_data::error::MarketDataProviderError;
use obolargus_core::market_data::provider::{MarketDataProvider, SourceConnectionState};
use obolargus_core::market_data::registry::DataSourceRegistry;
use obolargus_core::market_data::types::{
    HistoricalRange, HistoricalRangeRequest, LatestBar, LatestBarRequest, PriceBar,
    TickerLookupRequest, TickerLookupResult, TypedIdentifier,
};
use obolargus_server::config::AppConfig;
use rust_decimal::Decimal;
use wiremock::MockServer;

use schwab_support::{oauth_config, temp_token_path};

struct ReadyFallback;

#[async_trait::async_trait]
impl MarketDataProvider for ReadyFallback {
    fn source_id(&self) -> &str {
        "yahoo_finance"
    }
    fn display_name(&self) -> &str {
        "Yahoo Finance"
    }
    fn supported_schemes(&self) -> &[String] {
        static SCHEMES: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
        SCHEMES.get_or_init(|| vec!["TICKER".to_string(), "TICKER:*".to_string()])
    }
    fn enabled(&self) -> bool {
        true
    }
    fn priority(&self) -> i32 {
        10
    }
    async fn get_latest_bar(
        &self,
        _request: LatestBarRequest,
    ) -> Result<LatestBar, MarketDataProviderError> {
        Ok(LatestBar {
            bar: PriceBar {
                as_of_date: chrono::NaiveDate::from_ymd_opt(2026, 12, 23).unwrap(),
                open: Decimal::ONE,
                high: Decimal::ONE,
                low: Decimal::ONE,
                close: Decimal::ONE,
                adjclose: Decimal::ONE,
                volume: 1,
            },
            knowledge_date: chrono::NaiveDate::from_ymd_opt(2026, 12, 23).unwrap(),
            source_id: "yahoo_finance".to_string(),
        })
    }
    async fn get_historical_range(
        &self,
        request: HistoricalRangeRequest,
    ) -> Result<HistoricalRange, MarketDataProviderError> {
        Ok(HistoricalRange {
            bars: vec![PriceBar {
                as_of_date: request.from,
                open: Decimal::ONE,
                high: Decimal::ONE,
                low: Decimal::ONE,
                close: Decimal::ONE,
                adjclose: Decimal::ONE,
                volume: 1,
            }],
            knowledge_date: request.to,
            source_id: "yahoo_finance".to_string(),
        })
    }
    async fn lookup_ticker(
        &self,
        _request: TickerLookupRequest,
    ) -> Result<TickerLookupResult, MarketDataProviderError> {
        Ok(TickerLookupResult {
            hits: Vec::new(),
            source_id: "yahoo_finance".to_string(),
        })
    }
}

fn schwab_provider(
    server: &MockServer,
    token_path: std::path::PathBuf,
) -> Arc<dyn MarketDataProvider + Send + Sync> {
    let config = obolargus_server::market_data_provider::schwab::SchwabProvider::build_with_oauth(
        &obolargus_core::market_data::config::DataSourceConfig::default_charles_schwab(),
        oauth_config(&server.uri(), token_path),
    )
    .expect("provider");
    Arc::new(config)
}

#[tokio::test]
async fn auto_source_priority_and_explicit_override() {
    let mut app = AppConfig {
        charles_schwab_client_id: "client".into(),
        charles_schwab_client_secret: "secret".into(),
        ..AppConfig::default()
    };
    let market = app.market_data_config().expect("market config");
    let schwab = market
        .sources
        .iter()
        .find(|s| s.provider_type == "charles_schwab")
        .expect("auto source");
    assert_eq!(schwab.priority, 5);
    let yahoo = market
        .sources
        .iter()
        .find(|s| s.provider_type == "yahoo_finance")
        .expect("yahoo");
    assert!(schwab.priority < yahoo.priority);
    assert!(market.validate().is_ok());

    // Explicit entry wins and no duplicate is added.
    app.market_data_sources = r#"[{"source_id":"custom_schwab","display_name":"Custom","provider_type":"charles_schwab","enabled":false,"priority":42,"supported_schemes":["TICKER"]}]"#.into();
    let explicit = app.market_data_config().expect("explicit");
    let entries: Vec<_> = explicit
        .sources
        .iter()
        .filter(|s| s.provider_type == "charles_schwab")
        .collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].source_id, "custom_schwab");
    assert_eq!(entries[0].priority, 42);
    assert!(!entries[0].enabled);

    // Absent credentials leave only Yahoo.
    let plain = AppConfig::default();
    let market = plain.market_data_config().expect("plain");
    assert_eq!(market.sources.len(), 1);

    // Partial credentials fail safe.
    let partial = AppConfig {
        charles_schwab_client_secret: "secret-only".into(),
        ..AppConfig::default()
    };
    let err = partial.market_data_config().expect_err("partial");
    assert!(err.to_string().contains("CHARLES_SCHWAB_CLIENT_ID"));
    assert!(!err.to_string().contains("secret-only"));
}

#[tokio::test]
async fn unconnected_schwab_is_skipped_on_auto_walk_but_explicit_returns_unauthorized() {
    let server = MockServer::start().await;
    let token_path = temp_token_path("auto-skip");
    let _ = std::fs::remove_file(&token_path);
    let schwab = schwab_provider(&server, token_path);
    let registry =
        DataSourceRegistry::new(vec![schwab, Arc::new(ReadyFallback)]).expect("registry");
    let request = LatestBarRequest::now(TypedIdentifier::new("TICKER", "AAPL"));
    let outcome = registry.walk_latest_bar(request).await;
    assert!(outcome.bar.is_some());
    assert_eq!(outcome.bar.as_ref().unwrap().source_id, "yahoo_finance");
    assert_eq!(outcome.skipped.len(), 1);
    assert_eq!(outcome.skipped[0].source_id, "charles_schwab");
    assert_eq!(
        outcome.skipped[0].state,
        SourceConnectionState::NotConnected
    );

    // Explicit selection of the unconnected Schwab source returns Unauthorized.
    let history_request = HistoricalRangeRequest {
        identifier: TypedIdentifier::new("TICKER", "AAPL"),
        from: chrono::NaiveDate::from_ymd_opt(2026, 12, 1).unwrap(),
        to: chrono::NaiveDate::from_ymd_opt(2026, 12, 2).unwrap(),
    };
    let explicit = registry
        .walk_historical_range(history_request, Some("charles_schwab"))
        .await;
    assert!(explicit.range.is_none());
    assert!(matches!(
        explicit.error,
        Some(MarketDataProviderError::Unauthorized(_))
    ));
    assert!(
        server
            .received_requests()
            .await
            .expect("requests")
            .is_empty()
    );
}

#[tokio::test]
async fn catalog_exposes_safe_connection_status() {
    let server = MockServer::start().await;
    let token_path = temp_token_path("catalog");
    let schwab = schwab_provider(&server, token_path);
    let registry = DataSourceRegistry::new(vec![schwab]).expect("registry");
    let catalog = registry.catalog(None);
    assert_eq!(catalog.len(), 1);
    let status = catalog[0].connection.as_ref().expect("connection");
    assert_eq!(status.state, SourceConnectionState::NotConnected);
    assert!(status.message.is_some());
    assert!(catalog[0].selectable_for_domain);
    let descriptor = &registry.enumerate_sources()[0];
    assert!(descriptor.connection.is_some());
}
