//! Charles Schwab provider daily-bar mapping tests.
//!
//! Implements T012 of `specs/049-charles-schwab-data-source/tasks.md`.

#[path = "support/schwab.rs"]
mod schwab_support;

use chrono::{Duration as ChronoDuration, Utc};
use obolargus_core::market_data::error::MarketDataProviderError;
use obolargus_core::market_data::provider::MarketDataProvider;
use obolargus_core::market_data::types::{
    HistoricalRangeRequest, LatestBarRequest, TypedIdentifier,
};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use schwab_support::{connected_provider, temp_token_path, unconnected_provider};

#[tokio::test]
async fn latest_and_historical_map_exact_bars_and_filter_future() {
    let server = MockServer::start().await;
    let today = Utc::now();
    let candle_ms = (today - ChronoDuration::hours(1)).timestamp_millis();
    let future_ms = (today + ChronoDuration::days(2)).timestamp_millis();
    let body = format!(
        r#"{{"candles":[{{"open":100.00,"high":102.50,"low":99.10,"close":123.4567890123456789,"volume":1234,"datetime":{candle_ms}}},{{"open":200.00,"high":210.00,"low":199.00,"close":205.00,"volume":10,"datetime":{future_ms}}}]}}"#
    );
    Mock::given(method("GET"))
        .and(path("/marketdata/v1/pricehistory"))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(&server)
        .await;
    let path = temp_token_path("provider");
    let provider = connected_provider(&server.uri(), path);
    assert_eq!(provider.source_id(), "charles_schwab");

    let latest = provider
        .get_latest_bar(LatestBarRequest::now(TypedIdentifier::new(
            "TICKER", "aapl",
        )))
        .await
        .expect("latest");
    assert_eq!(latest.bar.close.to_string(), "123.4567890123456789");
    assert_eq!(latest.bar.adjclose, latest.bar.close);
    assert_eq!(latest.bar.volume, 1234);
    assert_eq!(latest.source_id, "charles_schwab");
    assert!(latest.bar.as_of_date <= Utc::now().date_naive());

    let from = Utc::now().date_naive() - ChronoDuration::days(2);
    let to = Utc::now().date_naive();
    let history = provider
        .get_historical_range(HistoricalRangeRequest {
            identifier: TypedIdentifier::new("TICKER", "AAPL"),
            from,
            to,
        })
        .await
        .expect("history");
    assert_eq!(history.bars.len(), 1);
    assert!(history.bars[0].as_of_date <= to);
    assert_eq!(history.bars.len(), 1);
}

#[tokio::test]
async fn empty_history_is_success_and_malformed_candle_is_error() {
    let server = MockServer::start().await;
    let token_path = temp_token_path("provider-empty");
    let provider = connected_provider(&server.uri(), token_path);
    Mock::given(method("GET"))
        .and(path("/marketdata/v1/pricehistory"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"candles": []})))
        .mount(&server)
        .await;
    let from = Utc::now().date_naive() - ChronoDuration::days(3);
    let to = Utc::now().date_naive();
    let history = provider
        .get_historical_range(HistoricalRangeRequest {
            identifier: TypedIdentifier::new("TICKER", "NONE"),
            from,
            to,
        })
        .await
        .expect("empty");
    assert!(history.bars.is_empty());

    let server2 = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/marketdata/v1/pricehistory"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "candles": [{"open": 1.0, "high": 2.0, "low": 1.0, "close": 2.0}]
        })))
        .mount(&server2)
        .await;
    let provider2 = connected_provider(&server2.uri(), temp_token_path("provider-bad"));
    let err = provider2
        .get_historical_range(HistoricalRangeRequest {
            identifier: TypedIdentifier::new("TICKER", "BAD"),
            from,
            to,
        })
        .await
        .expect_err("malformed");
    assert!(matches!(err, MarketDataProviderError::Infrastructure(_)));
}

#[tokio::test]
async fn unconnected_provider_never_contacts_upstream() {
    let server = MockServer::start().await;
    let path = temp_token_path("provider-unconnected");
    let provider = unconnected_provider(&server.uri(), path);
    let status = provider.connection_status().expect("oauth status");
    assert_eq!(
        status.state,
        obolargus_core::market_data::provider::SourceConnectionState::NotConnected
    );
    let err = provider
        .get_latest_bar(LatestBarRequest::now(TypedIdentifier::new(
            "TICKER", "AAPL",
        )))
        .await
        .expect_err("unauthorized");
    assert!(matches!(err, MarketDataProviderError::Unauthorized(_)));
    let requests = server.received_requests().await.expect("requests");
    assert!(requests.is_empty());
}
