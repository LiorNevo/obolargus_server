//! Charles Schwab error mapping, retry/rate-limit, and redaction tests.
//!
//! Implements T034 of `specs/049-charles-schwab-data-source/tasks.md`.

#[path = "support/schwab.rs"]
mod schwab_support;

use obolargus_core::market_data::error::MarketDataProviderError;
use obolargus_core::market_data::provider::MarketDataProvider;
use obolargus_core::market_data::types::{
    HistoricalRangeRequest, LatestBarRequest, TypedIdentifier,
};
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use schwab_support::{connected_provider, temp_token_path};

fn history_request() -> HistoricalRangeRequest {
    HistoricalRangeRequest {
        identifier: TypedIdentifier::new("TICKER", "AAPL"),
        from: chrono::NaiveDate::from_ymd_opt(2026, 12, 1).unwrap(),
        to: chrono::NaiveDate::from_ymd_opt(2026, 12, 2).unwrap(),
    }
}

#[tokio::test]
async fn maps_http_errors_to_typed_outcomes_and_honors_retry_after() {
    let cases = [
        (400u16, "invalid"),
        (404u16, "not_found"),
        (500u16, "transient"),
        (429u16, "rate_limited"),
    ];
    for (status, expected) in cases {
        let server = MockServer::start().await;
        let mut template = ResponseTemplate::new(status);
        if status == 429 {
            template = template.insert_header("retry-after", "0");
        }
        Mock::given(method("GET"))
            .and(path("/marketdata/v1/pricehistory"))
            .respond_with(template)
            .mount(&server)
            .await;
        let provider = connected_provider(&server.uri(), temp_token_path(expected));
        let err = provider
            .get_historical_range(history_request())
            .await
            .expect_err("upstream error");
        match (expected, &err) {
            ("invalid", MarketDataProviderError::InvalidInput(_)) => {}
            ("not_found", MarketDataProviderError::NotFound(_)) => {}
            ("transient", MarketDataProviderError::Transient(_)) => {}
            ("rate_limited", MarketDataProviderError::RateLimited { .. }) => {}
            other => panic!("unexpected mapping {other:?} for {status}: {err:?}"),
        }
        let rendered = format!("{err:?} {err}");
        assert!(!rendered.contains("access-token"));
        assert!(!rendered.contains("refresh-token"));
        assert!(!rendered.contains("test-secret"));
    }
}

#[tokio::test]
async fn malformed_json_and_unknown_status_map_safely() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/marketdata/v1/pricehistory"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not-json"))
        .mount(&server)
        .await;
    let provider = connected_provider(&server.uri(), temp_token_path("malformed"));
    let err = provider
        .get_historical_range(history_request())
        .await
        .expect_err("malformed");
    assert!(matches!(err, MarketDataProviderError::Infrastructure(_)));
    assert!(!format!("{err:?}").contains("access-token"));
}

#[tokio::test]
async fn future_dated_latest_bar_is_not_returned() {
    let server = MockServer::start().await;
    let future = (chrono::Utc::now() + chrono::Duration::days(3)).timestamp_millis();
    let body = format!(
        r#"{{"candles":[{{"open":1,"high":2,"low":1,"close":2,"volume":1,"datetime":{future}}}]}}"#
    );
    Mock::given(method("GET"))
        .and(path("/marketdata/v1/pricehistory"))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(&server)
        .await;
    let provider = connected_provider(&server.uri(), temp_token_path("future"));
    let err = provider
        .get_latest_bar(LatestBarRequest::now(TypedIdentifier::new(
            "TICKER", "AAPL",
        )))
        .await
        .expect_err("future only");
    assert!(matches!(err, MarketDataProviderError::NotFound(_)));
}

#[tokio::test]
async fn forbidden_and_unknown_statuses_and_refresh_reconnect_paths() {
    for (status, expect_unauthorized) in [(403u16, true), (418u16, false)] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/marketdata/v1/pricehistory"))
            .respond_with(ResponseTemplate::new(status))
            .mount(&server)
            .await;
        let provider = connected_provider(&server.uri(), temp_token_path("edge-status"));
        let err = provider
            .get_historical_range(history_request())
            .await
            .expect_err("upstream status");
        if expect_unauthorized {
            assert!(
                matches!(err, MarketDataProviderError::Unauthorized(_)),
                "{err:?}"
            );
        } else {
            assert!(
                matches!(err, MarketDataProviderError::Infrastructure(_)),
                "{err:?}"
            );
        }
    }

    // A 401 on the resource refreshes once, retries, and marks reconnect
    // required when the refreshed token is rejected as well.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "second-access",
            "refresh_token": "second-refresh",
            "token_type": "Bearer",
            "expires_in": 1800
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/marketdata/v1/pricehistory"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    let provider = connected_provider(&server.uri(), temp_token_path("refresh-401"));
    let err = provider
        .get_historical_range(history_request())
        .await
        .expect_err("still unauthorized");
    assert!(
        matches!(err, MarketDataProviderError::Unauthorized(_)),
        "{err:?}"
    );
    assert_eq!(
        provider.oauth_service().status().state,
        obolargus_core::market_data::provider::SourceConnectionState::ReconnectRequired
    );

    // Malformed lookup JSON is an infrastructure error.
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/marketdata/v1/instruments"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not-json"))
        .mount(&server)
        .await;
    let provider = connected_provider(&server.uri(), temp_token_path("bad-lookup"));
    let err = provider
        .lookup_ticker(obolargus_core::market_data::types::TickerLookupRequest {
            query: "AAPL".into(),
        })
        .await
        .expect_err("malformed lookup");
    assert!(
        matches!(err, MarketDataProviderError::Infrastructure(_)),
        "{err:?}"
    );
}

#[tokio::test]
async fn unreachable_market_data_endpoint_retries_then_reports_transient() {
    let mut config = schwab_support::source_config();
    config.retry.max_retries = 1;
    config.retry.backoff_base_ms = 1;
    config.retry.backoff_max_ms = 2;
    let token_path = temp_token_path("unreachable");
    schwab_support::seed_connected_token(&token_path, "access", "refresh");
    let oauth = schwab_support::oauth_config("http://127.0.0.1:1", token_path);
    let provider =
        obolargus_server::market_data_provider::schwab::SchwabProvider::build_with_oauth(
            &config, oauth,
        )
        .expect("provider");
    let err = provider
        .get_historical_range(history_request())
        .await
        .expect_err("unreachable");
    assert!(
        matches!(err, MarketDataProviderError::Transient(_)),
        "{err:?}"
    );
}
