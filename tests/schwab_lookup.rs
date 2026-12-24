//! Charles Schwab ticker lookup mapping tests.
//!
//! Implements T019 of `specs/049-charles-schwab-data-source/tasks.md`.

#[path = "support/schwab.rs"]
mod schwab_support;

use obolargus_core::market_data::error::MarketDataProviderError;
use obolargus_core::market_data::provider::MarketDataProvider;
use obolargus_core::market_data::types::TickerLookupRequest;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use schwab_support::{connected_provider, temp_token_path, unconnected_provider};

#[tokio::test]
async fn lookup_maps_instruments_in_upstream_order() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/marketdata/v1/instruments"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "instruments": [
                {
                    "symbol": "AAPL",
                    "description": "Apple Inc",
                    "assetType": "EQUITY",
                    "exchange": "NASDAQ",
                    "currency": "USD",
                    "cusip": "037833100"
                },
                {
                    "symbol": "AAPL.MX",
                    "description": "Apple Mexico",
                    "assetType": "EQUITY",
                    "exchange": "MEX"
                }
            ]
        })))
        .mount(&server)
        .await;
    let provider = connected_provider(&server.uri(), temp_token_path("lookup"));
    let result = provider
        .lookup_ticker(TickerLookupRequest {
            query: "aapl".to_string(),
        })
        .await
        .expect("lookup");
    assert_eq!(result.source_id, "charles_schwab");
    assert_eq!(result.hits.len(), 2);
    assert_eq!(result.hits[0].symbol, "AAPL");
    assert_eq!(result.hits[0].long_name.as_deref(), Some("Apple Inc"));
    assert_eq!(result.hits[0].quote_type.as_deref(), Some("EQUITY"));
    assert_eq!(result.hits[0].exchange.as_deref(), Some("NASDAQ"));
    assert_eq!(result.hits[0].currency.as_deref(), Some("USD"));
    assert_eq!(
        result.hits[0].schemes,
        vec![("CUSIP".to_string(), "037833100".to_string())]
    );
    assert!(result.hits[0].relevance.unwrap() > result.hits[1].relevance.unwrap());
}

#[tokio::test]
async fn lookup_empty_and_unconnected_behavior() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/marketdata/v1/instruments"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"instruments": []})),
        )
        .mount(&server)
        .await;
    let provider = connected_provider(&server.uri(), temp_token_path("lookup-empty"));
    let empty = provider
        .lookup_ticker(TickerLookupRequest {
            query: "zzzzzz".to_string(),
        })
        .await
        .expect("empty");
    assert!(empty.hits.is_empty());

    let server2 = MockServer::start().await;
    let unconnected = unconnected_provider(&server2.uri(), temp_token_path("lookup-unauth"));
    let err = unconnected
        .lookup_ticker(TickerLookupRequest {
            query: "AAPL".to_string(),
        })
        .await
        .expect_err("unauthorized");
    assert!(matches!(err, MarketDataProviderError::Unauthorized(_)));
    assert!(
        server2
            .received_requests()
            .await
            .expect("requests")
            .is_empty()
    );
}
