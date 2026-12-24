//! Charles Schwab market-data provider implementation.
//!
//! Implements FR-001..FR-008, FR-020..FR-030 of
//! `specs/049-charles-schwab-data-source/spec.md` and
//! `contracts/provider-and-mcp.md`.

#![forbid(unsafe_code)]

use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, Utc};
use chrono_tz::America::New_York;
use obolargus_core::market_data::config::{DataSourceConfig, RetryConfig};
use obolargus_core::market_data::error::MarketDataProviderError;
use obolargus_core::market_data::provider::{MarketDataProvider, SourceConnectionStatus};
use obolargus_core::market_data::types::{
    HistoricalRange, HistoricalRangeRequest, LatestBar, LatestBarRequest, PriceBar,
    TickerLookupHit, TickerLookupRequest, TickerLookupResult, TypedIdentifier,
};
use reqwest::Url;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::market_data_provider::pacer::RequestPacer;
use crate::market_data_provider::schwab_oauth::{SchwabConnectionService, SchwabOAuthConfig};

/// Concrete `MarketDataProvider` backed by Charles Schwab's market-data API.
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub struct SchwabProvider {
    source_id: String,
    display_name: String,
    supported_schemes: Vec<String>,
    enabled: bool,
    priority: i32,
    auth: std::sync::Arc<SchwabConnectionService>,
    market_data_base_url: String,
    retry_config: RetryConfig,
    pacer: Option<RequestPacer>,
}

impl std::fmt::Debug for SchwabProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchwabProvider")
            .field("source_id", &self.source_id)
            .field("priority", &self.priority)
            .finish()
    }
}

/// Deserializes an upstream JSON number/string into exact decimal without
/// converting through a binary float.
#[derive(Debug, Clone)]
struct RawDecimal(String);

impl<'de> Deserialize<'de> for RawDecimal {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        let text = raw.get().trim().trim_matches('"').to_string();
        if text.is_empty() {
            return Err(serde::de::Error::custom("empty decimal"));
        }
        Ok(Self(text))
    }
}

impl RawDecimal {
    fn decimal(&self) -> Result<Decimal, MarketDataProviderError> {
        Decimal::from_str(&self.0).map_err(|_| {
            MarketDataProviderError::Infrastructure(
                "Charles Schwab returned a malformed decimal value".to_string(),
            )
        })
    }

    fn u64(&self) -> Result<u64, MarketDataProviderError> {
        self.decimal()?.to_u64().ok_or_else(|| {
            MarketDataProviderError::Infrastructure(
                "Charles Schwab returned a malformed volume value".to_string(),
            )
        })
    }
}

#[derive(Debug, Deserialize)]
struct CandleWire {
    open: Option<RawDecimal>,
    high: Option<RawDecimal>,
    low: Option<RawDecimal>,
    close: Option<RawDecimal>,
    volume: Option<RawDecimal>,
    datetime: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct PriceHistoryWire {
    #[serde(default)]
    candles: Option<Vec<CandleWire>>,
}

impl SchwabProvider {
    /// Builds the provider from source configuration and environment
    /// credentials/token store.
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn build(config: &DataSourceConfig) -> Result<Self, MarketDataProviderError> {
        let oauth = SchwabOAuthConfig::from_env()?;
        Self::build_with_oauth(config, oauth)
    }

    /// Builds the provider with explicit OAuth configuration (tests).
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn build_with_oauth(
        config: &DataSourceConfig,
        oauth: SchwabOAuthConfig,
    ) -> Result<Self, MarketDataProviderError> {
        let service = SchwabConnectionService::new(oauth)?;
        let base = service
            .config()
            .endpoints
            .market_data_base_url
            .trim_end_matches('/')
            .to_string();
        Ok(Self {
            source_id: if config.source_id.is_empty() {
                "charles_schwab".to_string()
            } else {
                config.source_id.clone()
            },
            display_name: if config.display_name.is_empty() {
                "Charles Schwab".to_string()
            } else {
                config.display_name.clone()
            },
            supported_schemes: config.supported_schemes.clone(),
            enabled: config.enabled,
            priority: config.priority,
            auth: std::sync::Arc::new(service),
            market_data_base_url: base,
            retry_config: config.retry.clone(),
            pacer: config
                .rate_limit_per_minute
                .filter(|per_minute| *per_minute > 0)
                .map(RequestPacer::new),
        })
    }

    /// Shared OAuth service accessor (tests/connection injection).
    /// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
    pub fn oauth_service(&self) -> std::sync::Arc<SchwabConnectionService> {
        std::sync::Arc::clone(&self.auth)
    }

    fn endpoint_url(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<Url, MarketDataProviderError> {
        let mut url =
            Url::parse(&format!("{}{}", self.market_data_base_url, path)).map_err(|_| {
                MarketDataProviderError::Infrastructure(
                    "Charles Schwab market-data URL is invalid".to_string(),
                )
            })?;
        {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in params {
                pairs.append_pair(key, value);
            }
        }
        Ok(url)
    }

    async fn fetch_text_with_retries(&self, url: Url) -> Result<String, MarketDataProviderError> {
        let mut attempt: u8 = 0;
        loop {
            if let Some(pacer) = &self.pacer {
                pacer.wait().await;
            }
            let outcome = self.fetch_text_once(url.clone()).await;
            match outcome {
                Ok(value) => return Ok(value),
                Err(error)
                    if error.should_fallover() && attempt < self.retry_config.max_retries =>
                {
                    let delay = match &error {
                        MarketDataProviderError::RateLimited {
                            retry_after: Some(retry_after),
                            ..
                        } => *retry_after,
                        _ => {
                            let ms = (self.retry_config.backoff_base_ms as f64
                                * self.retry_config.backoff_multiplier.powi(attempt as i32))
                                as u64;
                            Duration::from_millis(ms.min(self.retry_config.backoff_max_ms))
                        }
                    };
                    attempt = attempt.saturating_add(1);
                    tracing::warn!(
                        source_id = %self.source_id,
                        attempt,
                        delay_ms = delay.as_millis(),
                        "charles schwab call failed; retrying"
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn fetch_json_with_retries(
        &self,
        url: Url,
    ) -> Result<serde_json::Value, MarketDataProviderError> {
        let text = self.fetch_text_with_retries(url).await?;
        serde_json::from_str::<serde_json::Value>(&text).map_err(|_| {
            MarketDataProviderError::Infrastructure(
                "Charles Schwab returned malformed JSON".to_string(),
            )
        })
    }

    async fn fetch_text_once(&self, url: Url) -> Result<String, MarketDataProviderError> {
        let token = self.auth.access_token().await?;
        let (status, retry_after, text) = self.send_get(url.clone(), &token).await?;
        if status == reqwest::StatusCode::UNAUTHORIZED {
            let refreshed = self.auth.force_refresh().await?;
            let (status, retry_after, text) = self.send_get(url, &refreshed).await?;
            if status == reqwest::StatusCode::UNAUTHORIZED {
                let _ = self
                    .auth
                    .mark_reconnect_required(
                        "Charles Schwab rejected the access token; reconnect required.",
                    )
                    .await;
                return Err(MarketDataProviderError::Unauthorized(
                    "Charles Schwab rejected the access token; reconnect required.".to_string(),
                ));
            }
            return self.map_response_text(status, retry_after, text);
        }
        self.map_response_text(status, retry_after, text)
    }

    async fn send_get(
        &self,
        url: Url,
        token: &str,
    ) -> Result<(reqwest::StatusCode, Option<Duration>, String), MarketDataProviderError> {
        let response = self
            .auth
            .http()
            .get(url)
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
            .send()
            .await
            .map_err(|_| {
                MarketDataProviderError::Transient(
                    "Charles Schwab market-data request failed".to_string(),
                )
            })?;
        let status = response.status();
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        let text = response.text().await.map_err(|_| {
            MarketDataProviderError::Transient(
                "Charles Schwab market-data response could not be read".to_string(),
            )
        })?;
        Ok((status, retry_after, text))
    }

    fn map_response_text(
        &self,
        status: reqwest::StatusCode,
        retry_after: Option<Duration>,
        text: String,
    ) -> Result<String, MarketDataProviderError> {
        if status.is_success() {
            return Ok(text);
        }
        tracing::warn!(
            source_id = %self.source_id,
            status = status.as_u16(),
            "charles schwab market-data request failed"
        );
        match status.as_u16() {
            400 => Err(MarketDataProviderError::InvalidInput(
                "Charles Schwab rejected the request as invalid".to_string(),
            )),
            401 | 403 => Err(MarketDataProviderError::Unauthorized(
                "Charles Schwab rejected authorization; reconnect required.".to_string(),
            )),
            404 => Err(MarketDataProviderError::NotFound(
                "Charles Schwab returned no data for the symbol".to_string(),
            )),
            429 => Err(MarketDataProviderError::RateLimited {
                msg: "Charles Schwab rate limited the request".to_string(),
                retry_after,
            }),
            500..=599 => Err(MarketDataProviderError::Transient(format!(
                "Charles Schwab upstream error ({})",
                status.as_u16()
            ))),
            _ => Err(MarketDataProviderError::Infrastructure(format!(
                "Charles Schwab returned status {}",
                status.as_u16()
            ))),
        }
    }

    fn fetch_price_history(
        &self,
        symbol: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> impl std::future::Future<Output = Result<Vec<Candle>, MarketDataProviderError>> + Send + '_
    {
        let symbol = symbol.to_string();
        async move {
            let url = self.endpoint_url(
                "/pricehistory",
                &[
                    ("symbol", symbol),
                    ("periodType", "day".to_string()),
                    ("frequencyType", "daily".to_string()),
                    ("frequency", "1".to_string()),
                    ("startDate", start_ms.to_string()),
                    ("endDate", end_ms.to_string()),
                    ("needExtendedHoursData", "false".to_string()),
                ],
            )?;
            let text = self.fetch_text_with_retries(url).await?;
            parse_price_history_text(&text)
        }
    }

    fn normalize_symbol(identifier: &TypedIdentifier) -> String {
        let trimmed = identifier.value.trim();
        if trimmed.contains(' ') {
            trimmed.to_string()
        } else {
            trimmed.to_uppercase()
        }
    }

    fn source_id_str(&self) -> &str {
        &self.source_id
    }
}

#[derive(Debug, Clone)]
struct Candle {
    date: NaiveDate,
    bar: PriceBar,
}

fn parse_price_history_text(text: &str) -> Result<Vec<Candle>, MarketDataProviderError> {
    let wire: PriceHistoryWire = serde_json::from_str(text).map_err(|_| {
        MarketDataProviderError::Infrastructure(
            "Charles Schwab returned malformed price history".to_string(),
        )
    })?;
    finish_price_history(wire)
}

fn finish_price_history(wire: PriceHistoryWire) -> Result<Vec<Candle>, MarketDataProviderError> {
    let mut out = Vec::new();
    for candle in wire.candles.unwrap_or_default() {
        let Some(datetime) = candle.datetime else {
            return Err(MarketDataProviderError::Infrastructure(
                "Charles Schwab candle is missing datetime".to_string(),
            ));
        };
        let millis = if datetime.abs() < 10_000_000_000 {
            datetime.saturating_mul(1000)
        } else {
            datetime
        };
        let Some(dt) = DateTime::<Utc>::from_timestamp_millis(millis) else {
            return Err(MarketDataProviderError::Infrastructure(
                "Charles Schwab candle has invalid datetime".to_string(),
            ));
        };
        let date = dt.with_timezone(&New_York).date_naive();
        let open = candle
            .open
            .as_ref()
            .ok_or_else(|| MarketDataProviderError::Infrastructure("candle missing open".into()))?
            .decimal()?;
        let high = candle
            .high
            .as_ref()
            .ok_or_else(|| MarketDataProviderError::Infrastructure("candle missing high".into()))?
            .decimal()?;
        let low = candle
            .low
            .as_ref()
            .ok_or_else(|| MarketDataProviderError::Infrastructure("candle missing low".into()))?
            .decimal()?;
        let close = candle
            .close
            .as_ref()
            .ok_or_else(|| MarketDataProviderError::Infrastructure("candle missing close".into()))?
            .decimal()?;
        let volume = candle
            .volume
            .as_ref()
            .ok_or_else(|| MarketDataProviderError::Infrastructure("candle missing volume".into()))?
            .u64()?;
        out.push(Candle {
            date,
            bar: PriceBar {
                as_of_date: date,
                open,
                high,
                low,
                close,
                adjclose: close,
                volume,
            },
        });
    }
    out.sort_by_key(|candle| candle.date);
    Ok(out)
}

fn epoch_millis_at_utc(date: NaiveDate) -> i64 {
    date.and_hms_opt(0, 0, 0)
        .map(|dt| dt.and_utc().timestamp_millis())
        .unwrap_or(0)
}

#[async_trait]
impl MarketDataProvider for SchwabProvider {
    fn source_id(&self) -> &str {
        self.source_id_str()
    }

    fn display_name(&self) -> &str {
        &self.display_name
    }

    fn supported_schemes(&self) -> &[String] {
        &self.supported_schemes
    }

    fn enabled(&self) -> bool {
        self.enabled
    }

    fn priority(&self) -> i32 {
        self.priority
    }

    fn connection_status(&self) -> Option<SourceConnectionStatus> {
        Some(self.auth.status().to_core_status())
    }

    async fn get_latest_bar(
        &self,
        request: LatestBarRequest,
    ) -> Result<LatestBar, MarketDataProviderError> {
        let symbol = Self::normalize_symbol(&request.identifier);
        let today = request.as_of_now.with_timezone(&New_York).date_naive();
        let start = today - ChronoDuration::days(30);
        let end = today + ChronoDuration::days(1);
        let candles = self
            .fetch_price_history(
                &symbol,
                epoch_millis_at_utc(start),
                epoch_millis_at_utc(end),
            )
            .await?;
        let latest = candles
            .into_iter()
            .filter(|candle| candle.date <= today)
            .max_by_key(|candle| candle.date)
            .ok_or_else(|| {
                MarketDataProviderError::NotFound(format!(
                    "Charles Schwab returned no usable bars for {symbol}"
                ))
            })?;
        Ok(LatestBar {
            bar: latest.bar,
            knowledge_date: today,
            source_id: self.source_id.clone(),
        })
    }

    async fn get_historical_range(
        &self,
        request: HistoricalRangeRequest,
    ) -> Result<HistoricalRange, MarketDataProviderError> {
        if request.from > request.to {
            return Err(MarketDataProviderError::InvalidInput(
                "from date is later than to date".to_string(),
            ));
        }
        let symbol = Self::normalize_symbol(&request.identifier);
        let today = Utc::now().with_timezone(&New_York).date_naive();
        let start = epoch_millis_at_utc(request.from);
        let end_exclusive = request.to + ChronoDuration::days(2);
        let end = epoch_millis_at_utc(end_exclusive);
        let candles = self.fetch_price_history(&symbol, start, end).await?;
        let bars: Vec<PriceBar> = candles
            .into_iter()
            .filter(|candle| {
                candle.date >= request.from && candle.date <= request.to && candle.date <= today
            })
            .map(|candle| candle.bar)
            .collect();
        Ok(HistoricalRange {
            bars,
            knowledge_date: today,
            source_id: self.source_id.clone(),
        })
    }

    async fn lookup_ticker(
        &self,
        request: TickerLookupRequest,
    ) -> Result<TickerLookupResult, MarketDataProviderError> {
        let query = request.query.trim();
        if query.is_empty() {
            return Err(MarketDataProviderError::InvalidInput(
                "lookup query must be non-empty".to_string(),
            ));
        }
        let url = self.endpoint_url(
            "/instruments",
            &[
                ("symbol", query.to_string()),
                ("projection", "search".to_string()),
            ],
        )?;
        let value = self.fetch_json_with_retries(url).await?;
        let instruments = extract_instruments(&value)?;
        let total = instruments.len();
        let mut hits = Vec::with_capacity(total);
        for (index, item) in instruments.into_iter().enumerate() {
            let Some(symbol) = item
                .get("symbol")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
            else {
                continue;
            };
            let description = item
                .get("description")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            let asset_type = item
                .get("assetType")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            let exchange = item
                .get("exchange")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            let currency = item
                .get("currency")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            let mut schemes = Vec::new();
            if let Some(cusip) = item
                .get("cusip")
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.is_empty())
            {
                schemes.push(("CUSIP".to_string(), cusip.to_string()));
            }
            let relevance = Some((total - index) as f64);
            hits.push(TickerLookupHit {
                symbol: symbol.to_string(),
                short_name: None,
                long_name: description,
                quote_type: asset_type,
                exchange,
                currency,
                schemes,
                relevance,
            });
        }
        Ok(TickerLookupResult {
            hits,
            source_id: self.source_id.clone(),
        })
    }
}

fn extract_instruments(
    value: &serde_json::Value,
) -> Result<Vec<serde_json::Value>, MarketDataProviderError> {
    let Some(instruments) = value.get("instruments") else {
        return Ok(Vec::new());
    };
    match instruments {
        serde_json::Value::Array(items) => Ok(items.clone()),
        serde_json::Value::Object(map) => Ok(map.values().cloned().collect()),
        serde_json::Value::Null => Ok(Vec::new()),
        _ => Err(MarketDataProviderError::Infrastructure(
            "Charles Schwab returned a malformed instruments payload".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_history_parses_exact_decimal_and_us_eastern_date() {
        // 2026-12-23 00:00 UTC = 2026-12-22 19:00 US/Eastern
        let ms = DateTime::<Utc>::from_naive_utc_and_offset(
            NaiveDate::from_ymd_opt(2026, 12, 23)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
            Utc,
        )
        .timestamp_millis();
        let text = format!(
            r#"{{"candles":[{{"open":"100.00","high":"102.50","low":"99.10","close":"123.4567890123456789","volume":1234,"datetime":{ms}}}]}}"#
        );
        let candles = parse_price_history_text(&text).expect("parse");
        assert_eq!(candles.len(), 1);
        assert_eq!(
            candles[0].date,
            NaiveDate::from_ymd_opt(2026, 12, 22).unwrap()
        );
        assert_eq!(candles[0].bar.close.to_string(), "123.4567890123456789");
        assert_eq!(candles[0].bar.adjclose, candles[0].bar.close);
    }

    #[test]
    fn malformed_candle_is_an_infrastructure_error() {
        let text = r#"{"candles":[{"open":1.0,"high":2.0,"low":1.0,"close":2.0}]}"#;
        assert!(matches!(
            parse_price_history_text(text),
            Err(MarketDataProviderError::Infrastructure(_))
        ));
    }

    #[test]
    fn price_history_covers_each_field_error_and_seconds_timestamps() {
        let dt = 1_700_000_000_i64;
        let cases = [
            r#"{"open":"1","high":"2","low":"1","close":"2","volume":1}"#.to_string(),
            format!(r#"{{"open":"","high":"2","low":"1","close":"2","volume":1,"datetime":{dt}}}"#),
            format!(r#"{{"high":"2","low":"1","close":"2","volume":1,"datetime":{dt}}}"#),
            format!(r#"{{"open":"1","low":"1","close":"2","volume":1,"datetime":{dt}}}"#),
            format!(r#"{{"open":"1","high":"2","close":"2","volume":1,"datetime":{dt}}}"#),
            format!(r#"{{"open":"1","high":"2","low":"1","volume":1,"datetime":{dt}}}"#),
            format!(r#"{{"open":"1","high":"2","low":"1","close":"2","datetime":{dt}}}"#),
            r#"{"open":"1","high":"2","low":"1","close":"2","volume":1,"datetime":9000000000000000}"#.to_string(),
            format!(r#"{{"open":"not-hidden","high":"2","low":"1","close":"2","volume":1,"datetime":{dt}}}"#),
            format!(r#"{{"open":"1","high":"2","low":"1","close":"2","volume":-1,"datetime":{dt}}}"#),
            r#"{"open":"1","high":"2","low":"1","close":"2","volume":1,"datetime":9223372036854775807}"#.to_string(),
        ];
        for body in cases {
            let text = format!(r#"{{"candles":[{body}]}}"#);
            assert!(
                matches!(
                    parse_price_history_text(&text),
                    Err(MarketDataProviderError::Infrastructure(_))
                ),
                "expected infrastructure error for {body}"
            );
        }

        assert_eq!(
            parse_price_history_text("{}")
                .expect("missing candles")
                .len(),
            0
        );
        assert_eq!(
            parse_price_history_text(r#"{"candles":null}"#)
                .expect("null candles")
                .len(),
            0
        );
        assert!(matches!(
            parse_price_history_text("not json"),
            Err(MarketDataProviderError::Infrastructure(_))
        ));

        let seconds = parse_price_history_text(&format!(
            r#"{{"candles":[{{"open":"1","high":"2","low":"1","close":"1.5","volume":10,"datetime":{dt}}}]}}"#
        ))
        .expect("seconds timestamp");
        assert_eq!(seconds.len(), 1);
        assert_eq!(
            seconds[0].date,
            NaiveDate::from_ymd_opt(2023, 11, 14).expect("date")
        );
    }

    #[test]
    fn decimal_identifier_and_instrument_edge_cases() {
        assert_eq!(
            RawDecimal("123".into()).decimal().unwrap(),
            Decimal::from(123)
        );
        assert_eq!(RawDecimal("42".into()).u64().unwrap(), 42);
        assert!(matches!(
            RawDecimal("bad".into()).decimal(),
            Err(MarketDataProviderError::Infrastructure(_))
        ));
        assert!(matches!(
            RawDecimal("-1".into()).u64(),
            Err(MarketDataProviderError::Infrastructure(_))
        ));
        assert_eq!(
            epoch_millis_at_utc(NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()),
            0
        );
        assert_eq!(
            SchwabProvider::normalize_symbol(&TypedIdentifier::new("TICKER", " aapl ")),
            "AAPL"
        );
        assert_eq!(
            SchwabProvider::normalize_symbol(&TypedIdentifier::new("TICKER", " brk b ")),
            "brk b"
        );

        assert_eq!(
            extract_instruments(&serde_json::json!({
                "instruments": [{"symbol": "A"}, {"symbol": "B"}]
            }))
            .unwrap()
            .len(),
            2
        );
        assert_eq!(
            extract_instruments(&serde_json::json!({
                "instruments": {"a": {"symbol": "A"}, "b": {"symbol": "B"}}
            }))
            .unwrap()
            .len(),
            2
        );
        assert!(
            extract_instruments(&serde_json::json!({}))
                .unwrap()
                .is_empty()
        );
        assert!(
            extract_instruments(&serde_json::json!({"instruments": null}))
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            extract_instruments(&serde_json::json!({"instruments": "bad"})),
            Err(MarketDataProviderError::Infrastructure(_))
        ));
    }

    #[test]
    fn provider_build_fills_default_identity_and_reports_status() {
        let mut source = DataSourceConfig::default_charles_schwab();
        source.source_id = String::new();
        source.display_name = String::new();
        let oauth = SchwabOAuthConfig::from_values(
            "id".to_string(),
            "secret".to_string(),
            "https://example.com/callback".to_string(),
            std::env::temp_dir().join(format!("obo-schwab-build-{}", uuid::Uuid::new_v4())),
        )
        .expect("oauth");
        let provider = SchwabProvider::build_with_oauth(&source, oauth).expect("provider");
        assert_eq!(provider.source_id(), "charles_schwab");
        assert_eq!(provider.display_name(), "Charles Schwab");
        assert!(provider.enabled());
        assert_eq!(provider.priority(), source.priority);
        assert!(provider.connection_status().is_some());
        assert!(provider.oauth_service().status().configured);
    }
}
