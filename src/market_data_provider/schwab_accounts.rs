//! Charles Schwab trader account/positions/transactions helpers.

#![forbid(unsafe_code)]

use chrono::NaiveDate;
use obolargus_core::market_data::error::MarketDataProviderError;
use serde_json::Value;

use crate::market_data_provider::schwab_oauth::SchwabConnectionService;

/// Lists all linked Schwab accounts with balances and positions.
///
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub async fn list_accounts(
    service: &SchwabConnectionService,
) -> Result<Value, MarketDataProviderError> {
    service
        .get_trader_json("/accounts", &[("fields", "positions".to_string())])
        .await
}

/// Lists transactions for one account, or all linked accounts when omitted.
///
/// Implements FR-010..FR-019 / FR-035..FR-037 of `specs/049-charles-schwab-data-source/spec.md`.
pub async fn list_transactions(
    service: &SchwabConnectionService,
    account_number: Option<&str>,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<Value, MarketDataProviderError> {
    let params = [
        ("startDate", format!("{start}T00:00:00.000Z")),
        ("endDate", format!("{end}T23:59:59.000Z")),
    ];
    let accounts = service
        .get_trader_json("/accounts/accountNumbers", &[])
        .await?;
    let refs = accounts.as_array().cloned().unwrap_or_default();
    if let Some(account_number) = account_number {
        let hash = refs
            .iter()
            .find(|item| item.get("accountNumber").and_then(Value::as_str) == Some(account_number))
            .and_then(|item| item.get("hashValue"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                MarketDataProviderError::NotFound(
                    "Charles Schwab account number was not found".to_string(),
                )
            })?;
        return service
            .get_trader_json(&format!("/accounts/{hash}/transactions"), &params)
            .await;
    }
    let mut items = Vec::new();
    for account in refs {
        let Some(hash) = account.get("hashValue").and_then(Value::as_str) else {
            continue;
        };
        let page = service
            .get_trader_json(&format!("/accounts/{hash}/transactions"), &params)
            .await?;
        if let Some(page) = page.as_array() {
            items.extend(page.iter().cloned());
        }
    }
    Ok(Value::Array(items))
}
