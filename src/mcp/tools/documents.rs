//! Document RAG search MCP tools.

use chrono::NaiveDate;
use obolargus_core::bx_wealth::BX_WEALTH_OWNER_SENTINEL;
use obolargus_core::documents::model::{SearchFilters, SearchRequest};
use obolargus_core::documents::search::search_documents_for_owners;
use serde_json::Value;

use crate::document_providers::document_runtime;
use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::{ToolContext, optional_str, require_str};

fn parse_date(value: &Value, key: &str) -> Result<NaiveDate, ToolError> {
    let raw = value
        .as_str()
        .ok_or_else(|| ToolError::invalid(format!("filters.{key} must be a date string")))?;
    NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        .map_err(|_| ToolError::invalid(format!("filters.{key} must be YYYY-MM-DD")))
}

fn parse_filters(value: Option<&Value>) -> Result<SearchFilters, ToolError> {
    let Some(value) = value else {
        return Ok(SearchFilters::default());
    };
    if value.is_null() {
        return Ok(SearchFilters::default());
    }
    let object = value
        .as_object()
        .ok_or_else(|| ToolError::invalid("filters must be an object"))?;
    Ok(SearchFilters {
        document_family: optional_str(object, "document_family")?.map(str::to_string),
        fund_code: optional_str(object, "fund_code")?.map(str::to_string),
        date_from: object
            .get("date_from")
            .map(|value| parse_date(value, "date_from"))
            .transpose()?,
        date_to: object
            .get("date_to")
            .map(|value| parse_date(value, "date_to"))
            .transpose()?,
        tax_year: match object.get("tax_year") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_i64()
                    .and_then(|year| i32::try_from(year).ok())
                    .ok_or_else(|| ToolError::invalid("filters.tax_year must be an integer"))?,
            ),
        },
        source_kind: optional_str(object, "source_kind")?.map(str::to_string),
    })
}

/// `documents_search`: hybrid BM25 + semantic retrieval with citations.
pub async fn documents_search(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let query = require_str(ctx.args, "query")?.trim().to_string();
    if query.is_empty() || query.chars().count() > 2000 {
        return Err(ToolError::invalid("query must be 1-2000 characters"));
    }
    let limit = ctx.args.get("limit").and_then(Value::as_u64).unwrap_or(8);
    if !crate::verified::valid_document_search_limit(limit) {
        return Err(ToolError::invalid("limit must be between 1 and 20"));
    }
    let rerank = match ctx.args.get("rerank") {
        None | Some(Value::Null) => true,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(ToolError::invalid("rerank must be a boolean")),
    };
    let filters = parse_filters(ctx.args.get("filters"))?;
    filters.validate().map_err(ToolError::validation)?;
    let runtime = document_runtime(&ctx.state.config);
    let mut owners = vec![ctx.auth.owner_id.clone()];
    if ctx.state.auth.is_primary_owner(ctx.auth) {
        let sentinel = BX_WEALTH_OWNER_SENTINEL.to_string();
        if !owners.contains(&sentinel) {
            owners.push(sentinel);
        }
    }
    let response = search_documents_for_owners(
        pool,
        &runtime,
        &owners,
        &ctx.auth.owner_id,
        SearchRequest {
            query,
            limit: limit as usize,
            rerank,
            filters,
        },
    )
    .await
    .map_err(error::documents)?;
    error::to_json("document search", &response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_parse_dates_bounds_and_reject_bad_shapes() {
        assert!(parse_filters(None).expect("none").document_family.is_none());
        assert!(
            parse_filters(Some(&Value::Null))
                .expect("null")
                .fund_code
                .is_none()
        );
        assert!(parse_filters(Some(&Value::String("bad".to_string()))).is_err());

        let filters = parse_filters(Some(&serde_json::json!({
            "document_family": "tax",
            "fund_code": "BREP X",
            "date_from": "2024-01-02",
            "date_to": "2024-12-31",
            "tax_year": 2024,
            "source_kind": "bx_document"
        })))
        .expect("filters");
        assert_eq!(filters.document_family.as_deref(), Some("tax"));
        assert_eq!(filters.fund_code.as_deref(), Some("BREP X"));
        assert_eq!(filters.date_from.expect("from").to_string(), "2024-01-02");
        assert_eq!(filters.date_to.expect("to").to_string(), "2024-12-31");
        assert_eq!(filters.tax_year, Some(2024));
        assert_eq!(filters.source_kind.as_deref(), Some("bx_document"));

        let minimal =
            parse_filters(Some(&serde_json::json!({ "tax_year": null }))).expect("minimal");
        assert_eq!(minimal.tax_year, None);
        assert!(minimal.date_from.is_none());
        assert!(minimal.date_to.is_none());
        assert!(parse_filters(Some(&serde_json::json!({ "date_from": "bad" }))).is_err());
        assert!(parse_filters(Some(&serde_json::json!({ "date_to": 42 }))).is_err());
        assert!(parse_filters(Some(&serde_json::json!({ "tax_year": "2024" }))).is_err());
        assert!(parse_filters(Some(&serde_json::json!({ "document_family": 7 }))).is_err());
    }
}
