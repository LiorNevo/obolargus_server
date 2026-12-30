//! Tool execution adapters.
//!
//! Handlers call existing core services directly; they never call the app's
//! HTTP API or execute arbitrary code. Unimplemented catalog entries fail
//! clearly instead of pretending to run.

use serde_json::{Value, json};

use obolargus_core::bx_wealth::BX_WEALTH_OWNER_SENTINEL;
use obolargus_core::documents::model::{SearchFilters, SearchRequest};
use obolargus_core::documents::search::search_documents_for_owners;
use obolargus_core::domain::asset::entity::AssetSearchQuery;
use obolargus_core::domain::asset::search_asset_options;
use obolargus_core::market_data::audit::LoadRunContext;
use obolargus_core::market_data::data_domain::DataDomain;
use obolargus_core::market_data::history::{HistoryFilter, list_history};
use obolargus_core::market_data::load::{
    DEFAULT_ASSET_CURRENCY, IdentifierLoadConfig, run_identifier_load_with_snapshot,
};
use obolargus_core::market_data::types::{LatestBarRequest, TypedIdentifier};
use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};
use obolargus_core::morpheus::surfaces::SurfaceCatalog;
use obolargus_core::morpheus::tools::ToolCatalog;

use crate::AppState;

/// One tool result.
#[derive(Debug, Clone)]
pub struct ToolOutcome {
    /// Bounded, user-facing summary.
    pub summary: String,
    /// Structured data added to the model context.
    pub data: Value,
    /// Whether the data was truncated.
    pub truncated: bool,
}

/// Builds the OpenAI tool array from the catalog.
pub fn tools_payload(catalog: &ToolCatalog) -> Value {
    let items: Vec<Value> = catalog
        .specs()
        .iter()
        .map(|spec| {
            json!({
                "type": "function",
                "function": {
                    "name": spec.id.replace('.', "__"),
                    "description": tool_description(spec),
                    "parameters": spec.parameters,
                }
            })
        })
        .collect();
    Value::Array(items)
}

/// Tool description enriched with the live MCP catalog for `mcp.call`.
fn tool_description(spec: &obolargus_core::morpheus::tools::ToolSpec) -> String {
    if spec.id == "mcp.call" {
        format!(
            "{} Available MCP tools (exclamation marks required arguments): {}",
            spec.description,
            mcp_catalog_summary()
        )
    } else {
        format!("{} ({})", spec.description, spec.display_name)
    }
}

fn mcp_catalog_summary() -> String {
    crate::mcp::catalog::all()
        .iter()
        .map(|spec| {
            let required: Vec<&str> = spec.input_schema["required"]
                .as_array()
                .map(|values| values.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            let args: Vec<String> = spec.input_schema["properties"]
                .as_object()
                .map(|properties| {
                    properties
                        .keys()
                        .map(|key| {
                            if required.contains(&key.as_str()) {
                                format!("{key}!")
                            } else {
                                key.clone()
                            }
                        })
                        .collect()
                })
                .unwrap_or_default();
            format!("{}({}): {}", spec.name, args.join(","), spec.description)
        })
        .collect::<Vec<_>>()
        .join(" | ")
}

/// Adds the synthetic skill-load tool when the turn has a catalog.
pub fn add_skill_tool(tools: &mut Value) {
    if let Some(items) = tools.as_array_mut() {
        items.push(json!({
            "type": "function",
            "function": {
                "name": "skill__load",
                "description": "Load the full body of one enabled skill by its exact catalog name. Use only when the skill applies to the current request.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string", "minLength": 1, "maxLength": 64}
                    },
                    "required": ["name"],
                    "additionalProperties": false
                }
            }
        }));
    }
}

/// Adds the presentation-only surface tools to the provider payload.
pub fn tools_payload_with_surfaces(catalog: &ToolCatalog, surfaces: &SurfaceCatalog) -> Value {
    let mut items = tools_payload(catalog)
        .as_array()
        .cloned()
        .unwrap_or_default();
    if surfaces.enabled_count() == 0 {
        return Value::Array(items);
    }
    items.push(json!({
        "type": "function",
        "function": {
            "name": "ui__render_surface",
            "description": "Render an interactive surface from the component catalog. Write {{surface:<key>}} on its own line in the answer. Presentation only; no approval and no workspace write.",
            "parameters": {
                "type": "object",
                "properties": {
                    "key": {"type": "string", "minLength": 1, "maxLength": 40},
                    "surface_id": {"type": "string"},
                    "title": {"type": "string", "minLength": 1, "maxLength": 120},
                    "components": {"type": "array", "minItems": 1, "maxItems": 80, "items": {"type": "object"}},
                    "data": {"type": "object"},
                    "actions": {"type": "array", "maxItems": 8, "items": {"type": "object"}},
                    "placement": {"type": "string", "enum": ["inline", "replace"]}
                },
                "required": ["title", "components"],
                "additionalProperties": false
            }
        }
    }));
    items.push(json!({
        "type": "function",
        "function": {
            "name": "ui__describe_component",
            "description": "Return the catalog profile for one surface component so you can use its props and actions correctly.",
            "parameters": {
                "type": "object",
                "properties": {"type": {"type": "string", "minLength": 1, "maxLength": 80}},
                "required": ["type"],
                "additionalProperties": false
            }
        }
    }));
    items.push(json!({
        "type": "function",
        "function": {
            "name": "ui__remove_surface",
            "description": "Withdraw a surface you previously rendered.",
            "parameters": {
                "type": "object",
                "properties": {"surface_id": {"type": "string"}},
                "required": ["surface_id"],
                "additionalProperties": false
            }
        }
    }));
    Value::Array(items)
}

#[cfg(test)]
mod payload_tests {
    use super::*;

    #[test]
    fn tools_payload_uses_openai_function_names() {
        let catalog = ToolCatalog::new(&[]).expect("catalog");
        let payload = tools_payload(&catalog);
        let items = payload.as_array().expect("array");
        assert!(!items.is_empty());
        for item in items {
            assert_eq!(item["type"], "function");
            let name = item["function"]["name"].as_str().expect("name");
            assert!(!name.contains('.'));
            assert!(item["function"]["parameters"].is_object());
        }
    }

    #[test]
    fn surface_tools_are_presentation_only_and_present() {
        let catalog = ToolCatalog::new(&[]).expect("catalog");
        let surfaces = SurfaceCatalog::load(
            "",
            "all",
            obolargus_core::morpheus::surfaces::SurfaceLimits::default(),
        )
        .expect("surfaces");
        let payload = tools_payload_with_surfaces(&catalog, &surfaces);
        let names: Vec<&str> = payload
            .as_array()
            .expect("array")
            .iter()
            .filter_map(|item| item["function"]["name"].as_str())
            .collect();
        assert!(names.contains(&"ui__render_surface"));
        assert!(names.contains(&"ui__describe_component"));
        assert!(names.contains(&"ui__remove_surface"));
    }
}

/// Executes one validated tool call.
pub async fn execute(
    state: &AppState,
    pool: &sqlx::PgPool,
    owner_id: &str,
    tool_id: &str,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let mut outcome = match tool_id {
        "assets.search" => assets_search(pool, arguments).await?,
        "market_data.lookup" => market_lookup(state, arguments).await?,
        "market_data.load" => market_load(state, pool, owner_id, arguments).await?,
        "data_load.history" => data_load_history(state, pool, owner_id, arguments).await?,
        "documents.search" => documents_search(state, pool, owner_id, arguments).await?,
        "mcp.call" => mcp_call(state, owner_id, arguments).await?,
        other => {
            return Err(MorpheusError::tool(
                ErrorCode::ToolFailed,
                format!("tool is not implemented: {other}"),
            ));
        }
    };
    let max = state.config.morpheus_tool_max_result_bytes;
    if max > 0 {
        let text = serde_json::to_string(&outcome.data).unwrap_or_default();
        if text.len() > max {
            let mut end = max;
            while end > 0 && !text.is_char_boundary(end) {
                end -= 1;
            }
            outcome.data = json!({ "truncated": true, "preview": &text[..end] });
            outcome.truncated = true;
        }
    }
    Ok(outcome)
}

async fn mcp_call(
    state: &AppState,
    owner_id: &str,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let tool = arguments
        .get("tool")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            MorpheusError::tool(ErrorCode::ToolInvalidArguments, "tool must be non-empty")
        })?;
    let call_args = arguments
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let data = crate::morpheus::mcp_client::call_tool(state, owner_id, tool, &call_args).await?;
    Ok(ToolOutcome {
        summary: format!("MCP tool {tool} completed"),
        data,
        truncated: false,
    })
}

async fn documents_search(
    state: &AppState,
    pool: &sqlx::PgPool,
    owner_id: &str,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let query = arguments
        .get("query")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| MorpheusError::tool(ErrorCode::ToolInvalidArguments, "query is required"))?
        .to_string();
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(8)
        .clamp(1, 12) as usize;
    let filters_value = arguments
        .get("filters")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let filters = parse_document_filters(&filters_value)?;
    let runtime = crate::document_providers::document_runtime(&state.config);
    let mut owners = vec![owner_id.to_string()];
    let primary_owner = !state.auth.settings.enabled
        || state
            .auth
            .primary_actor()
            .is_some_and(|actor| actor.id.to_string() == owner_id);
    if primary_owner {
        let sentinel = BX_WEALTH_OWNER_SENTINEL.to_string();
        if !owners.contains(&sentinel) {
            owners.push(sentinel);
        }
    }
    let response = search_documents_for_owners(
        pool,
        &runtime,
        &owners,
        owner_id,
        SearchRequest {
            query: query.clone(),
            limit,
            rerank: true,
            filters,
        },
    )
    .await
    .map_err(|error| MorpheusError::tool(ErrorCode::ToolFailed, error.user_message()))?;
    let diagnostics = serde_json::to_value(&response.diagnostics).unwrap_or(Value::Null);
    let mut items: Vec<Value> = response
        .results
        .into_iter()
        .filter_map(|item| serde_json::to_value(item).ok())
        .collect();
    let max = state.config.morpheus_tool_max_result_bytes;
    let render = |items: &[Value], truncated: bool| {
        json!({
            "results": items,
            "diagnostics": diagnostics,
            "truncated": truncated,
        })
    };
    let mut truncated = false;
    let mut payload = render(&items, false);
    let mut serialized_len = serde_json::to_string(&payload)
        .map(|text| text.len())
        .unwrap_or(0);
    if max > 0 && serialized_len > max {
        truncated = true;
        for item in &mut items {
            if let Some(object) = item.as_object_mut()
                && let Some(snippet) = object.get("snippet").and_then(Value::as_str)
            {
                let short: String = snippet.chars().take(160).collect();
                object.insert("snippet".to_string(), Value::String(short));
            }
        }
        payload = render(&items, true);
        serialized_len = serde_json::to_string(&payload)
            .map(|text| text.len())
            .unwrap_or(0);
        while serialized_len > max && !items.is_empty() {
            items.pop();
            payload = render(&items, true);
            serialized_len = serde_json::to_string(&payload)
                .map(|text| text.len())
                .unwrap_or(0);
        }
        if serialized_len > max {
            payload = json!({ "results": [], "truncated": true });
        }
    }
    let filter_keys = arguments
        .get("filters")
        .and_then(Value::as_object)
        .map(|map| {
            let mut keys: Vec<String> = map.keys().cloned().collect();
            keys.sort();
            keys.join(",")
        })
        .unwrap_or_default();
    let summary = format!(
        "query: {}, filters: {}",
        query.chars().take(160).collect::<String>(),
        filter_keys
    );
    Ok(ToolOutcome {
        summary: format!("Searched documents ({summary})."),
        data: payload,
        truncated,
    })
}

fn parse_document_filters(value: &Value) -> Result<SearchFilters, MorpheusError> {
    let parse_date = |key: &str| -> Result<Option<chrono::NaiveDate>, MorpheusError> {
        match value
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            None => Ok(None),
            Some(text) => chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
                .map(Some)
                .map_err(|_| {
                    MorpheusError::tool(
                        ErrorCode::ToolInvalidArguments,
                        format!("filters.{key} must be YYYY-MM-DD"),
                    )
                }),
        }
    };
    Ok(SearchFilters {
        document_family: value
            .get("document_family")
            .and_then(Value::as_str)
            .map(str::to_string),
        fund_code: value
            .get("fund_code")
            .and_then(Value::as_str)
            .map(str::to_string),
        date_from: parse_date("date_from")?,
        date_to: parse_date("date_to")?,
        tax_year: value
            .get("tax_year")
            .and_then(Value::as_i64)
            .map(|year| year as i32),
        source_kind: value
            .get("source_kind")
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

async fn assets_search(
    pool: &sqlx::PgPool,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let query = arguments
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(10)
        .clamp(1, 50) as u32;
    let options = search_asset_options(
        pool,
        AssetSearchQuery {
            q: Some(query.to_string()),
            limit,
        },
    )
    .await
    .map_err(|error| {
        MorpheusError::tool(ErrorCode::ToolFailed, format!("asset search: {error}"))
    })?;
    let items: Vec<Value> = options
        .iter()
        .map(|option| {
            json!({
                "id": option.id,
                "display_name": option.display_name,
                "asset_type": option.asset_type,
                "currency": option.currency,
                "primary_identifier": option.primary_identifier,
            })
        })
        .collect();
    Ok(ToolOutcome {
        summary: format!("Found {} instruments.", items.len()),
        data: json!({ "items": items }),
        truncated: false,
    })
}

async fn market_load(
    state: &AppState,
    pool: &sqlx::PgPool,
    owner_id: &str,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let identifier = string_argument(arguments, "identifier").ok_or_else(|| {
        MorpheusError::tool(ErrorCode::ToolInvalidArguments, "identifier is required")
    })?;
    let date = date_argument(arguments, "date")?
        .ok_or_else(|| MorpheusError::tool(ErrorCode::ToolInvalidArguments, "date is required"))?;
    let snapshot = state.market_data.snapshot();
    let report = run_identifier_load_with_snapshot(
        Some(pool),
        &snapshot,
        IdentifierLoadConfig {
            identifiers: vec![TypedIdentifier::new("TICKER", identifier.clone())],
            as_of_date: date,
            preferred_source: None,
            trigger: "morpheus".to_string(),
            dry_run: false,
            create_missing_assets: false,
            default_currency: DEFAULT_ASSET_CURRENCY.to_string(),
        },
        &LoadRunContext {
            data_domain: DataDomain::MarketData,
            as_of_date: Some(date),
            range_group_id: None,
            range_from: None,
            range_to: None,
            range_concurrency: None,
            owner_id: owner_id.to_string(),
        },
    )
    .await
    .map_err(|error| MorpheusError::tool(ErrorCode::ToolFailed, format!("market load: {error}")))?;
    let summary = format!(
        "Loaded {} row(s) for {identifier} on {date} (status {}).",
        report.loaded,
        report.status.as_str()
    );
    Ok(ToolOutcome {
        summary,
        data: json!({
            "identifier": identifier,
            "date": date.to_string(),
            "status": report.status.as_str(),
            "loaded": report.loaded,
            "no_op": report.no_op,
            "not_resolved": report.not_resolved,
            "no_data_for_date": report.no_data_for_date,
        }),
        truncated: false,
    })
}

async fn data_load_history(
    state: &AppState,
    pool: &sqlx::PgPool,
    owner_id: &str,
    arguments: &Value,
) -> Result<ToolOutcome, MorpheusError> {
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(10)
        .clamp(1, 50) as i64;
    let filter = HistoryFilter {
        from: date_argument(arguments, "from")?,
        to: date_argument(arguments, "to")?,
        domain: string_argument(arguments, "domain"),
        source: string_argument(arguments, "source"),
        status: string_argument(arguments, "status"),
        entry_type: string_argument(arguments, "entry_type"),
        owner_id: Some(owner_id.to_string()),
        limit,
        offset: 0,
    };
    let page = list_history(pool, &filter, state.config.data_load_stale_after_seconds)
        .await
        .map_err(|error| {
            MorpheusError::tool(ErrorCode::ToolFailed, format!("load history: {error}"))
        })?;
    let items: Vec<Value> = page
        .entries
        .iter()
        .map(|entry| {
            json!({
                "entry_id": entry.entry_id,
                "entry_type": entry.entry_type,
                "status": entry.status,
                "started_at": entry.started_at,
                "ended_at": entry.ended_at,
                "duration_ms": entry.duration_ms,
                "domain": entry.data_domain,
                "requested_source": entry.requested_source,
                "answering_sources": entry.answering_sources,
                "identifiers_attempted": entry.identifiers_attempted,
                "loaded": entry.loaded,
                "no_op": entry.no_op,
                "not_resolved": entry.not_resolved,
                "no_data_for_date": entry.no_data_for_date,
                "rejected": entry.rejected,
                "source_unavailable": entry.source_unavailable,
                "rate_limited": entry.rate_limited,
                "storage_failure": entry.storage_failure,
                "date_from": entry.date_from.map(|value| value.to_string()),
                "date_to": entry.date_to.map(|value| value.to_string()),
                "stale": entry.stale,
            })
        })
        .collect();
    let truncated = page.total > items.len() as i64;
    let summary = if page.total == 0 {
        "No load runs match that filter.".to_string()
    } else {
        format!("Found {} of {} load runs.", items.len(), page.total)
    };
    Ok(ToolOutcome {
        summary,
        data: json!({ "items": items, "total": page.total, "truncated": truncated }),
        truncated,
    })
}

fn string_argument(arguments: &Value, key: &str) -> Option<String> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn date_argument(arguments: &Value, key: &str) -> Result<Option<chrono::NaiveDate>, MorpheusError> {
    let Some(value) = string_argument(arguments, key) else {
        return Ok(None);
    };
    chrono::NaiveDate::parse_from_str(&value, "%Y-%m-%d")
        .map(Some)
        .map_err(|error| {
            MorpheusError::tool(
                ErrorCode::ToolInvalidArguments,
                format!("{key} must be YYYY-MM-DD: {error}"),
            )
        })
}

async fn market_lookup(state: &AppState, arguments: &Value) -> Result<ToolOutcome, MorpheusError> {
    let identifier = arguments
        .get("identifier")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let latest = state
        .market_data
        .get_latest_bar(LatestBarRequest::now(TypedIdentifier::new(
            "TICKER", identifier,
        )))
        .await
        .map_err(|error| {
            MorpheusError::tool(ErrorCode::ToolFailed, format!("market lookup: {error}"))
        })?;
    let summary = format!(
        "{identifier} closed at {} on {}.",
        latest.bar.close, latest.bar.as_of_date
    );
    Ok(ToolOutcome {
        summary,
        data: json!({
            "identifier": identifier,
            "as_of_date": latest.bar.as_of_date.to_string(),
            "close": latest.bar.close.to_string(),
            "source_id": latest.source_id,
        }),
        truncated: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn string_arguments_trim_and_reject_empty_values() {
        let arguments = json!({ "query": "  Apple  ", "empty": "   " });
        assert_eq!(
            string_argument(&arguments, "query"),
            Some("Apple".to_string())
        );
        assert_eq!(string_argument(&arguments, "empty"), None);
        assert_eq!(string_argument(&arguments, "missing"), None);
    }

    #[test]
    fn date_arguments_parse_and_reject_invalid_values() {
        let arguments = json!({ "from": "2024-01-02", "bad": "2024-13-40" });
        assert_eq!(
            date_argument(&arguments, "from").expect("date"),
            Some(chrono::NaiveDate::from_ymd_opt(2024, 1, 2).expect("date"))
        );
        assert!(date_argument(&arguments, "bad").is_err());
        assert_eq!(date_argument(&arguments, "missing").expect("missing"), None);
    }

    #[tokio::test]
    async fn market_lookup_returns_a_latest_bar() {
        use crate::market_data_provider::mock::{MockMarketDataProvider, make_bar};
        use chrono::NaiveDate;
        use obolargus_core::market_data::registry::DataSourceRegistry;
        use std::sync::Arc;

        let provider = MockMarketDataProvider::new("mock", &["TICKER"], 1).with_latest(
            "TICKER",
            "AAPL",
            Ok(make_bar(
                "mock",
                NaiveDate::from_ymd_opt(2024, 1, 2).expect("date"),
                100,
            )),
        );
        let mut state =
            crate::AppState::new(crate::config::AppConfig::default(), None).expect("state builds");
        state.market_data =
            Arc::new(DataSourceRegistry::new(vec![Arc::new(provider)]).expect("registry"));

        let outcome = market_lookup(&state, &json!({ "identifier": "AAPL" }))
            .await
            .expect("lookup");
        assert!(outcome.summary.contains("AAPL"));
        assert_eq!(outcome.data["close"], "100");
    }

    #[tokio::test]
    async fn unknown_tools_fail_clearly() {
        let state =
            crate::AppState::new(crate::config::AppConfig::default(), None).expect("state builds");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://user:pass@127.0.0.1:1/db")
            .expect("lazy pool");
        let error = execute(&state, &pool, "dev-user", "unknown.tool", &json!({}))
            .await
            .expect_err("unknown tool fails");
        assert_eq!(error.code(), ErrorCode::ToolFailed);
        assert!(format!("{error}").contains("not implemented"));
    }

    #[tokio::test]
    async fn market_load_validates_arguments_and_runs_with_a_registry() {
        use crate::market_data_provider::mock::MockMarketDataProvider;
        use obolargus_core::market_data::registry::DataSourceRegistry;
        use std::sync::Arc;

        let Some((pool, _guard)) = obolargus_core::common::tx_pool().await else {
            return;
        };
        let provider = MockMarketDataProvider::new("mock", &["TICKER"], 1);
        let mut state =
            crate::AppState::new(crate::config::AppConfig::default(), None).expect("state builds");
        state.market_data =
            Arc::new(DataSourceRegistry::new(vec![Arc::new(provider)]).expect("registry"));

        assert!(
            market_load(&state, &pool, "dev-user", &json!({}))
                .await
                .is_err()
        );
        assert!(
            market_load(&state, &pool, "dev-user", &json!({ "identifier": "AAPL" }))
                .await
                .is_err()
        );

        let outcome = market_load(
            &state,
            &pool,
            "dev-user",
            &json!({ "identifier": "AAPL", "date": "2024-01-02" }),
        )
        .await
        .expect("load report");
        assert!(!outcome.summary.is_empty());
    }

    #[test]
    fn document_filters_parse_and_reject_invalid_dates() {
        let filters = parse_document_filters(&json!({
            "document_family": "tax",
            "fund_code": "BREP X",
            "date_from": "2024-01-02",
            "date_to": "2024-12-31",
            "tax_year": 2024,
            "source_kind": "bx_document"
        }))
        .expect("filters");
        assert_eq!(filters.document_family.as_deref(), Some("tax"));
        assert_eq!(filters.fund_code.as_deref(), Some("BREP X"));
        assert_eq!(filters.date_from.expect("from").to_string(), "2024-01-02");
        assert_eq!(filters.date_to.expect("to").to_string(), "2024-12-31");
        assert_eq!(filters.tax_year, Some(2024));
        assert_eq!(filters.source_kind.as_deref(), Some("bx_document"));
        assert!(parse_document_filters(&json!({ "date_from": "not-a-date" })).is_err());
        assert!(
            parse_document_filters(&json!({ "date_to": "" }))
                .expect("empty date")
                .date_to
                .is_none()
        );
    }
}
