//! Single-source MCP tool catalog.
//!
//! Every tool name, description, closed JSON Schema, scope, and annotation is
//! defined here. `tools/list` and `tools/call` both read this catalog.

use std::borrow::Cow;
use std::sync::LazyLock;

use rmcp::model::{Tool, ToolAnnotations};
use serde_json::{Value, json};

/// Authorization scope for a tool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// Any authenticated caller.
    Authenticated,
    /// Caller-owned rows filtered by `AuthUser.owner_id`.
    Owner,
    /// Existing primary-owner policy (`require_primary_owner`).
    PrimaryOwner,
}

/// Tool behavior hints sent to MCP clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToolAnnotationsSpec {
    /// Tool does not modify state.
    pub read_only: bool,
    /// Tool may perform destructive updates.
    pub destructive: bool,
    /// Repeated identical calls have no additional effect.
    pub idempotent: bool,
}

/// One catalog entry.
#[derive(Debug, Clone)]
pub struct ToolSpec {
    /// Unique underscore-separated tool name.
    pub name: &'static str,
    /// Human/model-readable description.
    pub description: &'static str,
    /// Closed JSON Schema for the arguments object.
    pub input_schema: Value,
    /// Behavior annotations.
    pub annotations: ToolAnnotationsSpec,
    /// Authorization scope.
    pub scope: Scope,
}

fn schema(properties: Value, required: &[&str]) -> Value {
    let mut object = json!({
        "type": "object",
        "properties": properties,
        "additionalProperties": false,
    });
    if !required.is_empty() {
        object["required"] = json!(required);
    }
    object
}

fn uuid_prop() -> Value {
    json!({ "type": "string", "format": "uuid" })
}

fn decimal_prop() -> Value {
    json!({ "type": "string", "pattern": "^-?[0-9]+(\\.[0-9]+)?$" })
}

fn date_prop() -> Value {
    json!({ "type": "string", "pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}$" })
}

fn timestamp_prop() -> Value {
    json!({ "type": "string", "minLength": 1 })
}

fn limit_prop() -> Value {
    json!({ "type": "integer", "minimum": 1, "maximum": 200 })
}

fn offset_prop() -> Value {
    json!({ "type": "integer", "minimum": 0 })
}

fn string_prop(max_length: u32) -> Value {
    json!({ "type": "string", "minLength": 1, "maxLength": max_length })
}

fn read_annotations() -> ToolAnnotationsSpec {
    ToolAnnotationsSpec {
        read_only: true,
        destructive: false,
        idempotent: true,
    }
}

fn write_annotations(destructive: bool, idempotent: bool) -> ToolAnnotationsSpec {
    ToolAnnotationsSpec {
        read_only: false,
        destructive,
        idempotent,
    }
}

fn spec(
    name: &'static str,
    description: &'static str,
    input_schema: Value,
    annotations: ToolAnnotationsSpec,
    scope: Scope,
) -> ToolSpec {
    ToolSpec {
        name,
        description,
        input_schema,
        annotations,
        scope,
    }
}

fn subject_properties() -> Value {
    json!({
        "subject": { "type": "string", "enum": ["asset", "issuer", "portfolio"] },
        "subject_id": uuid_prop(),
    })
}

fn build_catalog() -> Vec<ToolSpec> {
    let pagination = json!({
        "limit": limit_prop(),
        "offset": offset_prop(),
    });

    vec![
        // Data dictionary.
        spec(
            "data_dictionary_schema_get",
            "Return the canonical system data-dictionary JSON Schema.",
            schema(json!({}), &[]),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "data_dictionary_fact_types_list",
            "List fact types, their fields, subjects, and supported sources.",
            schema(json!({}), &[]),
            read_annotations(),
            Scope::Authenticated,
        ),
        // Domain entities.
        spec(
            "asset_search",
            "Search assets by display name or identifier.",
            schema(
                json!({
                    "q": { "type": "string", "maxLength": 200 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 50 },
                }),
                &[],
            ),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "asset_get",
            "Fetch one asset by id.",
            schema(json!({ "asset_id": uuid_prop() }), &["asset_id"]),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "portfolio_get",
            "Fetch a portfolio and its direct child portfolios.",
            schema(json!({ "portfolio_id": uuid_prop() }), &["portfolio_id"]),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "position_list",
            "List materialized positions for a portfolio with bounded pagination.",
            schema(
                json!({
                    "portfolio_id": uuid_prop(),
                    "limit": limit_prop(),
                    "offset": offset_prop(),
                }),
                &["portfolio_id"],
            ),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "portfolio_events_list",
            "List portfolio events across all portfolios or one portfolio, newest first.",
            schema(
                json!({
                    "portfolio_id": uuid_prop(),
                    "limit": limit_prop(),
                    "offset": offset_prop(),
                }),
                &[],
            ),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "issuer_list",
            "List issuers with bounded pagination.",
            schema(pagination.clone(), &[]),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "rule_list",
            "List rules, optionally filtered by portfolio and category.",
            schema(
                json!({
                    "portfolio_id": uuid_prop(),
                    "category": { "type": "string", "maxLength": 100 },
                    "limit": limit_prop(),
                    "offset": offset_prop(),
                }),
                &[],
            ),
            read_annotations(),
            Scope::Authenticated,
        ),
        // Market data.
        spec(
            "market_data_sources_list",
            "List configured market-data sources and their capabilities.",
            schema(json!({}), &[]),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "market_data_history_list",
            "List the caller's market-data load history with bounded pagination.",
            schema(pagination.clone(), &[]),
            read_annotations(),
            Scope::Owner,
        ),
        spec(
            "market_data_lookup",
            "Look up ticker or company-name matches across enabled sources.",
            schema(
                json!({
                    "query": string_prop(200),
                    "limit": { "type": "integer", "minimum": 1, "maximum": 50 },
                }),
                &["query"],
            ),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "market_data_source_connect_start",
            "Start Charles Schwab OAuth authorization and return the authorize URL/state.",
            schema(
                json!({
                    "provider": { "type": "string", "enum": ["charles_schwab"] },
                }),
                &["provider"],
            ),
            write_annotations(false, false),
            Scope::PrimaryOwner,
        ),
        spec(
            "market_data_source_connect_complete",
            "Complete Charles Schwab authorization using the pasted final redirect URL.",
            schema(
                json!({
                    "provider": { "type": "string", "enum": ["charles_schwab"] },
                    "redirect_url": string_prop(4096),
                }),
                &["provider", "redirect_url"],
            ),
            write_annotations(false, false),
            Scope::PrimaryOwner,
        ),
        spec(
            "market_data_source_disconnect",
            "Disconnect stored Charles Schwab authorization (does not touch market data).",
            schema(
                json!({
                    "provider": { "type": "string", "enum": ["charles_schwab"] },
                }),
                &["provider"],
            ),
            write_annotations(true, true),
            Scope::PrimaryOwner,
        ),
        spec(
            "charles_schwab_accounts_list",
            "List linked Charles Schwab brokerage accounts with balances and positions.",
            schema(json!({}), &[]),
            read_annotations(),
            Scope::PrimaryOwner,
        ),
        spec(
            "charles_schwab_transactions_list",
            "List Charles Schwab account transactions across all linked accounts or one account.",
            schema(
                json!({
                    "account_number": { "type": "string", "minLength": 1, "maxLength": 32 },
                    "start_date": date_prop(),
                    "end_date": date_prop(),
                }),
                &["start_date", "end_date"],
            ),
            read_annotations(),
            Scope::PrimaryOwner,
        ),
        // Temporal facts.
        spec(
            "temporal_fact_get",
            "Read one bitemporal fact at an optional valid time and knowledge cutoff.",
            schema(
                {
                    let mut properties = subject_properties();
                    properties["fact_type"] = json!(string_prop(100));
                    properties["valid_at"] = timestamp_prop();
                    properties["known_at"] = timestamp_prop();
                    properties
                },
                &["subject", "subject_id", "fact_type"],
            ),
            read_annotations(),
            Scope::Authenticated,
        ),
        spec(
            "temporal_fact_history",
            "List every knowledge revision of one fact at a valid instant.",
            schema(
                {
                    let mut properties = subject_properties();
                    properties["fact_type"] = json!(string_prop(100));
                    properties["valid_at"] = timestamp_prop();
                    properties["limit"] = limit_prop();
                    properties["offset"] = offset_prop();
                    properties
                },
                &["subject", "subject_id", "fact_type"],
            ),
            read_annotations(),
            Scope::Authenticated,
        ),
        // Documents (hybrid RAG search).
        spec(
            "documents_search",
            "Search the caller's indexed documents with hybrid BM25 keyword and semantic retrieval. Returns cited passages and retrieval diagnostics; answer document questions only from returned evidence and abstain when insufficient.",
            schema(
                json!({
                    "query": string_prop(2000),
                    "limit": { "type": "integer", "minimum": 1, "maximum": 20 },
                    "rerank": { "type": "boolean" },
                    "filters": {
                        "type": "object",
                        "properties": {
                            "document_family": { "type": "string", "maxLength": 100 },
                            "fund_code": { "type": "string", "maxLength": 100 },
                            "date_from": date_prop(),
                            "date_to": date_prop(),
                            "tax_year": { "type": "integer", "minimum": 1900, "maximum": 2100 },
                            "source_kind": { "type": "string", "enum": ["import_file", "bx_document"] }
                        },
                        "additionalProperties": false
                    }
                }),
                &["query"],
            ),
            read_annotations(),
            Scope::Owner,
        ),
        // Imports.
        spec(
            "imports_session_list",
            "List the caller's import sessions with bounded pagination.",
            schema(pagination.clone(), &[]),
            read_annotations(),
            Scope::Owner,
        ),
        spec(
            "imports_session_preview",
            "Read the staged preview of one caller-owned import session.",
            schema(json!({ "session_id": uuid_prop() }), &["session_id"]),
            read_annotations(),
            Scope::Owner,
        ),
        // BX Wealth portfolios.
        spec(
            "bx_wealth_portfolio_hierarchy",
            "Read the unified three-root portfolio tree at a selected date.",
            schema(
                json!({
                    "as_of": { "type": "string", "minLength": 1 },
                    "known_as_of": { "type": "string", "minLength": 1 },
                }),
                &[],
            ),
            read_annotations(),
            Scope::Owner,
        ),
        spec(
            "bx_wealth_portfolio_detail",
            "Read one portfolio node and its descendant subtree at a selected date.",
            schema(
                json!({
                    "portfolio_id": uuid_prop(),
                    "as_of": { "type": "string", "minLength": 1 },
                    "known_as_of": { "type": "string", "minLength": 1 },
                }),
                &["portfolio_id"],
            ),
            read_annotations(),
            Scope::Owner,
        ),
        // Portfolio allocations.
        spec(
            "portfolio_allocation_targets_list",
            "List the caller's available allocation portfolios.",
            schema(json!({}), &[]),
            read_annotations(),
            Scope::Owner,
        ),
        // Automation.
        spec(
            "automation_flow_list",
            "List the caller's automation flows with bounded pagination.",
            schema(
                json!({
                    "status": { "type": "string", "maxLength": 50 },
                    "search": { "type": "string", "maxLength": 200 },
                    "limit": limit_prop(),
                    "offset": offset_prop(),
                }),
                &[],
            ),
            read_annotations(),
            Scope::Owner,
        ),
        spec(
            "automation_flow_get",
            "Read one caller-owned automation flow and its draft.",
            schema(json!({ "flow_id": uuid_prop() }), &["flow_id"]),
            read_annotations(),
            Scope::Owner,
        ),
        spec(
            "automation_run_list",
            "List the caller's automation runs with bounded pagination.",
            schema(pagination.clone(), &[]),
            read_annotations(),
            Scope::Owner,
        ),
        // Write tools.
        spec(
            "portfolio_transfer_create",
            "Move a positive quantity of an asset between two portfolios.",
            schema(
                json!({
                    "portfolio_id": uuid_prop(),
                    "asset_id": uuid_prop(),
                    "to_portfolio_id": uuid_prop(),
                    "quantity": decimal_prop(),
                    "effective_date": date_prop(),
                }),
                &[
                    "portfolio_id",
                    "asset_id",
                    "to_portfolio_id",
                    "quantity",
                    "effective_date",
                ],
            ),
            write_annotations(false, false),
            Scope::PrimaryOwner,
        ),
        spec(
            "temporal_fact_append",
            "Append a typed bitemporal fact for a subject.",
            schema(
                {
                    let mut properties = subject_properties();
                    properties["fact_type"] = json!(string_prop(100));
                    properties["value"] = json!({ "type": "object" });
                    properties["valid_at"] = timestamp_prop();
                    properties["source"] = json!(string_prop(200));
                    properties
                },
                &[
                    "subject",
                    "subject_id",
                    "fact_type",
                    "value",
                    "valid_at",
                    "source",
                ],
            ),
            write_annotations(false, false),
            Scope::Authenticated,
        ),
        spec(
            "temporal_fact_retract",
            "Retract a bitemporal fact at a valid instant.",
            schema(
                {
                    let mut properties = subject_properties();
                    properties["fact_type"] = json!(string_prop(100));
                    properties["valid_at"] = timestamp_prop();
                    properties["source"] = json!(string_prop(200));
                    properties["reason"] = json!(string_prop(500));
                    properties
                },
                &[
                    "subject",
                    "subject_id",
                    "fact_type",
                    "valid_at",
                    "source",
                    "reason",
                ],
            ),
            write_annotations(true, false),
            Scope::Authenticated,
        ),
        spec(
            "imports_session_commit",
            "Commit one ready caller-owned import session.",
            schema(json!({ "session_id": uuid_prop() }), &["session_id"]),
            write_annotations(false, true),
            Scope::Owner,
        ),
        spec(
            "imports_session_discard",
            "Discard one caller-owned import session.",
            schema(json!({ "session_id": uuid_prop() }), &["session_id"]),
            write_annotations(true, true),
            Scope::Owner,
        ),
        spec(
            "automation_flow_create",
            "Create an empty automation flow owned by the caller.",
            schema(
                json!({
                    "name": string_prop(200),
                    "description": { "type": "string", "maxLength": 4000 },
                    "tags": {
                        "type": "array",
                        "items": { "type": "string", "maxLength": 50 },
                        "maxItems": 50,
                    },
                }),
                &["name"],
            ),
            write_annotations(false, false),
            Scope::Owner,
        ),
    ]
}

static CATALOG: LazyLock<Vec<ToolSpec>> = LazyLock::new(build_catalog);

/// Returns the complete registered catalog in stable order.
pub fn all() -> &'static [ToolSpec] {
    &CATALOG
}

/// Looks up one tool by exact name.
pub fn get(name: &str) -> Option<&'static ToolSpec> {
    CATALOG.iter().find(|spec| spec.name == name)
}

/// Converts the catalog to MCP `Tool` descriptors for `tools/list`.
pub fn mcp_tools() -> Vec<Tool> {
    CATALOG
        .iter()
        .map(|spec| {
            let schema = spec.input_schema.as_object().cloned().unwrap_or_default();
            let mut tool = Tool::new(
                Cow::Borrowed(spec.name),
                Cow::Borrowed(spec.description),
                std::sync::Arc::new(schema),
            );
            let annotations = ToolAnnotations::new()
                .read_only(spec.annotations.read_only)
                .destructive(spec.annotations.destructive)
                .idempotent(spec.annotations.idempotent);
            tool.annotations = Some(annotations);
            tool
        })
        .collect()
}
