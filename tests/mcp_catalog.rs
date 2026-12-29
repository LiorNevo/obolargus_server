//! Catalog contract tests for the extracted MCP service.

use std::collections::BTreeSet;

use obolargus_server::mcp::catalog;
use serde_json::Value;

const EXPECTED_TOOLS: &[&str] = &[
    "data_dictionary_schema_get",
    "data_dictionary_fact_types_list",
    "asset_search",
    "asset_get",
    "portfolio_get",
    "position_list",
    "issuer_list",
    "rule_list",
    "market_data_sources_list",
    "market_data_history_list",
    "market_data_lookup",
    "market_data_source_connect_start",
    "market_data_source_connect_complete",
    "market_data_source_disconnect",
    "charles_schwab_accounts_list",
    "charles_schwab_transactions_list",
    "portfolio_events_list",
    "temporal_fact_get",
    "temporal_fact_history",
    "documents_search",
    "imports_session_list",
    "imports_session_preview",
    "bx_wealth_portfolio_hierarchy",
    "bx_wealth_portfolio_detail",
    "portfolio_allocation_targets_list",
    "automation_flow_list",
    "automation_flow_get",
    "automation_run_list",
    "portfolio_transfer_create",
    "temporal_fact_append",
    "temporal_fact_retract",
    "imports_session_commit",
    "imports_session_discard",
    "automation_flow_create",
];

/// Traceability table: every catalog tool names one success and one failure
/// test function in the MCP test suite.
const TOOL_TEST_COVERAGE: &[(&str, &str, &str)] = &[
    (
        "data_dictionary_schema_get",
        "read_reference_tools_succeed",
        "read_reference_failures",
    ),
    (
        "data_dictionary_fact_types_list",
        "read_reference_tools_succeed",
        "read_reference_failures",
    ),
    (
        "asset_search",
        "read_reference_tools_succeed",
        "read_reference_failures",
    ),
    (
        "asset_get",
        "read_reference_tools_succeed",
        "read_reference_failures",
    ),
    (
        "portfolio_get",
        "read_reference_tools_succeed",
        "read_reference_failures",
    ),
    (
        "position_list",
        "read_reference_tools_succeed",
        "read_reference_failures",
    ),
    (
        "issuer_list",
        "read_reference_tools_succeed",
        "read_reference_failures",
    ),
    (
        "rule_list",
        "read_reference_tools_succeed",
        "read_reference_failures",
    ),
    (
        "market_data_sources_list",
        "read_data_tools_succeed",
        "read_data_failures",
    ),
    (
        "market_data_history_list",
        "read_data_tools_succeed",
        "read_data_failures",
    ),
    (
        "market_data_lookup",
        "read_data_tools_succeed",
        "read_data_failures",
    ),
    (
        "temporal_fact_get",
        "read_data_tools_succeed",
        "read_data_failures",
    ),
    (
        "temporal_fact_history",
        "read_data_tools_succeed",
        "read_data_failures",
    ),
    (
        "documents_search",
        "documents_search_succeeds",
        "documents_search_fails",
    ),
    (
        "imports_session_list",
        "read_owned_tools_succeed",
        "read_owned_failures",
    ),
    (
        "imports_session_preview",
        "read_owned_tools_succeed",
        "read_owned_failures",
    ),
    (
        "bx_wealth_portfolio_hierarchy",
        "read_owned_tools_succeed",
        "read_owned_failures",
    ),
    (
        "bx_wealth_portfolio_detail",
        "read_owned_tools_succeed",
        "read_owned_failures",
    ),
    (
        "portfolio_allocation_targets_list",
        "read_owned_tools_succeed",
        "read_owned_failures",
    ),
    (
        "automation_flow_list",
        "read_owned_tools_succeed",
        "read_owned_failures",
    ),
    (
        "automation_flow_get",
        "read_owned_tools_succeed",
        "read_owned_failures",
    ),
    (
        "automation_run_list",
        "read_owned_tools_succeed",
        "read_owned_failures",
    ),
    (
        "portfolio_transfer_create",
        "write_tools_succeed",
        "write_tool_failures",
    ),
    (
        "temporal_fact_append",
        "write_tools_succeed",
        "write_tool_failures",
    ),
    (
        "temporal_fact_retract",
        "write_tools_succeed",
        "write_tool_failures",
    ),
    (
        "imports_session_commit",
        "write_tools_succeed",
        "write_tool_failures",
    ),
    (
        "imports_session_discard",
        "write_tools_succeed",
        "write_tool_failures",
    ),
    (
        "automation_flow_create",
        "write_tools_succeed",
        "write_tool_failures",
    ),
    (
        "market_data_source_connect_start",
        "mcp_connection_tools_succeed",
        "mcp_connection_tools_fail",
    ),
    (
        "market_data_source_connect_complete",
        "mcp_connection_tools_succeed",
        "mcp_connection_tools_fail",
    ),
    (
        "market_data_source_disconnect",
        "mcp_connection_tools_succeed",
        "mcp_connection_tools_fail",
    ),
    (
        "charles_schwab_accounts_list",
        "mcp_account_tools_succeed",
        "mcp_account_tools_fail",
    ),
    (
        "charles_schwab_transactions_list",
        "mcp_account_tools_succeed",
        "mcp_account_tools_fail",
    ),
    (
        "portfolio_events_list",
        "read_data_tools_succeed",
        "read_data_failures",
    ),
];

#[test]
fn catalog_has_exact_unique_names_and_domains() {
    let specs = catalog::all();
    let names: BTreeSet<&str> = specs.iter().map(|spec| spec.name).collect();
    let expected: BTreeSet<&str> = EXPECTED_TOOLS.iter().copied().collect();
    assert_eq!(names, expected, "catalog names drifted");
    assert_eq!(specs.len(), EXPECTED_TOOLS.len());
    for spec in specs {
        assert!(
            !spec.name.is_empty()
                && spec
                    .name
                    .chars()
                    .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_'),
            "invalid tool name {}",
            spec.name
        );
        assert!(!spec.description.trim().is_empty());
    }

    let prefixes = [
        "data_dictionary_",
        "asset_",
        "portfolio_get",
        "position_",
        "issuer_",
        "rule_",
        "market_data_",
        "temporal_",
        "documents_",
        "imports_",
        "bx_wealth_",
        "portfolio_allocation_",
        "automation_",
        "charles_schwab_",
    ];
    for prefix in prefixes {
        assert!(
            specs.iter().any(|spec| spec.name.starts_with(prefix)),
            "missing domain coverage for prefix {prefix}"
        );
    }
}

#[test]
fn every_schema_is_closed_object_with_declared_required_fields() {
    for spec in catalog::all() {
        let schema = &spec.input_schema;
        assert_eq!(schema["type"], "object", "{} schema type", spec.name);
        assert_eq!(
            schema["additionalProperties"],
            Value::Bool(false),
            "{} must reject extra arguments",
            spec.name
        );
        let properties = schema["properties"]
            .as_object()
            .unwrap_or_else(|| panic!("{} missing properties", spec.name));
        if let Some(required) = schema["required"].as_array() {
            for field in required {
                let field = field.as_str().expect("required field string");
                assert!(
                    properties.contains_key(field),
                    "{} requires undeclared field {field}",
                    spec.name
                );
            }
        }
        jsonschema::validator_for(schema)
            .unwrap_or_else(|error| panic!("{} has invalid schema: {error}", spec.name));
    }
}

#[test]
fn annotations_match_read_and_write_classification() {
    let tools = catalog::mcp_tools();
    assert_eq!(tools.len(), EXPECTED_TOOLS.len());
    for (spec, tool) in catalog::all().iter().zip(tools.iter()) {
        assert_eq!(tool.name.as_ref(), spec.name);
        let annotations = tool.annotations.as_ref().expect("annotations present");
        assert_eq!(annotations.read_only_hint, Some(spec.annotations.read_only));
        assert_eq!(
            annotations.destructive_hint,
            Some(spec.annotations.destructive)
        );
        assert_eq!(
            annotations.idempotent_hint,
            Some(spec.annotations.idempotent)
        );
        let write_tool = matches!(
            spec.name,
            "portfolio_transfer_create"
                | "temporal_fact_append"
                | "temporal_fact_retract"
                | "imports_session_commit"
                | "imports_session_discard"
                | "automation_flow_create"
                | "market_data_source_connect_start"
                | "market_data_source_connect_complete"
                | "market_data_source_disconnect"
        );
        assert_eq!(
            spec.annotations.read_only, !write_tool,
            "unexpected read-only classification for {}",
            spec.name
        );
        assert!(
            tool.description
                .as_ref()
                .is_some_and(|description| !description.is_empty())
        );
    }
}

#[test]
fn every_tool_has_success_and_failure_test_coverage() {
    let covered: BTreeSet<&str> = TOOL_TEST_COVERAGE
        .iter()
        .map(|(tool, _, _)| *tool)
        .collect();
    let expected: BTreeSet<&str> = EXPECTED_TOOLS.iter().copied().collect();
    assert_eq!(covered, expected, "tool test coverage table drifted");
    for (tool, success, failure) in TOOL_TEST_COVERAGE {
        assert!(!tool.is_empty() && !success.is_empty() && !failure.is_empty());
    }
    // Verify the referenced test functions exist in the test sources.
    let sources = [
        include_str!("mcp_read_reference.rs"),
        include_str!("mcp_read_data.rs"),
        include_str!("mcp_read_owned.rs"),
        include_str!("mcp_documents_search.rs"),
        include_str!("mcp_write_tools.rs"),
        include_str!("mcp_market_data_connection.rs"),
    ]
    .join("\n");
    for (_, success, failure) in TOOL_TEST_COVERAGE {
        assert!(
            sources.contains(&format!("fn {success}")),
            "referenced success test {success} is missing"
        );
        assert!(
            sources.contains(&format!("fn {failure}")),
            "referenced failure test {failure} is missing"
        );
    }
}
