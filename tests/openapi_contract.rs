//! OpenAPI document validity, inventory and drift tests (US3).
//!
//! The document is generated from the same `routes!` registrations the server
//! serves. These assertions pin the public contract so an operation cannot be
//! removed, an undocumented endpoint cannot appear, and the mount-relative
//! server URL cannot regress.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use obolargus_server::openapi_document;

/// The exact public operation inventory. Documentation and redirect routes
/// are intentionally excluded.
const EXPECTED_OPERATIONS: &[(&str, &str)] = &[
    ("get", "/health"),
    ("post", "/api/auth/login"),
    ("post", "/api/auth/refresh"),
    ("get", "/api/assets"),
    ("get", "/api/domain/schema"),
    ("get", "/api/market-data/sources"),
    ("post", "/api/market-data/refresh"),
    ("get", "/api/market-data/lookup"),
    ("post", "/api/market-data/reconcile"),
    ("post", "/api/market-data/load"),
    ("post", "/api/market-data/load-range"),
    ("post", "/api/market-data/load-range/async"),
    ("post", "/api/market-data/history-load"),
    ("get", "/api/market-data/assets/{asset_id}/coverage"),
    ("get", "/api/market-data/calendars"),
    ("get", "/api/market-data/calendars/{mic}"),
    ("get", "/api/market-data/calendars/{mic}/export"),
    ("put", "/api/market-data/calendars/{mic}"),
    ("post", "/api/market-data/calendars/{mic}/retire"),
    ("get", "/api/market-data/calendar-assignments"),
    ("post", "/api/market-data/calendar-assignments"),
    ("delete", "/api/market-data/calendar-assignments/{id}"),
    ("get", "/api/data-load/domains"),
    ("get", "/api/data-load/sources"),
    ("get", "/api/data-load/providers/charles_schwab/connection"),
    (
        "post",
        "/api/data-load/providers/charles_schwab/connection/start",
    ),
    (
        "post",
        "/api/data-load/providers/charles_schwab/connection/complete",
    ),
    (
        "delete",
        "/api/data-load/providers/charles_schwab/connection",
    ),
    ("get", "/api/data-load/identifier-search"),
    ("patch", "/api/data-load/sources/{source_id}"),
    ("get", "/api/data-load/history"),
    ("get", "/api/data-load/history/{entry_id}"),
    ("get", "/api/data-load/history/groups/{group_id}/progress"),
    ("post", "/api/data-load/history/groups/{group_id}/stop"),
    ("get", "/api/domain/fact-types"),
    (
        "get",
        "/api/domain/{subject}/{subject_id}/facts/{fact_type}",
    ),
    (
        "post",
        "/api/domain/{subject}/{subject_id}/facts/{fact_type}",
    ),
    (
        "post",
        "/api/domain/{subject}/{subject_id}/facts/{fact_type}/retract",
    ),
    (
        "get",
        "/api/domain/{subject}/{subject_id}/facts/{fact_type}/history",
    ),
    (
        "get",
        "/api/domain/{subject}/{subject_id}/facts/{fact_type}/series",
    ),
    ("delete", "/api/automation/flows/{flow_id}"),
    ("delete", "/api/automation/flows/{flow_id}/context"),
    ("delete", "/api/automation/triggers/{trigger_id}"),
    ("get", "/api/automation/flows"),
    ("get", "/api/automation/flows/{flow_id}"),
    ("get", "/api/automation/flows/{flow_id}/audit"),
    ("get", "/api/automation/flows/{flow_id}/context"),
    ("get", "/api/automation/flows/{flow_id}/triggers"),
    ("get", "/api/automation/flows/{flow_id}/versions"),
    (
        "get",
        "/api/automation/flows/{flow_id}/versions/{version_number}",
    ),
    (
        "get",
        "/api/automation/flows/{flow_id}/versions/{version_number}/export",
    ),
    ("get", "/api/automation/node-types"),
    ("get", "/api/automation/runs"),
    ("get", "/api/automation/runs/{run_id}"),
    ("get", "/api/automation/runs/{run_id}/events"),
    ("get", "/api/automation/runs/{run_id}/logs"),
    ("get", "/api/automation/runs/{run_id}/messages"),
    ("get", "/api/automation/runs/{run_id}/nodes/{node_id}"),
    ("get", "/api/automation/templates"),
    ("get", "/api/automation/templates/{template_id}"),
    ("patch", "/api/automation/flows/{flow_id}"),
    ("patch", "/api/automation/triggers/{trigger_id}"),
    ("post", "/api/automation/flows"),
    ("post", "/api/automation/flows/{flow_id}/archive"),
    ("post", "/api/automation/flows/{flow_id}/import"),
    ("post", "/api/automation/flows/{flow_id}/publish"),
    ("post", "/api/automation/flows/{flow_id}/restore"),
    ("post", "/api/automation/flows/{flow_id}/runs"),
    ("post", "/api/automation/flows/{flow_id}/triggers"),
    ("post", "/api/automation/flows/{flow_id}/validate"),
    (
        "post",
        "/api/automation/flows/{flow_id}/versions/{version_number}/archive",
    ),
    ("post", "/api/automation/runs/{run_id}/cancel"),
    ("post", "/api/automation/runs/{run_id}/retry"),
    ("post", "/api/automation/triggers/{trigger_id}/invoke"),
    ("put", "/api/automation/flows/{flow_id}/draft"),
    ("post", "/api/morpheus/conversations"),
    (
        "post",
        "/api/morpheus/conversations/{conversation_id}/compact",
    ),
    (
        "get",
        "/api/morpheus/conversations/{conversation_id}/compactions",
    ),
    ("get", "/api/morpheus/compactions/{compaction_id}"),
    ("post", "/api/morpheus/compactions/{compaction_id}/stop"),
    ("get", "/api/morpheus/conversations"),
    ("get", "/api/morpheus/conversations/{conversation_id}"),
    ("patch", "/api/morpheus/conversations/{conversation_id}"),
    ("delete", "/api/morpheus/conversations/{conversation_id}"),
    (
        "get",
        "/api/morpheus/conversations/{conversation_id}/messages",
    ),
    (
        "post",
        "/api/morpheus/conversations/{conversation_id}/messages",
    ),
    ("get", "/api/morpheus/turns/{turn_id}"),
    ("get", "/api/morpheus/turns/{turn_id}/events"),
    ("post", "/api/morpheus/turns/{turn_id}/stop"),
    ("post", "/api/morpheus/turns/{turn_id}/retry"),
    (
        "post",
        "/api/morpheus/turns/{turn_id}/skill-loads/{load_id}",
    ),
    ("get", "/api/morpheus/status"),
    ("get", "/api/morpheus/tools"),
    ("post", "/api/morpheus/approvals/{approval_id}"),
    ("get", "/api/morpheus/approvals/standing"),
    ("delete", "/api/morpheus/approvals/standing/{approval_id}"),
    ("get", "/api/morpheus/surfaces/catalog"),
    ("post", "/api/morpheus/surfaces/{surface_id}/actions"),
    ("get", "/api/imports"),
    ("post", "/api/imports"),
    ("get", "/api/imports/adapters"),
    ("post", "/api/imports/scan"),
    ("get", "/api/imports/{session_id}"),
    ("post", "/api/imports/{session_id}/files"),
    ("post", "/api/imports/{session_id}/process"),
    ("post", "/api/imports/{session_id}/detect"),
    ("get", "/api/imports/{session_id}/preview"),
    ("patch", "/api/imports/{session_id}/destination"),
    ("post", "/api/imports/{session_id}/decisions"),
    ("post", "/api/imports/{session_id}/mappings"),
    ("post", "/api/imports/{session_id}/commit"),
    ("post", "/api/imports/{session_id}/discard"),
    ("get", "/api/imports/{session_id}/report"),
    ("get", "/api/imports/{session_id}/files/{file_id}/content"),
    ("delete", "/api/imports/{session_id}/files/{file_id}"),
    ("patch", "/api/imports/settings/source-location"),
    ("get", "/api/bx-wealth/status"),
    ("patch", "/api/bx-wealth/corpus-location"),
    ("post", "/api/bx-wealth/organize"),
    ("post", "/api/bx-wealth/imports"),
    ("get", "/api/bx-wealth/imports/{run_id}"),
    ("get", "/api/bx-wealth/datasets"),
    ("get", "/api/bx-wealth/datasets/{dataset_id}"),
    ("get", "/api/bx-wealth/datasets/{dataset_id}/documents"),
    ("get", "/api/bx-wealth/datasets/{dataset_id}/records"),
    ("post", "/api/bx-wealth/datasets/{dataset_id}/decisions"),
    ("post", "/api/bx-wealth/datasets/{dataset_id}/approve"),
    ("post", "/api/bx-wealth/datasets/{dataset_id}/exclude"),
    ("get", "/api/portfolios"),
    ("post", "/api/portfolios"),
    ("get", "/api/portfolios/{portfolio_id}"),
    ("patch", "/api/portfolios/{portfolio_id}"),
    ("post", "/api/portfolios/{portfolio_id}/transfers"),
    ("get", "/api/bx-wealth/documents"),
    ("get", "/api/bx-wealth/documents/{document_id}"),
    ("get", "/api/bx-wealth/documents/{document_id}/content"),
    ("get", "/api/bx-wealth/documents/{document_id}/preview"),
    ("get", "/api/bx-wealth/migrations"),
    ("get", "/api/bx-wealth/migrations/{migration_set_id}"),
    ("get", "/api/bx-wealth/tax"),
    ("get", "/api/bx-wealth/tax/{tax_record_id}"),
    ("post", "/api/documents/search"),
    ("get", "/api/documents/index/status"),
    ("post", "/api/documents/index/reindex"),
    ("post", "/api/documents/index/retry"),
    ("get", "/api/tax/overview"),
    ("post", "/api/tax/archive/ingest"),
    ("get", "/api/tax/baseline/{tax_year}"),
    ("get", "/api/tax/documents"),
    ("get", "/api/tax/documents/{document_id}"),
    (
        "patch",
        "/api/tax/documents/{document_id}/fields/{field_id}",
    ),
    ("post", "/api/tax/pay-slips"),
    ("get", "/api/tax/forecasts"),
    ("post", "/api/tax/forecasts"),
    ("get", "/api/tax/forecasts/{scenario_id}"),
    ("patch", "/api/tax/forecasts/{scenario_id}"),
    ("get", "/api/tax/returns"),
    ("post", "/api/tax/returns"),
    ("get", "/api/tax/returns/{version_id}"),
    ("patch", "/api/tax/returns/{version_id}"),
    ("post", "/api/tax/returns/{version_id}/approve"),
    ("get", "/api/tax/returns/{version_id}/package"),
    ("patch", "/api/tax/review-items/{item_id}"),
];

fn document() -> Value {
    serde_json::to_value(openapi_document()).expect("serialize OpenAPI document")
}

#[test]
fn document_parses_as_openapi_3_1() {
    let document = document();
    let json = serde_json::to_string(&document).expect("document JSON");

    oas3::from_json(&json).expect("document must parse as OpenAPI 3.1");

    assert_eq!(document["openapi"], "3.1.0");
    assert_eq!(document["info"]["title"], "Obolargus API");
    assert!(
        document["info"]["version"]
            .as_str()
            .is_some_and(|version| !version.is_empty()),
        "info.version must be non-empty"
    );
    assert!(
        document["info"]["description"]
            .as_str()
            .is_some_and(|description| description.contains("/swagger-ui/")),
        "info.description must link to the interactive page"
    );
}

#[test]
fn document_has_the_exact_operation_inventory() {
    let document = document();
    let paths = document["paths"].as_object().expect("paths object");

    let mut documented = BTreeSet::new();
    for (path, item) in paths {
        for method in [
            "get", "post", "put", "patch", "delete", "head", "options", "trace",
        ] {
            if item.get(method).is_some() {
                documented.insert((method.to_string(), path.clone()));
            }
        }
    }

    let expected: BTreeSet<(String, String)> = EXPECTED_OPERATIONS
        .iter()
        .map(|(method, path)| ((*method).to_string(), (*path).to_string()))
        .collect();

    assert_eq!(documented, expected, "documented operations drifted");
}

#[test]
fn document_uses_the_mount_relative_server_url() {
    let document = document();

    // `../..` cancels the `/swagger-ui/` page segment. Directly this becomes
    // `/`, and through the gateway it becomes `/obolargus/`, so operation paths
    // resolve to `/api/...` and `/obolargus/api/...` respectively.
    assert_eq!(document["servers"], json!([{ "url": "../.." }]));

    let serialized = serde_json::to_string(&document).expect("document JSON");
    assert!(
        !serialized.contains("http://") && !serialized.contains("https://"),
        "document must not contain absolute URLs: {serialized}"
    );
    assert!(
        !serialized.contains(":8000") && !serialized.contains("127.0.0.1"),
        "document must not contain internal host/port values"
    );
}

#[test]
fn operations_carry_tags_summaries_and_documented_statuses() {
    let document = document();
    let paths = document["paths"].as_object().expect("paths object");

    for (method, path) in EXPECTED_OPERATIONS {
        let operation = &paths[*path][*method];
        assert!(
            operation.is_object(),
            "missing operation {method} {path} in document"
        );

        let tags = operation["tags"].as_array().expect("operation tags");
        assert!(
            tags.iter().any(|tag| tag == "health"
                || tag == "auth"
                || tag == "market-data"
                || tag == "temporal"
                || tag == "domain"
                || tag == "data-dictionary"
                || tag == "data-load"
                || tag == "automation"
                || tag == "morpheus"
                || tag == "bx-wealth"
                || tag == "portfolios"
                || tag == "imports"
                || tag == "documents"
                || tag == "tax"),
            "{method} {path} must carry a known tag"
        );
        assert!(
            operation["summary"]
                .as_str()
                .is_some_and(|summary| !summary.is_empty()),
            "{method} {path} must have a non-empty summary"
        );

        let responses = operation["responses"]
            .as_object()
            .expect("operation responses");
        let statuses: BTreeSet<&str> = responses.keys().map(String::as_str).collect();

        // Morpheus documents JSON responses; status sets are handler-specific.
        if path.starts_with("/api/morpheus/") {
            let expected: BTreeSet<&str> = match (*method, *path) {
                ("post", "/api/morpheus/conversations") => {
                    ["200", "201", "400"].into_iter().collect()
                }
                ("get", "/api/morpheus/conversations") => ["200", "503"].into_iter().collect(),
                ("get", "/api/morpheus/conversations/{conversation_id}") => {
                    ["200", "404"].into_iter().collect()
                }
                ("patch", "/api/morpheus/conversations/{conversation_id}") => {
                    ["200", "400"].into_iter().collect()
                }
                ("delete", "/api/morpheus/conversations/{conversation_id}") => {
                    ["204", "404"].into_iter().collect()
                }
                ("get", "/api/morpheus/conversations/{conversation_id}/messages") => {
                    ["200", "404"].into_iter().collect()
                }
                ("post", "/api/morpheus/conversations/{conversation_id}/messages") => {
                    ["202", "400", "409", "413"].into_iter().collect()
                }
                ("post", "/api/morpheus/conversations/{conversation_id}/compact") => {
                    ["202", "400", "404", "409", "503"].into_iter().collect()
                }
                ("get", "/api/morpheus/conversations/{conversation_id}/compactions") => {
                    ["200", "404"].into_iter().collect()
                }
                ("get", "/api/morpheus/compactions/{compaction_id}") => {
                    ["200", "404"].into_iter().collect()
                }
                ("post", "/api/morpheus/compactions/{compaction_id}/stop") => {
                    ["200", "404"].into_iter().collect()
                }
                ("post", "/api/morpheus/turns/{turn_id}/skill-loads/{load_id}") => {
                    ["200", "400", "404", "409", "413", "422"]
                        .into_iter()
                        .collect()
                }
                ("get", "/api/morpheus/turns/{turn_id}") => ["200", "404"].into_iter().collect(),
                ("get", "/api/morpheus/turns/{turn_id}/events") => {
                    ["200", "404"].into_iter().collect()
                }
                ("post", "/api/morpheus/turns/{turn_id}/stop") => {
                    ["200", "404"].into_iter().collect()
                }
                ("post", "/api/morpheus/turns/{turn_id}/retry") => {
                    ["202", "409"].into_iter().collect()
                }
                ("post", "/api/morpheus/approvals/{approval_id}") => {
                    ["200", "400", "409"].into_iter().collect()
                }
                ("get", "/api/morpheus/approvals/standing") => ["200", "503"].into_iter().collect(),
                ("delete", "/api/morpheus/approvals/standing/{approval_id}") => {
                    ["204", "404"].into_iter().collect()
                }
                ("get", "/api/morpheus/surfaces/catalog") => ["200", "503"].into_iter().collect(),
                ("post", "/api/morpheus/surfaces/{surface_id}/actions") => {
                    ["202", "400", "404", "409"].into_iter().collect()
                }
                _ => ["200", "503"].into_iter().collect(),
            };
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            let bodyless = *method == "delete" || path.ends_with("/events");
            if !bodyless {
                let success = if statuses.contains("201") {
                    "201"
                } else if statuses.contains("202") {
                    "202"
                } else {
                    "200"
                };
                assert!(
                    responses[success]["content"]["application/json"].is_object(),
                    "{method} {path} must document a JSON success body"
                );
            }
            for status in expected.iter().filter(|status| {
                **status != "200" && **status != "201" && **status != "202" && **status != "204"
            }) {
                assert!(
                    responses[*status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON error envelope"
                );
            }
            continue;
        }

        // Asset search is an additive JSON read with its own status set.
        if *path == "/api/assets" {
            let expected: BTreeSet<&str> = ["200", "400", "500"].into_iter().collect();
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            for status in &expected {
                assert!(
                    responses[*status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON body"
                );
            }
            continue;
        }

        // The Data Load surface uses a JSON error envelope and its own status
        // set, distinct from the legacy market-data text/plain surface.
        if path.starts_with("/api/data-load/") {
            let expected: BTreeSet<&str> = match (*method, *path) {
                ("get", "/api/data-load/domains") => ["200"].into_iter().collect(),
                ("get", "/api/data-load/sources") => ["200", "400"].into_iter().collect(),
                ("get", "/api/data-load/providers/charles_schwab/connection") => {
                    ["200", "401"].into_iter().collect()
                }
                ("post", "/api/data-load/providers/charles_schwab/connection/start") => {
                    ["200", "401", "403", "503"].into_iter().collect()
                }
                ("post", "/api/data-load/providers/charles_schwab/connection/complete") => {
                    ["200", "400", "401", "403", "502", "503"]
                        .into_iter()
                        .collect()
                }
                ("delete", "/api/data-load/providers/charles_schwab/connection") => {
                    ["200", "401", "403", "503"].into_iter().collect()
                }
                ("patch", "/api/data-load/sources/{source_id}") => {
                    ["200", "400", "403", "404", "409", "500", "503"]
                        .into_iter()
                        .collect()
                }
                ("get", "/api/data-load/identifier-search") => {
                    ["200", "400", "500", "503"].into_iter().collect()
                }
                ("get", "/api/data-load/history") => ["200", "400", "503"].into_iter().collect(),
                ("get", "/api/data-load/history/{entry_id}") => {
                    ["200", "400", "404", "503"].into_iter().collect()
                }
                ("post", "/api/data-load/history/groups/{group_id}/stop") => {
                    ["200", "400", "503"].into_iter().collect()
                }
                _ => ["200", "400", "503"].into_iter().collect(),
            };
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            assert!(
                responses["200"]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON success body"
            );
            for status in expected.iter().filter(|status| **status != "200") {
                assert!(
                    responses[*status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON error envelope"
                );
            }
            continue;
        }

        // Automation operations document their success response and a small
        // JSON error set. Validate the success body and envelope shape rather
        // than pinning every handler-specific status combination.
        if path.starts_with("/api/automation/") {
            let success = statuses
                .iter()
                .find(|status| status.starts_with('2'))
                .unwrap_or_else(|| panic!("{method} {path} has no success status"));
            if *success != "204" && !path.ends_with("/events") {
                assert!(
                    responses[*success]["content"]["application/json"].is_object(),
                    "{method} {path} must document a JSON success body"
                );
            }
            for status in statuses.iter().filter(|status| !status.starts_with('2')) {
                assert!(
                    responses[*status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON error envelope"
                );
            }
            continue;
        }

        // Import-platform routes document a JSON success body. The content
        // route streams the original file instead.
        if path.starts_with("/api/imports") {
            if path.ends_with("/content") {
                assert!(statuses.contains("200"));
                continue;
            }
            let success = statuses
                .iter()
                .find(|status| status.starts_with('2'))
                .unwrap_or_else(|| panic!("{method} {path} has no success status"));
            assert!(
                responses[*success]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON success body"
            );
            continue;
        }

        // Unified portfolio routes document a JSON success body and preserve
        // the shared JSON error envelope.
        if path.starts_with("/api/portfolios") && !path.ends_with("/transfers") {
            let success = statuses
                .iter()
                .find(|status| status.starts_with('2'))
                .unwrap_or_else(|| panic!("{method} {path} has no success status"));
            assert!(
                responses[*success]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON success body"
            );
            for status in statuses.iter().filter(|status| !status.starts_with('2')) {
                assert!(
                    responses[*status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON error envelope"
                );
            }
            continue;
        }

        // BX Wealth routes use the shared JSON error envelope. The document
        // content route streams the original file rather than JSON.
        if path.starts_with("/api/bx-wealth/") {
            if path.ends_with("/content") {
                assert!(statuses.contains("200"));
                continue;
            }
            let success = statuses
                .iter()
                .find(|status| status.starts_with('2'))
                .unwrap_or_else(|| panic!("{method} {path} has no success status"));
            assert!(
                responses[*success]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON success body"
            );
            continue;
        }

        // Tax routes document JSON success and error envelopes with their
        // own handler-specific status sets.
        if path.starts_with("/api/tax/") {
            let success = statuses
                .iter()
                .find(|status| status.starts_with('2'))
                .unwrap_or_else(|| panic!("{method} {path} has no success status"));
            if *path == "/api/tax/returns/{version_id}/package" {
                assert!(statuses.contains("200"));
                continue;
            }
            assert!(
                responses[*success]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON success body"
            );
            for status in statuses.iter().filter(|status| !status.starts_with('2')) {
                assert!(
                    responses[*status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON error envelope"
                );
            }
            continue;
        }

        // The catalog endpoint is a static read with only success and a
        // no-database failure.
        if *path == "/api/domain/fact-types" {
            let expected: BTreeSet<&str> = ["200", "503"].into_iter().collect();
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            assert!(
                responses["200"]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON success body"
            );
            assert!(
                responses["503"]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON error envelope"
            );
            continue;
        }

        // The system data-dictionary export is a static read with its own
        // schema media type and no database dependency.
        if *path == "/api/domain/schema" {
            let expected: BTreeSet<&str> = ["200", "500"].into_iter().collect();
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            assert!(
                responses["200"]["content"]["application/schema+json"].is_object(),
                "{method} {path} must document a schema+json success body"
            );
            assert!(
                responses["500"]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON error envelope"
            );
            continue;
        }

        // The temporal surface documents a JSON error envelope and uses the
        // contract's status set, which differs from the market-data surface.
        if path.starts_with("/api/domain/") {
            let expected: BTreeSet<&str> = match *method {
                "get" if path.ends_with("/history") => ["200", "404"].into_iter().collect(),
                "get" if path.ends_with("/series") => {
                    ["200", "400", "404", "500"].into_iter().collect()
                }
                "get" => ["200", "400", "404", "410"].into_iter().collect(),
                _ if path.ends_with("/retract") => ["201", "409"].into_iter().collect(),
                _ => ["201", "400", "409"].into_iter().collect(),
            };
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            let success = if *method == "get" { "200" } else { "201" };
            assert!(
                responses[success]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON success body"
            );
            for status in expected.iter().filter(|status| **status != success) {
                assert!(
                    responses[*status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON error envelope"
                );
            }
            continue;
        }

        if *path == "/api/market-data/history-load" {
            let expected: BTreeSet<&str> = ["200", "400", "404", "500", "502", "503"]
                .into_iter()
                .collect();
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            assert!(
                responses["200"]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON success body"
            );
            for status in ["400", "404", "500", "502", "503"] {
                assert!(
                    responses[status]["content"]["text/plain"].is_object(),
                    "{method} {path} {status} must document a text/plain error body"
                );
            }
            continue;
        }

        if *path == "/api/market-data/load-range/async" {
            let expected: BTreeSet<&str> =
                ["202", "400", "409", "429", "503"].into_iter().collect();
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            assert!(
                responses["202"]["content"]["application/json"].is_object(),
                "{method} {path} must document a JSON accepted body"
            );
            for status in ["400", "409", "429", "503"] {
                assert!(
                    responses[status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON error body"
                );
            }
            continue;
        }

        if *path == "/api/auth/login" {
            let expected: BTreeSet<&str> = ["200", "400", "401", "403", "429", "500"]
                .into_iter()
                .collect();
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            for status in expected {
                assert!(
                    responses[status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON body"
                );
            }
            continue;
        }

        if *path == "/api/auth/refresh" {
            let expected: BTreeSet<&str> = ["200", "401"].into_iter().collect();
            assert_eq!(
                statuses, expected,
                "{method} {path} has the wrong documented statuses"
            );
            for status in expected {
                assert!(
                    responses[status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON body"
                );
            }
            continue;
        }

        let (expected, success_status): (BTreeSet<&str>, &str) = match (*method, *path) {
            ("get", "/health") | ("get", "/api/market-data/sources") => {
                (["200"].into_iter().collect(), "200")
            }
            ("get", "/api/market-data/lookup") => (["200", "400"].into_iter().collect(), "200"),
            ("get", "/api/market-data/assets/{asset_id}/coverage") => (
                ["200", "400", "401", "404", "500", "503"]
                    .into_iter()
                    .collect(),
                "200",
            ),
            ("get", "/api/market-data/calendars") => {
                (["200", "401", "500", "503"].into_iter().collect(), "200")
            }
            (
                "get",
                "/api/market-data/calendars/{mic}" | "/api/market-data/calendars/{mic}/export",
            ) => (
                ["200", "401", "404", "500", "503"].into_iter().collect(),
                "200",
            ),
            ("put", "/api/market-data/calendars/{mic}") => (
                ["200", "401", "403", "409", "422", "500", "503"]
                    .into_iter()
                    .collect(),
                "200",
            ),
            ("post", "/api/market-data/calendars/{mic}/retire") => (
                ["200", "401", "403", "404", "409", "500", "503"]
                    .into_iter()
                    .collect(),
                "200",
            ),
            ("get", "/api/market-data/calendar-assignments") => {
                (["200", "401", "500", "503"].into_iter().collect(), "200")
            }
            ("post", "/api/market-data/calendar-assignments") => (
                ["200", "401", "403", "404", "409", "422", "500", "503"]
                    .into_iter()
                    .collect(),
                "200",
            ),
            ("delete", "/api/market-data/calendar-assignments/{id}") => (
                ["200", "401", "403", "404", "500", "503"]
                    .into_iter()
                    .collect(),
                "200",
            ),
            ("post", "/api/market-data/load-range") => (
                [
                    "200", "400", "401", "409", "415", "422", "429", "500", "502", "503",
                ]
                .into_iter()
                .collect(),
                "200",
            ),
            ("post", "/api/market-data/load-range/async") => (
                ["202", "400", "409", "429", "503"].into_iter().collect(),
                "202",
            ),
            ("post", "/api/market-data/load") => (
                ["200", "400", "401", "415", "422", "500", "502", "503"]
                    .into_iter()
                    .collect(),
                "200",
            ),
            ("post", "/api/documents/search") => (
                ["200", "400", "401", "500", "502", "503"]
                    .into_iter()
                    .collect(),
                "200",
            ),
            ("get", "/api/documents/index/status") => (
                ["200", "400", "401", "500", "503"].into_iter().collect(),
                "200",
            ),
            ("post", "/api/documents/index/reindex") => (
                ["202", "400", "401", "403", "404", "500", "503"]
                    .into_iter()
                    .collect(),
                "202",
            ),
            ("post", "/api/documents/index/retry") => (
                ["200", "400", "401", "500", "503"].into_iter().collect(),
                "200",
            ),
            _ => (
                ["200", "400", "401", "415", "422", "500", "502", "503"]
                    .into_iter()
                    .collect(),
                "200",
            ),
        };
        assert_eq!(
            statuses, expected,
            "{method} {path} has the wrong documented statuses"
        );

        assert!(
            responses[success_status]["content"]["application/json"].is_object(),
            "{method} {path} must document a JSON success body"
        );
        for status in expected.iter().filter(|status| **status != success_status) {
            let structured = matches!(
                (*method, *path, *status),
                (
                    "post",
                    "/api/market-data/load" | "/api/market-data/load-range",
                    "400"
                ) | (
                    "post",
                    "/api/market-data/load-range" | "/api/market-data/load-range/async",
                    "400" | "409" | "429"
                ) | (
                    "get",
                    "/api/market-data/assets/{asset_id}/coverage",
                    "400" | "401" | "404" | "500" | "503"
                ) | (
                    "get" | "post",
                    "/api/documents/search"
                        | "/api/documents/index/status"
                        | "/api/documents/index/reindex"
                        | "/api/documents/index/retry",
                    "400" | "401" | "403" | "404" | "500" | "502" | "503",
                ) | (
                    "get" | "put" | "post" | "delete",
                    "/api/market-data/calendars"
                        | "/api/market-data/calendars/{mic}"
                        | "/api/market-data/calendars/{mic}/export"
                        | "/api/market-data/calendars/{mic}/retire"
                        | "/api/market-data/calendar-assignments"
                        | "/api/market-data/calendar-assignments/{id}",
                    "400" | "401" | "403" | "404" | "409" | "422" | "500" | "503",
                )
            );
            if structured {
                assert!(
                    responses[*status]["content"]["application/json"].is_object(),
                    "{method} {path} {status} must document a JSON error body"
                );
            } else {
                assert!(
                    responses[*status]["content"]["text/plain"].is_object(),
                    "{method} {path} {status} must document a text/plain error body"
                );
            }
        }
    }

    for path in ["/api/market-data/load", "/api/market-data/load-range"] {
        let description = paths[path]["post"]["description"]
            .as_str()
            .expect("load description");
        assert!(
            description.contains("Per-identifier") && description.contains("200"),
            "{path} must explain that per-identifier failures stay in the 200 report"
        );
    }

    let parameters = paths["/api/market-data/lookup"]["get"]["parameters"]
        .as_array()
        .expect("lookup parameters");
    assert!(
        parameters.iter().any(|parameter| {
            parameter["name"] == "q" && parameter["in"] == "query" && parameter["required"] == true
        }),
        "lookup must document the required q query parameter"
    );
}

#[test]
fn document_contains_the_expected_schemas_and_shapes() {
    let document = document();
    let schemas = document["components"]["schemas"]
        .as_object()
        .expect("component schemas");

    for schema in [
        "HealthResponse",
        "RefreshBody",
        "RefreshResponse",
        "LookupResponse",
        "ReconcileBody",
        "ReconcileResponse",
        "IdentifierInput",
        "LoadBody",
        "LoadRangeBody",
        "SourceDescriptor",
        "TypedIdentifier",
        "TickerLookupHit",
        "LoadOutcome",
        "AssetCreation",
        "CurrencySource",
        "CreationDecline",
        "SourceOutcome",
        "LoadIdentifierOutcome",
        "RunStatus",
        "IdentifierLoadReport",
        "DateLoadSummary",
        "RangeLoadTotals",
        "IdentifierRangeLoadReport",
    ] {
        assert!(
            schemas.contains_key(schema),
            "missing component schema {schema}"
        );
    }

    let identifier_input = &schemas["IdentifierInput"];
    let variants = identifier_input["oneOf"]
        .as_array()
        .expect("IdentifierInput oneOf");
    assert_eq!(variants.len(), 2, "IdentifierInput must have two forms");
    assert_eq!(variants[0]["type"], "string");
    assert_eq!(variants[1]["type"], "object");
    assert_eq!(
        variants[1]["required"],
        json!(["type", "value"]),
        "object identifier form must require type and value"
    );

    let expected_outcomes: BTreeSet<&str> = [
        "loaded",
        "no_op",
        "not_resolved",
        "no_data_for_date",
        "calendar_closed",
        "unsupported_scheme",
        "rejected",
        "source_unavailable",
        "rate_limited",
        "storage_failure",
    ]
    .into_iter()
    .collect();
    let documented_outcomes: BTreeSet<&str> = schemas["LoadOutcome"]["enum"]
        .as_array()
        .expect("LoadOutcome enum")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(documented_outcomes, expected_outcomes);

    let expected_statuses: BTreeSet<&str> =
        ["complete", "partial", "failed", "cancelled", "interrupted"]
            .into_iter()
            .collect();
    let documented_statuses: BTreeSet<&str> = schemas["RunStatus"]["enum"]
        .as_array()
        .expect("RunStatus enum")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(documented_statuses, expected_statuses);

    let creation_variants = schemas["AssetCreation"]["oneOf"]
        .as_array()
        .expect("AssetCreation oneOf");
    let creation_statuses: BTreeSet<&str> = creation_variants
        .iter()
        .filter_map(|variant| variant["properties"]["status"]["enum"][0].as_str())
        .collect();
    assert_eq!(
        creation_statuses,
        BTreeSet::from([
            "not_requested",
            "would_attempt",
            "created",
            "adopted",
            "declined",
            "failed",
        ]),
        "AssetCreation variants must keep the status discriminator"
    );
}

#[test]
fn document_exposes_the_system_data_dictionary_for_swagger() {
    use obolargus_core::data_dictionary::export_system_schema;

    let document = document();
    let schemas = document["components"]["schemas"]
        .as_object()
        .expect("component schemas");
    let canonical = export_system_schema().expect("system data dictionary");
    let definitions = canonical.document()["$defs"]
        .as_object()
        .expect("data-dictionary definitions");

    for (name, definition) in definitions {
        let component = format!("DataDictionary.{name}");
        let projected = schemas
            .get(&component)
            .unwrap_or_else(|| panic!("missing data-dictionary component {component}"));
        assert_eq!(
            projected,
            &swagger_projection(definition),
            "Swagger projection drifted for data-dictionary definition {name}"
        );
    }

    for name in schemas
        .keys()
        .filter_map(|name| name.strip_prefix("DataDictionary."))
    {
        assert!(
            definitions.contains_key(name),
            "OpenAPI document contains an invented data-dictionary definition: {name}"
        );
    }

    let serialized = serde_json::to_string(&document).expect("document JSON");
    assert!(
        !serialized.contains("#/$defs/"),
        "Swagger-visible definitions must not use document-local $defs references"
    );

    assert!(
        document["info"]["description"]
            .as_str()
            .is_some_and(|description| description.contains("../../api/domain/schema")),
        "info.description must link to the canonical data dictionary"
    );

    assert_eq!(
        document["tags"][0]["name"], "data-dictionary",
        "the data-dictionary tag must be declared first so Swagger UI surfaces it"
    );
    let operation = &document["paths"]["/api/domain/schema"]["get"];
    assert_eq!(
        operation["tags"],
        json!(["data-dictionary"]),
        "the data-dictionary GET must use the dedicated tag"
    );
    assert!(
        operation["summary"]
            .as_str()
            .is_some_and(|summary| summary.contains("data dictionary")),
        "the data-dictionary GET must have an explicit summary"
    );
    assert!(
        operation["responses"]["200"]["content"]["application/schema+json"]["schema"].is_object(),
        "the GET response must document a JSON Schema body, not a plain string"
    );
    assert_eq!(
        document["x-obolargus-data-dictionary"]["$id"],
        canonical.document()["$id"]
    );
    assert_eq!(
        document["x-obolargus-data-dictionary"]["x-obolargus-schema-version"],
        canonical.document()["x-obolargus-schema-version"]
    );
    assert_eq!(
        document["x-obolargus-data-dictionary"]["x-obolargus-relationships"],
        canonical.document()["x-obolargus-relationships"],
        "Swagger metadata must preserve the canonical relationships"
    );
    assert_eq!(
        document["x-obolargus-data-dictionary"]["x-obolargus-invariants"],
        canonical.document()["x-obolargus-invariants"],
        "Swagger metadata must preserve the canonical invariants"
    );

    let mut references = Vec::new();
    collect_references(&document, &mut references);
    for reference in references {
        if let Some(name) = reference.strip_prefix("#/components/schemas/") {
            assert!(
                schemas.contains_key(name),
                "unresolved component reference: {reference}"
            );
        }
    }
}

/// Reproduces the documented Swagger projection so the test fails when the
/// production projection changes: prefix `$defs` references, and render JSON
/// Schema `const` as the equivalent single-value `enum`.
fn swagger_projection(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut projected = serde_json::Map::new();
            for (key, item) in object {
                match key.as_str() {
                    "$ref" => {
                        let reference = item.as_str().map_or_else(
                            || item.clone(),
                            |reference| match reference.strip_prefix("#/$defs/") {
                                Some(name) => Value::String(format!(
                                    "#/components/schemas/DataDictionary.{name}"
                                )),
                                None => item.clone(),
                            },
                        );
                        projected.insert(key.clone(), reference);
                    }
                    "const" => {
                        projected.insert(
                            "type".to_string(),
                            json!(match item {
                                Value::Null => "null",
                                Value::Bool(_) => "boolean",
                                Value::Number(_) => "number",
                                Value::String(_) => "string",
                                Value::Array(_) => "array",
                                Value::Object(_) => "object",
                            }),
                        );
                        projected.insert("enum".to_string(), json!([item]));
                    }
                    _ => {
                        projected.insert(key.clone(), swagger_projection(item));
                    }
                }
            }
            Value::Object(projected)
        }
        Value::Array(items) => Value::Array(items.iter().map(swagger_projection).collect()),
        other => other.clone(),
    }
}

fn collect_references(value: &Value, references: &mut Vec<String>) {
    match value {
        Value::Object(object) => {
            for (key, item) in object {
                if key == "$ref"
                    && let Some(reference) = item.as_str()
                {
                    references.push(reference.to_string());
                }
                collect_references(item, references);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_references(item, references);
            }
        }
        _ => {}
    }
}
