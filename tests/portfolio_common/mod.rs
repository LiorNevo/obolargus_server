//! Shared builders and assertions for unified portfolio server tests.

#![allow(dead_code)]

use axum::http::StatusCode;
use serde_json::{Value, json};

/// Exact fixed root order.
pub const ROOT_NAMES: [&str; 3] = ["Nevo Family", "Ariela", "Nadav"];

/// Find a node by display name in a serialized tree.
pub fn find_node<'a>(nodes: &'a [Value], name: &str) -> Option<&'a Value> {
    for node in nodes {
        if node["name"] == name {
            return Some(node);
        }
        if let Some(children) = node["children"].as_array()
            && let Some(found) = find_node(children, name)
        {
            return Some(found);
        }
    }
    None
}

/// Assert the response is a valid three-root tree response.
pub fn assert_tree(body: &Value) {
    let roots = body["roots"].as_array().expect("roots array");
    let names: Vec<&str> = roots
        .iter()
        .map(|root| root["name"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(names, ROOT_NAMES);
    for root in roots {
        assert_eq!(root["node_kind"], "root");
        assert!(root["path"].is_array());
    }
}

/// Request body for creating a child portfolio.
pub fn create_body(parent_id: &str, name: &str) -> Value {
    json!({ "parent_id": parent_id, "name": name })
}

/// Build a minimal JSON error envelope assertion.
pub fn assert_error(status: StatusCode, expected: StatusCode, body: &Value, code: &str) {
    assert_eq!(status, expected, "{body}");
    assert_eq!(body["error"]["code"], code, "{body}");
}
