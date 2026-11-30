//! Security conformance for surface rendering (no database required).

use obolargus_core::morpheus::surfaces::{SurfaceCatalog, SurfaceLimits};
use serde_json::json;

fn catalog() -> SurfaceCatalog {
    SurfaceCatalog::load("", "all", SurfaceLimits::default()).expect("catalog")
}

#[test]
fn reserved_and_host_bound_content_is_rejected() {
    let catalog = catalog();
    assert!(catalog.profile("MorpheusChat").is_none());
    assert!(catalog.profile("ApprovalCard").is_none());
    let host_prop = json!({
        "key": "x",
        "title": "X",
        "components": [{"id": "root", "type": "Table", "props": {"store": {}}}]
    });
    assert!(catalog.validate_render(&host_prop).is_err());
    let auto_write = json!({
        "key": "x",
        "title": "X",
        "components": [{"id": "root", "type": "Button", "props": {"autoSubmit": true}}]
    });
    assert!(catalog.validate_render(&auto_write).is_err());
    let unsafe_link = json!({
        "key": "x",
        "title": "X",
        "components": [
            {"id": "root", "type": "SurfaceCard", "children": ["link"]},
            {"id": "link", "type": "SurfaceLink", "props": {"href": "javascript:alert(1)"}}
        ]
    });
    assert!(catalog.validate_render(&unsafe_link).is_err());
}

#[test]
fn oversized_and_recursive_payloads_are_rejected() {
    let catalog = catalog();
    let too_many = json!({
        "key": "x",
        "title": "X",
        "components": (0..100)
            .map(|index| json!({"id": format!("c{index}"), "type": "SurfaceText"}))
            .collect::<Vec<_>>()
    });
    assert!(catalog.validate_render(&too_many).is_err());
    let recursive = json!({
        "key": "x",
        "title": "X",
        "components": [{"id": "root", "type": "MorpheusChat"}]
    });
    assert!(catalog.validate_render(&recursive).is_err());
}
