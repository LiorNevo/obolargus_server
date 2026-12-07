//! Dead-surface inventory (T097).
//!
//! Pins the cleanup promised by FR-035: the empty temporal modules are gone,
//! the reserved market-data knob is documented, and unshipped pages stay
//! explicitly marked unavailable. The cross-submodule checks are best-effort:
//! a standalone `obolargus_server` checkout skips them instead of failing to
//! compile.

use std::path::Path;

#[test]
fn empty_temporal_modules_are_removed() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../obolargus_core/src/temporal");
    if !root.exists() {
        return;
    }
    for module in ["ingest", "positions", "retention"] {
        assert!(
            !root.join(module).join("mod.rs").exists(),
            "empty temporal module `{module}` still exists"
        );
    }
}

#[test]
fn reserved_knob_and_placeholder_are_documented() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let readme_path = root.join("README.md");
    if let Ok(readme) = std::fs::read_to_string(&readme_path) {
        assert!(
            readme.contains("MARKET_DATA_REFRESH_BATCH_SIZE"),
            "README must mention the reserved batch-size knob"
        );
        assert!(
            readme.contains("reserved"),
            "README must mark the reserved knob as having no effect"
        );
    }

    let pages_path = root.join("obolargus_ui/js/navigation/pages.tsx");
    if let Ok(pages) = std::fs::read_to_string(&pages_path) {
        assert!(
            pages.contains("not_yet_available"),
            "unshipped pages must be marked unavailable"
        );
    }
}
