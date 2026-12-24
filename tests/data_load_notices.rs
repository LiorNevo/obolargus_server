//! Notice serialization/derivation tests for load and history payloads.
//!
//! Implements T035 of `specs/049-charles-schwab-data-source/tasks.md`.

use obolargus_core::market_data::load::{
    LoadIdentifierOutcome, LoadOutcome, SourceNotice, SourceOutcome, notices_from_identifiers,
};
use obolargus_core::market_data::types::TypedIdentifier;

#[test]
fn skipped_source_notices_survive_report_serialization_and_reconstruction() {
    let line = LoadIdentifierOutcome {
        identifier: TypedIdentifier::new("TICKER", "AAPL"),
        asset_id: None,
        asset_creation: obolargus_core::market_data::load::AssetCreation::NotRequested,
        attempted: true,
        outcome: LoadOutcome::Loaded,
        source_id: Some("yahoo_finance".into()),
        per_source: vec![
            SourceOutcome {
                source_id: "charles_schwab".into(),
                ok: false,
                error: Some("Connect Charles Schwab.".into()),
                skipped: true,
                display_name: Some("Charles Schwab".into()),
                skip_code: Some("authorization_required".into()),
            },
            SourceOutcome {
                source_id: "yahoo_finance".into(),
                ok: true,
                error: None,
                skipped: false,
                display_name: None,
                skip_code: None,
            },
        ],
        stored: None,
    };
    let json = serde_json::to_value(&line).expect("serialize line");
    assert_eq!(json["per_source"][0]["skipped"], true);
    assert!(json["per_source"][1].get("skipped").is_none());
    let restored: LoadIdentifierOutcome = serde_json::from_value(json).expect("deserialize line");
    let notices = notices_from_identifiers(&[restored]);
    assert_eq!(notices.len(), 1);
    assert_eq!(
        notices[0],
        SourceNotice {
            source_id: "charles_schwab".into(),
            display_name: "Charles Schwab".into(),
            code: "authorization_required".into(),
            message: "Connect Charles Schwab.".into(),
        }
    );
    let notice_json = serde_json::to_value(&notices[0]).expect("notice json");
    assert_eq!(notice_json["code"], "authorization_required");
    assert!(!notice_json.to_string().contains("access-token"));
}
