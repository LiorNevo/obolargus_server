//! Verus-verified slices of the server.
//!
//! The first slice covers token-lifetime conversion, where an overflow would
//! silently shorten or invert a JWT lifetime. Further slices cover transfer
//! units, MCP/document paging bounds, embedding timeouts, portfolio tree roots,
//! and tax-ingestion limits.

use vstd::prelude::*;

verus! {

/// Converts minutes to seconds, saturating at [`i64::MAX`].
pub fn minutes_to_seconds(minutes: u64) -> (seconds: i64)
    ensures
        0 <= seconds,
        minutes as int * 60 <= i64::MAX as int ==> seconds == minutes as int * 60,
        minutes as int * 60 > i64::MAX as int ==> seconds == i64::MAX as int,
{
    if minutes > (i64::MAX as u64) / 60 {
        i64::MAX
    } else {
        (minutes * 60) as i64
    }
}

/// Whether a position movement has a strictly positive quantity.
pub fn valid_transfer_units(units: u64) -> (valid: bool)
    ensures
        valid == (units > 0),
{
    units > 0
}

/// Whether an MCP list page limit is within the documented `1..=200` bounds.
#[allow(clippy::manual_range_contains)]
pub fn valid_mcp_page_limit(limit: u64) -> (valid: bool)
    ensures
        valid == (1 <= limit && limit <= 200),
{
    1 <= limit && limit <= 200
}

/// Whether a document search page limit is within the documented 1..=20
/// bounds used by the MCP `documents_search` tool.
#[allow(clippy::manual_range_contains)]
pub fn valid_document_search_limit(limit: u64) -> (valid: bool)
    ensures
        valid == (1 <= limit && limit <= 20),
{
    1 <= limit && limit <= 20
}

/// Whether a document embedding timeout is within the documented `1..=600`
/// seconds contract.
#[allow(clippy::manual_range_contains)]
pub fn valid_document_embedding_timeout(seconds: u64) -> (valid: bool)
    ensures
        valid == (1 <= seconds && seconds <= 600),
{
    1 <= seconds && seconds <= 600
}

/// Whether a unified portfolio tree response has its three fixed roots.
pub fn valid_portfolio_tree_root_count(count: u64) -> (valid: bool)
    ensures
        valid == (count == 3),
{
    count == 3
}

/// Whether the tax ingestion worker count is within `1..=16` (spec 051).
#[allow(clippy::manual_range_contains)]
pub fn valid_tax_ingest_workers(workers: u64) -> (valid: bool)
    ensures
        valid == (1 <= workers && workers <= 16),
{
    1 <= workers && workers <= 16
}

/// Whether a baseline archive request spans the fixed five tax years.
pub fn valid_tax_baseline_year_count(count: u64) -> (valid: bool)
    ensures
        valid == (count == 5),
{
    count == 5
}

/// Whether a pay-slip upload is non-empty and within the 20 MiB cap.
#[allow(clippy::manual_range_contains)]
pub fn valid_pay_slip_upload_bytes(bytes: u64) -> (valid: bool)
    ensures
        valid == (1 <= bytes && bytes <= 20_971_520),
{
    1 <= bytes && bytes <= 20_971_520
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_without_saturating_in_range() {
        assert_eq!(minutes_to_seconds(0), 0);
        assert_eq!(minutes_to_seconds(15), 900);
    }

    #[test]
    fn saturates_instead_of_overflowing() {
        assert_eq!(minutes_to_seconds(u64::MAX), i64::MAX);
        assert_eq!(minutes_to_seconds((i64::MAX as u64) / 60 + 1), i64::MAX);
    }

    #[test]
    fn mcp_page_limits_enforce_bounds() {
        assert!(!valid_mcp_page_limit(0));
        assert!(valid_mcp_page_limit(1));
        assert!(valid_mcp_page_limit(200));
        assert!(!valid_mcp_page_limit(201));
    }

    #[test]
    fn transfer_quantity_must_be_positive() {
        assert!(!valid_transfer_units(0));
        assert!(valid_transfer_units(1));
    }

    #[test]
    fn document_embedding_timeout_enforces_bounds() {
        assert!(!valid_document_embedding_timeout(0));
        assert!(valid_document_embedding_timeout(1));
        assert!(valid_document_embedding_timeout(600));
        assert!(!valid_document_embedding_timeout(601));
    }

    #[test]
    fn portfolio_tree_has_three_roots() {
        assert!(!valid_portfolio_tree_root_count(2));
        assert!(valid_portfolio_tree_root_count(3));
        assert!(!valid_portfolio_tree_root_count(4));
    }

    #[test]
    fn tax_worker_and_baseline_bounds_hold() {
        assert!(!valid_tax_ingest_workers(0));
        assert!(valid_tax_ingest_workers(1));
        assert!(valid_tax_ingest_workers(16));
        assert!(!valid_tax_ingest_workers(17));
        assert!(valid_tax_baseline_year_count(5));
        assert!(!valid_tax_baseline_year_count(4));
        assert!(!valid_pay_slip_upload_bytes(0));
        assert!(valid_pay_slip_upload_bytes(1));
        assert!(valid_pay_slip_upload_bytes(20_971_520));
        assert!(!valid_pay_slip_upload_bytes(20_971_521));
    }
}
