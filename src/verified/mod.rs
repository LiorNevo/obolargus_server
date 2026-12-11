//! Verus-verified slices of the server.
//!
//! The first slice covers token-lifetime conversion, where an overflow would
//! silently shorten or invert a JWT lifetime.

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
}
