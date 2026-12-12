//! Primary-owner resolution for final BX Wealth data.

use obolargus_core::bx_wealth::BxWealthError;
use obolargus_core::bx_wealth::id::BX_WEALTH_OWNER_SENTINEL;

use crate::AppState;
use crate::auth::AuthUser;

/// Return true when the request actor is the primary owner.
///
/// When authentication is disabled, the local development actor is treated as
/// the owner. The seeded `bx-wealth-primary` sentinel is never exposed to any
/// other actor.
pub fn is_primary_owner(state: &AppState, auth: &AuthUser) -> bool {
    if !state.auth.settings.enabled {
        return true;
    }
    state
        .auth
        .settings
        .primary_owner_email
        .eq_ignore_ascii_case(&auth.email)
}

/// Reject a request that is not from the primary owner.
pub fn require_primary_owner(state: &AppState, auth: &AuthUser) -> Result<(), BxWealthError> {
    if is_primary_owner(state, auth) {
        Ok(())
    } else {
        Err(BxWealthError::OwnerDenied(
            "BX Wealth final data is primary-owner only".to_string(),
        ))
    }
}

/// Owner key used by final seeded rows.
///
/// The primary owner reads the sentinel-scoped final dataset; every other
/// actor only ever sees their own staging scope.
pub fn final_owner_id(state: &AppState, auth: &AuthUser) -> String {
    if is_primary_owner(state, auth) {
        BX_WEALTH_OWNER_SENTINEL.to_string()
    } else {
        auth.owner_id.clone()
    }
}

/// Owner key used by private staging rows.
///
/// With auth disabled, staging uses the same sentinel as final data so the
/// local workspace has one identity. With auth enabled, staging stays scoped
/// to the signed-in actor.
pub fn staging_owner_id(state: &AppState, auth: &AuthUser) -> String {
    if state.auth.settings.enabled {
        auth.owner_id.clone()
    } else {
        BX_WEALTH_OWNER_SENTINEL.to_string()
    }
}
