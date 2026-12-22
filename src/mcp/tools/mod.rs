//! Shared MCP tool helpers and domain handler modules.

pub mod automation;
pub mod bx_wealth;
pub mod domain;
pub mod imports;
pub mod market_data;
pub mod portfolio_allocations;
pub mod temporal;

use std::str::FromStr;

use obolargus_core::bx_wealth::BxWealthError;
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthUser;
use crate::bx_wealth::owner::require_primary_owner;
use crate::mcp::error::ToolError;

/// Default page size for MCP list tools.
pub const DEFAULT_LIMIT: i64 = 50;
/// Maximum page size for MCP list tools.
pub const MAX_LIMIT: i64 = 200;

/// Validated pagination arguments.
#[derive(Debug, Clone, Copy)]
pub struct Pagination {
    /// Page size (1..=200).
    pub limit: i64,
    /// Offset (>= 0).
    pub offset: i64,
}

impl Pagination {
    /// Parses optional `limit` and `offset` arguments.
    pub fn from_args(args: &Map<String, Value>) -> Result<Self, ToolError> {
        let limit = args
            .get("limit")
            .map(|value| {
                value
                    .as_i64()
                    .ok_or_else(|| ToolError::invalid("limit must be an integer"))
            })
            .transpose()?
            .unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_LIMIT).contains(&limit) {
            return Err(ToolError::invalid(format!(
                "limit must be between 1 and {MAX_LIMIT}"
            )));
        }
        let offset = args
            .get("offset")
            .map(|value| {
                value
                    .as_i64()
                    .ok_or_else(|| ToolError::invalid("offset must be an integer"))
            })
            .transpose()?
            .unwrap_or(0);
        if offset < 0 {
            return Err(ToolError::invalid("offset must be non-negative"));
        }
        Ok(Self { limit, offset })
    }

    /// Slices a vector to this page, returning the slice and total count.
    pub fn slice<T>(&self, items: Vec<T>) -> (Vec<T>, i64) {
        let total = items.len() as i64;
        let start = usize::try_from(self.offset).unwrap_or(usize::MAX);
        let limit = usize::try_from(self.limit).unwrap_or(usize::MAX);
        let page = if start >= items.len() {
            Vec::new()
        } else {
            items
                .into_iter()
                .skip(start)
                .take(limit)
                .collect::<Vec<_>>()
        };
        (page, total)
    }

    /// Builds the standard paginated envelope.
    pub fn envelope<T: serde::Serialize>(
        &self,
        page: Vec<T>,
        total: i64,
    ) -> Result<Value, ToolError> {
        let items = crate::mcp::error::to_json("mcp pagination", &page)?;
        Ok(json!({
            "items": items,
            "total": total,
            "limit": self.limit,
            "offset": self.offset,
        }))
    }
}

/// Context passed to a tool handler.
pub struct ToolContext<'a> {
    /// Shared application state.
    pub state: &'a AppState,
    /// Authenticated caller from the current HTTP request.
    pub auth: &'a AuthUser,
    /// Validated arguments for the call.
    pub args: &'a Map<String, Value>,
}

impl<'a> ToolContext<'a> {
    /// Returns the configured database pool or a safe service error.
    pub fn pool(&self) -> Result<&PgPool, ToolError> {
        self.state
            .pool
            .as_ref()
            .ok_or_else(|| ToolError::service_unavailable("database unavailable"))
    }

    /// Rejects callers that are not the primary owner.
    pub fn require_primary(&self) -> Result<(), ToolError> {
        require_primary_owner(self.state, self.auth).map_err(|error| match error {
            BxWealthError::OwnerDenied(_) => ToolError::forbidden("primary owner required"),
            other => crate::mcp::error::bx_wealth(other),
        })
    }
}

/// Reads a required string argument.
pub fn require_str<'a>(args: &'a Map<String, Value>, key: &str) -> Result<&'a str, ToolError> {
    args.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| ToolError::invalid(format!("{key} must be a string")))
}

/// Reads an optional string argument.
pub fn optional_str<'a>(
    args: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a str>, ToolError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.as_str())),
        Some(_) => Err(ToolError::invalid(format!("{key} must be a string"))),
    }
}

/// Reads a required UUID argument.
pub fn require_uuid(args: &Map<String, Value>, key: &str) -> Result<Uuid, ToolError> {
    let raw = require_str(args, key)?;
    Uuid::parse_str(raw).map_err(|_| ToolError::invalid(format!("{key} must be a UUID")))
}

/// Reads an optional UUID argument.
pub fn optional_uuid(args: &Map<String, Value>, key: &str) -> Result<Option<Uuid>, ToolError> {
    match optional_str(args, key)? {
        None => Ok(None),
        Some(raw) => Uuid::parse_str(raw)
            .map(Some)
            .map_err(|_| ToolError::invalid(format!("{key} must be a UUID"))),
    }
}

/// Reads a required decimal string argument.
pub fn require_decimal(args: &Map<String, Value>, key: &str) -> Result<Decimal, ToolError> {
    let raw = require_str(args, key)?;
    Decimal::from_str(raw.trim())
        .map_err(|_| ToolError::invalid(format!("{key} must be a decimal string")))
}

/// Reads an optional string array argument.
pub fn optional_string_array(
    args: &Map<String, Value>,
    key: &str,
) -> Result<Vec<String>, ToolError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| ToolError::invalid(format!("{key} must contain only strings")))
            })
            .collect(),
        Some(_) => Err(ToolError::invalid(format!(
            "{key} must be an array of strings"
        ))),
    }
}

/// Reads a required object argument.
pub fn require_object<'a>(
    args: &'a Map<String, Value>,
    key: &str,
) -> Result<&'a Map<String, Value>, ToolError> {
    args.get(key)
        .and_then(Value::as_object)
        .ok_or_else(|| ToolError::invalid(format!("{key} must be an object")))
}
