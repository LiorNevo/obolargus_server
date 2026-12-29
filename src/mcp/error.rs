//! Stable MCP tool error codes and result projection.

use rmcp::model::{CallToolResult, ContentBlock};
use serde_json::{Value, json};

/// A tool-level failure returned to the client as an MCP error result.
#[derive(Debug, Clone)]
pub struct ToolError {
    /// Stable machine-readable error code.
    pub code: &'static str,
    /// Safe human-readable message.
    pub message: String,
    /// Optional structured details that contain no internal data.
    pub details: Option<Value>,
}

impl ToolError {
    /// Builds an error with a stable code.
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: None,
        }
    }

    /// Builds an error with structured details.
    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    /// Invalid arguments or an invalid request value.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid_arguments", message)
    }

    /// Missing resource.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new("not_found", message)
    }

    /// Authorization failure.
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new("forbidden", message)
    }

    /// State conflict.
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new("conflict", message)
    }

    /// Domain validation failure.
    pub fn validation(message: impl Into<String>) -> Self {
        Self::new("validation_error", message)
    }

    /// Transient or infrastructure failure with no internal details.
    pub fn service_unavailable(message: impl Into<String>) -> Self {
        Self::new("service_unavailable", message)
    }

    /// Audit persistence was unavailable, so the tool did not execute.
    pub fn audit_unavailable() -> Self {
        Self::new(
            "audit_unavailable",
            "audit storage is unavailable; the tool was not executed",
        )
    }

    /// The requested tool is not registered.
    pub fn unknown_tool(name: &str) -> Self {
        Self::new("unknown_tool", format!("unknown tool: {name}"))
    }
}

/// Builds a successful MCP tool result with structured content.
pub fn success_result(value: Value) -> CallToolResult {
    let mut result = CallToolResult::structured(value.clone());
    // Keep the text block compact for clients that render text only.
    result.content = vec![ContentBlock::text(value.to_string())];
    result.is_error = Some(false);
    result
}

/// Builds a tool-level MCP error result with structured content.
pub fn error_result(error: &ToolError) -> CallToolResult {
    let mut body = json!({
        "code": error.code,
        "message": error.message,
    });
    if let Some(details) = &error.details {
        body["details"] = details.clone();
    }
    let payload = json!({ "error": body });
    let mut result = CallToolResult::error(vec![ContentBlock::text(format!(
        "{}: {}",
        error.code, error.message
    ))]);
    result.structured_content = Some(payload);
    result
}

/// Maps a domain error to a safe tool error.
pub fn domain(error: obolargus_core::domain::DomainError) -> ToolError {
    use obolargus_core::domain::DomainError;
    match error {
        DomainError::Validation(message) => ToolError::validation(message),
        DomainError::NotFound { .. } => ToolError::not_found("resource not found"),
        DomainError::InvariantViolation { detail, .. } => {
            ToolError::conflict(format!("operation violates a domain invariant: {detail}"))
        }
        DomainError::Immutable { entity, .. } => {
            ToolError::conflict(format!("{entity} is immutable"))
        }
        DomainError::CannotDelete { entity, .. } => {
            ToolError::conflict(format!("{entity} cannot be deleted"))
        }
        DomainError::UnsupportedEventType { .. } => ToolError::validation("unsupported event type"),
        other @ DomainError::Infrastructure(_) => {
            tracing::error!(error = %other, "mcp domain infrastructure failure");
            ToolError::service_unavailable("the request could not be completed")
        }
        other => {
            tracing::error!(error = %other, "mcp domain failure");
            ToolError::service_unavailable("the request could not be completed")
        }
    }
}

/// Maps a temporal error to a safe tool error.
pub fn temporal(error: obolargus_core::temporal::TemporalError) -> ToolError {
    use obolargus_core::temporal::TemporalError;
    match error {
        TemporalError::InvalidTime { detail } => ToolError::invalid(detail),
        TemporalError::UnknownSubject { .. } => ToolError::not_found("subject not found"),
        TemporalError::NoValue { .. } => ToolError::not_found("no value for the requested instant"),
        TemporalError::ConflictingAppend { .. } => ToolError::conflict("conflicting fact append"),
        TemporalError::UnknownFactType { fact_type } => {
            ToolError::validation(format!("unknown fact type: {fact_type}"))
        }
        TemporalError::InvalidSubject { subject } => {
            ToolError::validation(format!("invalid subject: {subject}"))
        }
        TemporalError::InvalidFactValue { fact_type, detail } => {
            ToolError::validation(format!("invalid value for {fact_type}: {detail}"))
        }
        TemporalError::UnsupportedInterval { requested, .. } => {
            ToolError::validation(format!("unsupported interval: {requested}s"))
        }
        other => {
            tracing::error!(error = %other, "mcp temporal failure");
            ToolError::service_unavailable("the temporal request could not be completed")
        }
    }
}

/// Maps an import error to a safe tool error.
pub fn imports(error: obolargus_core::imports::error::ImportError) -> ToolError {
    use obolargus_core::imports::error::ImportError;
    match error {
        ImportError::Validation(message) => ToolError::validation(message),
        ImportError::NotFound(_) => ToolError::not_found("import session not found"),
        ImportError::Conflict(message) => ToolError::conflict(message),
        ImportError::Unsupported(message) => ToolError::validation(message),
        ImportError::NotConfigured(_) => {
            ToolError::service_unavailable("import storage is not configured")
        }
        other => {
            tracing::error!(error = %other, "mcp import failure");
            ToolError::service_unavailable("the import request could not be completed")
        }
    }
}

/// Maps an automation error to a safe tool error.
pub fn automation(error: obolargus_core::automation::error::AutomationError) -> ToolError {
    use obolargus_core::automation::error::AutomationError;
    match error {
        AutomationError::Validation(message) => ToolError::validation(message),
        AutomationError::NotFound(_) => ToolError::not_found("automation resource not found"),
        AutomationError::Conflict(message) => ToolError::conflict(message),
        AutomationError::Unsupported(message) => ToolError::validation(message),
        AutomationError::PayloadTooLarge(message) => ToolError::validation(message),
        other @ (AutomationError::Infrastructure(_) | AutomationError::Internal(_)) => {
            tracing::error!(error = %other, "mcp automation failure");
            ToolError::service_unavailable("the automation request could not be completed")
        }
    }
}

/// Maps a BX Wealth error to a safe tool error.
pub fn bx_wealth(error: obolargus_core::bx_wealth::BxWealthError) -> ToolError {
    use obolargus_core::bx_wealth::BxWealthError;
    match error {
        BxWealthError::OwnerDenied(_) => ToolError::forbidden("primary owner required"),
        BxWealthError::NotFound(_) => ToolError::not_found("BX Wealth resource not found"),
        BxWealthError::Conflict(_) => ToolError::conflict("BX Wealth state conflict"),
        BxWealthError::Validation(message) => ToolError::validation(message),
        other => {
            tracing::error!(error = %other, "mcp bx wealth failure");
            ToolError::service_unavailable("the BX Wealth request could not be completed")
        }
    }
}

/// Maps a market-data provider error to a safe tool error.
pub fn market_data(
    error: obolargus_core::market_data::error::MarketDataProviderError,
) -> ToolError {
    use obolargus_core::market_data::error::MarketDataProviderError;
    match error {
        MarketDataProviderError::Validation(message) => ToolError::invalid(message),
        other => {
            tracing::warn!(error = %other, "mcp market data failure");
            ToolError::service_unavailable("the market-data request could not be completed")
        }
    }
}

/// Logs a database failure and returns a safe infrastructure error.
pub fn database(context: &str, error: sqlx::Error) -> ToolError {
    tracing::error!(error = %error, context, "mcp database failure");
    ToolError::service_unavailable("the request could not be completed")
}

/// Serializes a value, converting failure to a safe infrastructure error.
pub fn to_json<T: serde::Serialize>(context: &str, value: &T) -> Result<Value, ToolError> {
    serde_json::to_value(value).map_err(|error| {
        tracing::error!(error = %error, context, "mcp result serialization failed");
        ToolError::service_unavailable("the result could not be serialized")
    })
}

/// Maps a document-index domain error to a safe MCP tool error.
pub fn documents(error: obolargus_core::documents::error::DocumentIndexError) -> ToolError {
    use obolargus_core::documents::error::DocumentIndexError;
    match error {
        DocumentIndexError::Validation(message) => ToolError::validation(message),
        DocumentIndexError::NotFound(message) => ToolError::not_found(message),
        DocumentIndexError::Conflict(message) => ToolError::conflict(message),
        DocumentIndexError::NotConfigured(_) => {
            ToolError::service_unavailable("document indexing is not configured")
        }
        DocumentIndexError::ProviderUnavailable(_) | DocumentIndexError::ProviderBadResponse(_) => {
            tracing::warn!(error = %error, "mcp document provider unavailable");
            ToolError::service_unavailable("document search is temporarily unavailable")
        }
        other => {
            tracing::error!(error = %other, "mcp document search failure");
            ToolError::service_unavailable("the request could not be completed")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_result_includes_structured_details() {
        let error = ToolError::validation("bad field").with_details(json!({ "field": "name" }));
        let result = error_result(&error);
        let payload = result.structured_content.expect("structured error");
        assert_eq!(payload["error"]["code"], "validation_error");
        assert_eq!(payload["error"]["details"]["field"], "name");
    }
}
