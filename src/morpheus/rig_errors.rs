//! Classification of rig failures into Morpheus's typed error taxonomy.
//!
//! Rig reports provider failures as `ProviderError` (preserved replies) or
//! `ErrorReport` (relayed streams). Both are mapped at the runtime boundary so
//! no library text reaches an API body; only the user-safe sentence does.

use rig::error::{ErrorReport, FailureClass, ProviderError};

use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};

/// Whether a classified failure means the request outgrew the context window.
pub fn is_context_overflow(error: &MorpheusError) -> bool {
    let MorpheusError::Provider { code, detail } = error else {
        return false;
    };
    if *code == ErrorCode::ContextOverflow {
        return true;
    }
    let detail = detail.to_ascii_lowercase();
    [
        "context length",
        "context window",
        "maximum context",
        "too many tokens",
        "prompt is too long",
        "request too large",
        "payload too large",
        "exceeds the maximum",
    ]
    .iter()
    .any(|needle| detail.contains(needle))
}

/// Maps a rig provider failure to a typed Morpheus failure.
pub fn classify(error: &ProviderError) -> MorpheusError {
    let class = error.failure_class();
    let code = match class {
        FailureClass::ContextOverflow => ErrorCode::ContextOverflow,
        FailureClass::Auth => ErrorCode::ProviderAuth,
        FailureClass::RateLimited => ErrorCode::ProviderRateLimited,
        FailureClass::Timeout => ErrorCode::ProviderTimeout,
        FailureClass::Transport | FailureClass::Overloaded => ErrorCode::ProviderUnavailable,
        FailureClass::Cancelled => ErrorCode::Interrupted,
        FailureClass::Refusal => ErrorCode::ProviderCapability,
        FailureClass::Final => final_code(error),
        _ => ErrorCode::ProviderBadResponse,
    };
    let body = error.provider_response_body().unwrap_or_default();
    let status = error
        .provider_response_status()
        .map(|status| status.as_u16())
        .unwrap_or(0);
    MorpheusError::provider(
        code,
        format!(
            "rig provider error ({}): status {status}: {error}: {body}",
            class.as_str()
        ),
    )
}

/// Maps a relayed stream failure to a typed Morpheus failure.
pub fn classify_report(report: &ErrorReport) -> MorpheusError {
    let class = report.failure_class();
    let code = match class {
        FailureClass::ContextOverflow => ErrorCode::ContextOverflow,
        FailureClass::Auth => ErrorCode::ProviderAuth,
        FailureClass::RateLimited => ErrorCode::ProviderRateLimited,
        FailureClass::Timeout => ErrorCode::ProviderTimeout,
        FailureClass::Transport | FailureClass::Overloaded => ErrorCode::ProviderUnavailable,
        FailureClass::Cancelled => ErrorCode::Interrupted,
        FailureClass::Refusal => ErrorCode::ProviderCapability,
        FailureClass::Final => final_code_report(report),
        _ => ErrorCode::ProviderBadResponse,
    };
    let body = report.provider_response_body().unwrap_or(&report.message);
    MorpheusError::provider(
        code,
        format!(
            "rig stream error ({}): {}: {body}",
            class.as_str(),
            report.message
        ),
    )
}

fn final_code(error: &ProviderError) -> ErrorCode {
    match error {
        ProviderError::Json(_) | ProviderError::Response(_) | ProviderError::Provider(_) => {
            ErrorCode::ProviderBadResponse
        }
        ProviderError::Truncated | ProviderError::TooLarge { .. } => ErrorCode::ProviderBadResponse,
        ProviderError::Request(_)
        | ProviderError::Url(_)
        | ProviderError::UnsupportedOption(_)
        | ProviderError::MismatchedDimensions { .. } => ErrorCode::ProviderCapability,
        _ => match error.provider_response_status().map(|s| s.as_u16()) {
            Some(400 | 422) => ErrorCode::ProviderCapability,
            Some(500..=599) => ErrorCode::ProviderUnavailable,
            Some(_) => ErrorCode::ProviderBadResponse,
            None => ErrorCode::ProviderUnavailable,
        },
    }
}

fn final_code_report(report: &ErrorReport) -> ErrorCode {
    match report.http_status {
        Some(400 | 422) => ErrorCode::ProviderCapability,
        Some(500..=599) => ErrorCode::ProviderUnavailable,
        Some(_) => ErrorCode::ProviderBadResponse,
        None => ErrorCode::ProviderBadResponse,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn context_overflow_class_is_recognized() {
        let error = MorpheusError::provider(
            ErrorCode::ContextOverflow,
            "rig provider error: context_length_exceeded",
        );
        assert!(is_context_overflow(&error));
    }

    #[test]
    fn overflow_wording_in_detail_is_recognized() {
        let error = MorpheusError::provider(
            ErrorCode::ProviderBadResponse,
            "provider status 400: maximum context length is 8192 tokens",
        );
        assert!(is_context_overflow(&error));
        let unrelated = MorpheusError::provider(ErrorCode::ProviderBadResponse, "bad gateway");
        assert!(!is_context_overflow(&unrelated));
    }

    #[test]
    fn auth_failure_maps_to_provider_auth_detail() {
        let response = rig::ProviderResponseError::from_body("{\"error\":{\"code\":401}}");
        let error = ProviderError::InvalidAuthentication(response);
        let mapped = classify(&error);
        assert_eq!(mapped.code(), ErrorCode::ProviderAuth);
        assert!(!mapped.user_message().is_empty());
    }

    #[test]
    fn rate_limit_failure_maps_to_rate_limited() {
        let response = rig::ProviderResponseError::from_body(
            json!({"error": {"code": 429, "message": "rate_limit_exceeded"}}).to_string(),
        );
        let mapped = classify(&ProviderError::ProviderResponse(response));
        assert_eq!(mapped.code(), ErrorCode::ProviderRateLimited);
    }

    #[test]
    fn timeout_failure_maps_to_provider_timeout() {
        let mapped = classify(&ProviderError::TimedOut(std::time::Duration::from_secs(5)));
        assert_eq!(mapped.code(), ErrorCode::ProviderTimeout);
    }
}
