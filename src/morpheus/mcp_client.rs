//! HTTP client for the standalone MCP service used by the Morpheus
//! `mcp.call` tool.
//!
//! Each call opens a short Streamable HTTP MCP session with a fresh
//! short-lived application access token minted for the acting owner, performs
//! `initialize` + `notifications/initialized` + `tools/call`, and closes the
//! session. Using the owner's token keeps MCP ownership scoping and audit
//! attribution identical to the caller's Morpheus conversation.

use std::time::Duration;

use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde_json::{Value, json};

use crate::AppState;

const MCP_PROTOCOL_VERSION: &str = "2025-06-18";

/// Calls one MCP tool and returns its structured result payload.
pub async fn call_tool(
    state: &AppState,
    owner_id: &str,
    tool: &str,
    arguments: &Value,
) -> Result<Value, MorpheusError> {
    let token = state
        .auth
        .issue_internal_access_token(owner_id)
        .map_err(|_| {
            MorpheusError::tool(ErrorCode::ToolFailed, "could not authorize MCP request")
        })?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|_| unavailable())?;
    let url = state.morpheus.mcp_url.as_str();

    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {"name": "obolargus-morpheus", "version": env!("CARGO_PKG_VERSION")}
        }
    });
    let (headers, body) = post_rpc(&client, url, &token, None, None, &init).await?;
    let session_id = headers
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let init_value = parse_jsonrpc(&body)?;
    if init_value.get("error").is_some() {
        return Err(MorpheusError::tool(
            ErrorCode::ToolFailed,
            "MCP initialization failed",
        ));
    }
    let protocol = init_value["result"]["protocolVersion"]
        .as_str()
        .unwrap_or(MCP_PROTOCOL_VERSION)
        .to_string();

    let result =
        match notify_initialized(&client, url, &token, session_id.as_deref(), &protocol).await {
            Ok(()) => {
                let request = json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": tool, "arguments": arguments}
                });
                match post_rpc(
                    &client,
                    url,
                    &token,
                    session_id.as_deref(),
                    Some(&protocol),
                    &request,
                )
                .await
                {
                    Ok((_, body)) => parse_tool_result(&body),
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error),
        };

    if let Some(session) = session_id {
        let _ = client
            .delete(url)
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header("mcp-session-id", session)
            .header("mcp-protocol-version", protocol)
            .send()
            .await;
    }
    result
}

async fn notify_initialized(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    session_id: Option<&str>,
    protocol: &str,
) -> Result<(), MorpheusError> {
    let body = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    post_rpc(client, url, token, session_id, Some(protocol), &body)
        .await
        .map(|_| ())
}

async fn post_rpc(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    session_id: Option<&str>,
    protocol: Option<&str>,
    payload: &Value,
) -> Result<(reqwest::header::HeaderMap, String), MorpheusError> {
    let mut request = client
        .post(url)
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json, text/event-stream")
        .json(payload);
    if let Some(session) = session_id {
        request = request.header("mcp-session-id", session);
    }
    if let Some(version) = protocol {
        request = request.header("mcp-protocol-version", version);
    }
    let response = request.send().await.map_err(|_| unavailable())?;
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.text().await.map_err(|_| unavailable())?;
    if !status.is_success() {
        return Err(status_error(status));
    }
    Ok((headers, body))
}

fn parse_jsonrpc(body: &str) -> Result<Value, MorpheusError> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return Err(MorpheusError::tool(
            ErrorCode::ToolFailed,
            "MCP returned an empty response",
        ));
    }
    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
        return Ok(value);
    }
    let mut last = None;
    for line in trimmed.lines() {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        if value.get("result").is_some() || value.get("error").is_some() {
            return Ok(value);
        }
        last = Some(value);
    }
    last.ok_or_else(|| {
        MorpheusError::tool(ErrorCode::ToolFailed, "MCP returned an unreadable response")
    })
}

fn parse_tool_result(body: &str) -> Result<Value, MorpheusError> {
    let response = parse_jsonrpc(body)?;
    if let Some(error) = response.get("error") {
        let _ = error;
        return Err(MorpheusError::tool(
            ErrorCode::ToolFailed,
            "MCP tool request failed",
        ));
    }
    let result = &response["result"];
    if result["isError"] == json!(true) {
        let code = result["structuredContent"]["error"]["code"]
            .as_str()
            .unwrap_or("tool_failed");
        let message = result["structuredContent"]["error"]["message"]
            .as_str()
            .unwrap_or("MCP tool failed");
        let error_code = if code == "invalid_arguments" {
            ErrorCode::ToolInvalidArguments
        } else {
            ErrorCode::ToolFailed
        };
        return Err(MorpheusError::tool(error_code, message));
    }
    if let Some(structured) = result.get("structuredContent") {
        return Ok(structured.clone());
    }
    if let Some(text) = result["content"][0]["text"].as_str() {
        return Ok(serde_json::from_str::<Value>(text).unwrap_or_else(|_| json!({ "text": text })));
    }
    Ok(Value::Null)
}

fn unavailable() -> MorpheusError {
    MorpheusError::tool(ErrorCode::ToolFailed, "MCP service is unavailable")
}

fn status_error(status: StatusCode) -> MorpheusError {
    match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            MorpheusError::tool(ErrorCode::ToolFailed, "MCP request was not authorized")
        }
        _ => unavailable(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_json_and_sse_jsonrpc_responses() {
        let json_body = r#"{"jsonrpc":"2.0","id":2,"result":{"structuredContent":{"ok":true},"isError":false}}"#;
        let value = parse_tool_result(json_body).expect("json result");
        assert_eq!(value["ok"], true);

        let sse_body = "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"structuredContent\":{\"ok\":true},\"isError\":false}}\n\n";
        let value = parse_tool_result(sse_body).expect("sse result");
        assert_eq!(value["ok"], true);
    }

    #[test]
    fn maps_mcp_tool_errors_without_leaking_internals() {
        let body = r#"{"jsonrpc":"2.0","id":2,"result":{"isError":true,"structuredContent":{"error":{"code":"invalid_arguments","message":"q must be a string"}}}}"#;
        let error = parse_tool_result(body).expect_err("tool error");
        assert_eq!(error.code(), ErrorCode::ToolInvalidArguments);
        assert_eq!(
            error.user_message(),
            "The action was not valid and was not run."
        );
        assert!(format!("{error}").contains("q must be a string"));
    }
}
