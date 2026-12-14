//! Rig-backed agent runtime for Morpheus.
//!
//! Owns the pinned rig provider client and translates Morpheus's
//! OpenAI-shaped context and tool payloads into rig requests. Morpheus keeps
//! its own approvals, persistence, and SSE projection; this is the single
//! runtime boundary.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use rig::completion::message::{
    AssistantContent, AssistantMessage, CallId, Message, Text, ToolCall, ToolChoice, ToolFunction,
    ToolName, ToolResult, ToolResultContent, UserContent,
};
use rig::completion::{CompletionRequest, ToolDefinition};
use rig::providers::openai::{OpenAI, OpenAIConfig, Route};

use obolargus_core::morpheus::error::{ErrorCode, MorpheusError};
use obolargus_core::morpheus::usage::{ProviderUsage, parse_usage};

use crate::config::AppConfig;
use crate::morpheus::rig_errors::classify;
use crate::morpheus::rig_stream::{RuntimeStream, adapt};

/// A non-streaming completion used for compaction summaries.
#[derive(Debug, Clone)]
pub struct Completion {
    /// Generated text.
    pub text: String,
    /// Normalized usage when the provider supplied it.
    pub usage: Option<ProviderUsage>,
    /// Raw usage object for audit.
    pub raw_usage: Option<Value>,
}

/// The rig client and model selection built from deployment configuration.
#[derive(Clone, Debug)]
pub struct RigRuntime {
    client: OpenAI,
    text_model: String,
    vision_model: String,
    temperature: f64,
    max_tokens: u32,
}

impl RigRuntime {
    /// Builds the runtime from the existing Morpheus configuration.
    pub fn new(config: &AppConfig) -> Result<Self, MorpheusError> {
        let base_url = config.omniroute_base_url.trim_end_matches('/').to_string();
        if base_url.is_empty() {
            return Err(MorpheusError::provider(
                ErrorCode::ProviderUnavailable,
                "provider base URL is empty",
            ));
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(
                config.morpheus_connect_timeout_seconds.max(1),
            ))
            .timeout(Duration::from_secs(config.morpheus_turn_max_seconds.max(1)))
            .build()
            .map_err(|error| {
                MorpheusError::provider(ErrorCode::ProviderUnavailable, error.to_string())
            })?;
        let client = OpenAIConfig::new(config.omniroute_api_key.clone())
            .with_base_url(base_url)
            .with_route(Route::Chat)
            .connect(rig::rig_reqwest::ReqwestClient::from(http));
        let vision_model = if config.morpheus_vision_model.trim().is_empty() {
            config.morpheus_model.clone()
        } else {
            config.morpheus_vision_model.clone()
        };
        Ok(Self {
            client,
            text_model: config.morpheus_model.clone(),
            vision_model,
            temperature: config.morpheus_temperature,
            max_tokens: config.morpheus_max_tokens,
        })
    }

    /// The configured text model.
    pub fn text_model(&self) -> &str {
        &self.text_model
    }

    /// The configured vision model.
    pub fn vision_model(&self) -> &str {
        &self.vision_model
    }

    /// Sends a streaming chat-completions request and returns turn events.
    pub fn chat(
        &self,
        messages: &Value,
        tools: Option<Value>,
        vision: bool,
    ) -> Result<RuntimeStream, MorpheusError> {
        let rig_messages = to_rig_messages(messages)?;
        let rig_tools = to_rig_tools(tools.as_ref())?;
        let mut request = CompletionRequest::from(rig_messages)
            .temperature(self.temperature)
            .max_tokens(self.max_tokens as u64)
            .tools(rig_tools.clone());
        if !rig_tools.is_empty() {
            request = request.tool_choice(ToolChoice::Auto);
        }
        let model = if vision {
            self.vision_model.clone()
        } else {
            self.text_model.clone()
        };
        let stream = self
            .client
            .chat(model)
            .stream(request)
            .map_err(|error| classify(&error))?;
        Ok(adapt(stream))
    }

    /// Sends a non-streaming completion for a compaction summary.
    ///
    /// The request states `stream: false` explicitly: the pre-adoption client
    /// always sent the field, and maintenance callers match on it.
    pub async fn complete(
        &self,
        messages: &Value,
        max_tokens: u32,
    ) -> Result<Completion, MorpheusError> {
        let request = CompletionRequest::from(to_rig_messages(messages)?)
            .temperature(self.temperature)
            .max_tokens(max_tokens as u64)
            .additional_params(json!({"stream": false}));
        let response = self
            .client
            .chat(self.text_model.clone())
            .call(request)
            .await
            .map_err(|error| classify(&error))?;
        let text: String = response
            .choice
            .iter()
            .filter_map(AssistantContent::as_text)
            .collect();
        if text.trim().is_empty() {
            return Err(MorpheusError::provider(
                ErrorCode::ProviderBadResponse,
                "summary completion returned no text",
            ));
        }
        let raw_usage = response
            .raw
            .get("usage")
            .filter(|usage| !usage.is_null())
            .cloned();
        let usage = raw_usage.as_ref().and_then(parse_usage);
        Ok(Completion {
            text,
            usage,
            raw_usage,
        })
    }

    /// Probes the models endpoint for the status surface.
    pub async fn list_models(&self) -> Result<Value, MorpheusError> {
        let listing = self
            .client
            .list_models()
            .await
            .map_err(|error| classify(&error))?;
        serde_json::to_value(&listing).map_err(|error| {
            MorpheusError::provider(ErrorCode::ProviderBadResponse, error.to_string())
        })
    }
}

/// Converts Morpheus's provider-visible context into rig messages.
fn to_rig_messages(messages: &Value) -> Result<Vec<Message>, MorpheusError> {
    let Some(items) = messages.as_array() else {
        return Err(MorpheusError::provider(
            ErrorCode::ProviderBadResponse,
            "provider messages are not an array",
        ));
    };
    let mut names: HashMap<String, String> = HashMap::new();
    let mut result = Vec::with_capacity(items.len());
    for item in items {
        let role = item.get("role").and_then(Value::as_str).unwrap_or_default();
        let content = item
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        match role {
            "system" => result.push(Message::system(content)),
            "user" => result.push(Message::User {
                content: vec![UserContent::Text(Text::new(content))],
            }),
            "assistant" => {
                let calls = item
                    .get("tool_calls")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut blocks = Vec::new();
                for call in &calls {
                    let function = call.get("function");
                    let name = function
                        .and_then(|function| function.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let id = call
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    let arguments = function
                        .and_then(|function| function.get("arguments"))
                        .cloned()
                        .unwrap_or(json!({}));
                    let arguments = match arguments.as_str() {
                        Some(text) => serde_json::from_str(text).unwrap_or(json!({})),
                        None => arguments,
                    };
                    let name = tool_name(name)?;
                    names.insert(id.clone(), name.as_str().to_string());
                    blocks.push(AssistantContent::ToolCall(ToolCall::new(
                        CallId::from_wire(id),
                        ToolFunction::new(name, arguments),
                    )));
                }
                if blocks.is_empty() {
                    blocks.push(AssistantContent::Text(Text::new(content)));
                }
                result.push(Message::Assistant(AssistantMessage::new(blocks)));
            }
            "tool" => {
                let id = item
                    .get("tool_call_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let name = names
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| "tool".to_string());
                result.push(Message::User {
                    content: vec![UserContent::ToolResult(ToolResult {
                        call: CallId::from_wire(id),
                        name: tool_name(&name)?,
                        content: vec![ToolResultContent::text(content)],
                        is_error: false,
                    })],
                });
            }
            _ => {
                return Err(MorpheusError::provider(
                    ErrorCode::ProviderBadResponse,
                    format!("unknown provider message role: {role}"),
                ));
            }
        }
    }
    if result.is_empty() {
        return Err(MorpheusError::provider(
            ErrorCode::ProviderBadResponse,
            "provider messages are empty",
        ));
    }
    Ok(result)
}

/// Converts the OpenAI-shaped tool array into rig tool definitions.
fn to_rig_tools(tools: Option<&Value>) -> Result<Vec<Arc<ToolDefinition>>, MorpheusError> {
    let Some(items) = tools.and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let mut result = Vec::with_capacity(items.len());
    for item in items {
        let Some(function) = item.get("function") else {
            continue;
        };
        let name = function
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let description = function
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let parameters = function.get("parameters").cloned().unwrap_or(json!({}));
        result.push(Arc::new(ToolDefinition::new(
            tool_name(name)?,
            description,
            parameters,
        )));
    }
    Ok(result)
}

fn tool_name(name: &str) -> Result<ToolName, MorpheusError> {
    ToolName::new(name).map_err(|_| {
        MorpheusError::provider(ErrorCode::ProviderBadResponse, "empty tool name in request")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_system_user_and_assistant_messages() {
        let messages = json!([
            {"role": "system", "content": "preamble"},
            {"role": "user", "content": "hello"},
            {"role": "assistant", "content": "hi"}
        ]);
        let converted = to_rig_messages(&messages).expect("messages");
        assert_eq!(converted.len(), 3);
        assert!(matches!(converted[0], Message::System { .. }));
        assert!(matches!(converted[1], Message::User { .. }));
        assert!(matches!(converted[2], Message::Assistant(_)));
    }

    #[test]
    fn tool_calls_and_results_carry_the_call_id() {
        let messages = json!([
            {"role": "assistant", "content": null, "tool_calls": [{
                "id": "call_1", "type": "function",
                "function": {"name": "assets__search", "arguments": "{\"query\":\"x\"}"}
            }]},
            {"role": "tool", "tool_call_id": "call_1", "content": "result"}
        ]);
        let converted = to_rig_messages(&messages).expect("messages");
        assert_eq!(converted.len(), 2);
        let Message::Assistant(turn) = &converted[0] else {
            panic!("expected an assistant turn");
        };
        assert_eq!(turn.tool_calls().count(), 1);
        let Message::User { content } = &converted[1] else {
            panic!("expected a tool-result message");
        };
        assert!(matches!(content.first(), Some(UserContent::ToolResult(_))));
    }

    #[test]
    fn converts_the_openai_tool_array() {
        let tools = json!([{
            "type": "function",
            "function": {"name": "assets__search", "description": "Search", "parameters": {"type": "object"}}
        }]);
        let converted = to_rig_tools(Some(&tools)).expect("tools");
        assert_eq!(converted.len(), 1);
        assert_eq!(converted[0].name.as_str(), "assets__search");
    }

    #[test]
    fn rejects_an_unknown_role() {
        let error =
            to_rig_messages(&json!([{"role": "other", "content": "x"}])).expect_err("unknown role");
        assert_eq!(error.code(), ErrorCode::ProviderBadResponse);
    }
}
