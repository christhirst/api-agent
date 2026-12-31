//! OpenAI-compatible LLM HTTP client.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::config::AppConfig;
use crate::domain::{ChatMessage, ToolCallSpec};
use crate::error::{AppError, AppResult};
use crate::traits::{LlmChatRequest, LlmChatResponse, LlmClient, LlmToolDef};

const DEFAULT_TIMEOUT_SECS: u64 = 180;
const ERROR_BODY_SNIPPET_LIMIT: usize = 1024;

/// HTTP client for any OpenAI-compatible `/chat/completions` endpoint
/// (OpenAI, Ollama, vLLM, LiteLLM, etc.).
#[derive(Clone)]
pub struct OpenAiCompatClient {
    http: Client,
    base_url: String,
    api_key: Option<String>,
    default_model: String,
    default_temperature: Option<f32>,
    timeout_secs: u64,
}

impl fmt::Debug for OpenAiCompatClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiCompatClient")
            .field("base_url", &self.base_url)
            .field("api_key", &self.api_key.as_ref().map(|_| "***REDACTED***"))
            .field("default_model", &self.default_model)
            .field("default_temperature", &self.default_temperature)
            .field("timeout_secs", &self.timeout_secs)
            .finish()
    }
}

impl OpenAiCompatClient {
    /// Constructs a new client directly from explicit parameters.
    pub fn new(
        base_url: impl Into<String>,
        api_key: Option<String>,
        default_model: impl Into<String>,
        default_temperature: Option<f32>,
    ) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(DEFAULT_TIMEOUT_SECS))
            .build()
            .unwrap_or_else(|_| Client::new());

        Self {
            http,
            base_url: normalize_base_url(&base_url.into()),
            api_key: normalize_api_key(api_key),
            default_model: default_model.into().trim().to_string(),
            default_temperature,
            timeout_secs: DEFAULT_TIMEOUT_SECS,
        }
    }

    /// Constructs a client from `AppConfig::llm`.
    pub fn from_config(config: &AppConfig) -> AppResult<Self> {
        let base_url = normalize_base_url(&config.llm.base_url);
        if base_url.is_empty() {
            return Err(AppError::Llm("llm.base_url must not be empty".to_string()));
        }

        let default_model = config.llm.model.trim().to_string();
        if default_model.is_empty() {
            return Err(AppError::Llm("llm.model must not be empty".to_string()));
        }

        let timeout_secs = config.llm.timeout_secs.max(1);
        let http = Client::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .build()
            .map_err(|err| AppError::Llm(format!("failed to build HTTP client: {err}")))?;

        Ok(Self {
            http,
            base_url,
            api_key: normalize_api_key(config.llm.api_key.clone()),
            default_model,
            default_temperature: config.llm.temperature,
            timeout_secs,
        })
    }

    /// Returns the configured HTTP request timeout in seconds.
    pub fn timeout_secs(&self) -> u64 {
        self.timeout_secs
    }

    fn endpoint_url(&self) -> String {
        format!("{}/chat/completions", self.base_url)
    }
}

fn normalize_base_url(raw: &str) -> String {
    raw.trim().trim_end_matches('/').to_string()
}

fn normalize_api_key(raw: Option<String>) -> Option<String> {
    raw.map(|k| k.trim().to_string()).filter(|k| !k.is_empty())
}

fn truncate_snippet(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[derive(Debug, Serialize)]
struct WireChatRequest<'a> {
    model: &'a str,
    messages: Vec<WireMessage<'a>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tools: Vec<WireTool<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_choice: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
}

#[derive(Debug, Serialize)]
struct WireMessage<'a> {
    role: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tool_calls: Vec<WireRequestToolCall<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
}

impl<'a> From<&'a ChatMessage> for WireMessage<'a> {
    fn from(msg: &'a ChatMessage) -> Self {
        Self {
            role: msg.role.as_str(),
            content: msg.content.as_deref(),
            tool_calls: msg
                .tool_calls
                .iter()
                .map(|tc| WireRequestToolCall {
                    id: &tc.id,
                    kind: "function",
                    function: WireRequestFunctionCall {
                        name: &tc.name,
                        arguments: &tc.arguments,
                    },
                })
                .collect(),
            tool_call_id: msg.tool_call_id.as_deref(),
            name: msg.name.as_deref(),
        }
    }
}

#[derive(Debug, Serialize)]
struct WireRequestToolCall<'a> {
    id: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    function: WireRequestFunctionCall<'a>,
}

#[derive(Debug, Serialize)]
struct WireRequestFunctionCall<'a> {
    name: &'a str,
    arguments: &'a str,
}

#[derive(Debug, Serialize)]
struct WireTool<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    function: WireFunctionDef<'a>,
}

#[derive(Debug, Serialize)]
struct WireFunctionDef<'a> {
    name: &'a str,
    description: &'a str,
    parameters: &'a Value,
}

impl<'a> From<&'a LlmToolDef> for WireTool<'a> {
    fn from(tool: &'a LlmToolDef) -> Self {
        Self {
            kind: "function",
            function: WireFunctionDef {
                name: &tool.name,
                description: &tool.description,
                parameters: &tool.parameters,
            },
        }
    }
}

#[derive(Debug, Deserialize)]
struct WireChatResponse {
    #[serde(default)]
    choices: Vec<WireChoice>,
}

#[derive(Debug, Deserialize)]
struct WireChoice {
    message: WireResponseMessage,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireResponseMessage {
    #[serde(default)]
    content: Option<Value>,
    #[serde(default)]
    tool_calls: Vec<WireResponseToolCall>,
}

#[derive(Debug, Deserialize)]
struct WireResponseToolCall {
    #[serde(default)]
    id: String,
    function: WireResponseFunctionCall,
}

#[derive(Debug, Deserialize)]
struct WireResponseFunctionCall {
    name: String,
    #[serde(default)]
    arguments: Value,
}

fn extract_content(value: Option<Value>) -> Option<String> {
    match value? {
        Value::Null => None,
        Value::String(s) => Some(s),
        Value::Array(parts) => {
            let text: String = parts
                .into_iter()
                .filter_map(|part| match part {
                    Value::String(s) => Some(s),
                    Value::Object(mut obj) => obj
                        .remove("text")
                        .and_then(|v| v.as_str().map(str::to_string)),
                    _ => None,
                })
                .collect();
            if text.is_empty() { None } else { Some(text) }
        }
        other => Some(other.to_string()),
    }
}

fn extract_arguments(value: Value) -> AppResult<String> {
    match value {
        Value::Null => Ok("{}".to_string()),
        Value::String(s) => {
            if s.trim().is_empty() {
                Ok("{}".to_string())
            } else {
                Ok(s)
            }
        }
        other => serde_json::to_string(&other).map_err(|err| {
            AppError::Llm(format!("failed to serialize tool call arguments: {err}"))
        }),
    }
}

#[async_trait]
impl LlmClient for OpenAiCompatClient {
    async fn chat_completion(&self, req: LlmChatRequest) -> AppResult<LlmChatResponse> {
        let model = if req.model.trim().is_empty() {
            self.default_model.as_str()
        } else {
            req.model.as_str()
        };

        if model.is_empty() {
            return Err(AppError::Llm("LLM model must not be empty".to_string()));
        }

        let tools: Vec<WireTool<'_>> = req.tools.iter().map(WireTool::from).collect();
        let tool_choice = if tools.is_empty() { None } else { Some("auto") };
        let payload = WireChatRequest {
            model,
            messages: req.messages.iter().map(WireMessage::from).collect(),
            tools,
            tool_choice,
            temperature: req.temperature.or(self.default_temperature),
        };

        let mut http_req = self.http.post(self.endpoint_url()).json(&payload);
        if let Some(ref key) = self.api_key {
            http_req = http_req.bearer_auth(key);
        }

        let resp = http_req
            .send()
            .await
            .map_err(|err| AppError::Llm(format!("LLM request failed: {err}")))?;

        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|err| AppError::Llm(format!("failed to read LLM response body: {err}")))?;

        if !status.is_success() {
            let snippet = truncate_snippet(&body, ERROR_BODY_SNIPPET_LIMIT);
            return Err(AppError::Llm(format!(
                "LLM API returned HTTP {status}: {snippet}"
            )));
        }

        let parsed: WireChatResponse = serde_json::from_str(&body).map_err(|err| {
            let snippet = truncate_snippet(&body, ERROR_BODY_SNIPPET_LIMIT);
            AppError::Llm(format!("invalid LLM JSON response ({err}): {snippet}"))
        })?;

        let choice = parsed
            .choices
            .into_iter()
            .next()
            .ok_or_else(|| AppError::Llm("LLM response contained no choices".to_string()))?;

        let content = extract_content(choice.message.content);
        let mut tool_calls = Vec::with_capacity(choice.message.tool_calls.len());
        for tc in choice.message.tool_calls {
            let id = if tc.id.trim().is_empty() {
                format!("call_{}", Uuid::new_v4().simple())
            } else {
                tc.id
            };
            let arguments = extract_arguments(tc.function.arguments)?;
            tool_calls.push(ToolCallSpec {
                id,
                name: tc.function.name,
                arguments,
            });
        }

        Ok(LlmChatResponse {
            content,
            tool_calls,
            finish_reason: choice.finish_reason,
        })
    }
}
