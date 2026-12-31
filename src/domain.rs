use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const REDACTED_VALUE: &str = "***REDACTED***";

fn default_true() -> bool {
    true
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "authorization" | "proxy-authorization" | "x-api-key" | "api-key" | "cookie" | "set-cookie"
    ) || lower.contains("token")
        || lower.contains("secret")
        || lower.contains("password")
        || lower.contains("api_key")
        || lower.contains("apikey")
}

fn redact_map(map: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    map.iter()
        .map(|(k, v)| {
            let val = if is_sensitive_key(k) {
                REDACTED_VALUE.to_string()
            } else {
                v.clone()
            };
            (k.clone(), val)
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    Http,
    Grpc,
    Mcp,
}

impl Protocol {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Grpc => "grpc",
            Self::Mcp => "mcp",
        }
    }
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Protocol {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "http" | "rest" => Ok(Self::Http),
            "grpc" => Ok(Self::Grpc),
            "mcp" => Ok(Self::Mcp),
            other => Err(format!(
                "unsupported protocol '{other}' (expected http, grpc, or mcp)"
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthConfig {
    Bearer {
        token: String,
    },
    ApiKey {
        header: String,
        key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
    },
    Basic {
        username: String,
        password: String,
    },
}

impl AuthConfig {
    pub fn redacted(&self) -> Self {
        match self {
            Self::Bearer { .. } => Self::Bearer {
                token: REDACTED_VALUE.to_string(),
            },
            Self::ApiKey { header, prefix, .. } => Self::ApiKey {
                header: header.clone(),
                key: REDACTED_VALUE.to_string(),
                prefix: prefix.clone(),
            },
            Self::Basic { username, .. } => Self::Basic {
                username: username.clone(),
                password: REDACTED_VALUE.to_string(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HttpOperationDef {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub method: String,
    pub path_template: String,
    #[serde(default = "default_object_schema")]
    pub input_schema: Value,
}

fn default_object_schema() -> Value {
    serde_json::json!({
        "type": "object",
        "properties": {}
    })
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HttpAppConfig {
    pub base_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub openapi_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub openapi_spec: Option<Value>,
    #[serde(default)]
    pub operations: Vec<HttpOperationDef>,
    #[serde(default)]
    pub allow_raw_request: bool,
    #[serde(default)]
    pub default_headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

impl HttpAppConfig {
    pub fn redacted(&self) -> Self {
        Self {
            base_url: self.base_url.clone(),
            openapi_url: self.openapi_url.clone(),
            openapi_spec: self.openapi_spec.clone(),
            operations: self.operations.clone(),
            allow_raw_request: self.allow_raw_request,
            default_headers: redact_map(&self.default_headers),
            auth: self.auth.as_ref().map(AuthConfig::redacted),
            timeout_secs: self.timeout_secs,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrpcAppConfig {
    pub endpoint: String,
    #[serde(default)]
    pub use_tls: bool,
    #[serde(default = "default_true")]
    pub use_reflection: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub descriptor_set_base64: Option<String>,
    #[serde(default)]
    pub default_metadata: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

impl GrpcAppConfig {
    pub fn redacted(&self) -> Self {
        Self {
            endpoint: self.endpoint.clone(),
            use_tls: self.use_tls,
            use_reflection: self.use_reflection,
            descriptor_set_base64: self.descriptor_set_base64.clone(),
            default_metadata: redact_map(&self.default_metadata),
            auth: self.auth.as_ref().map(AuthConfig::redacted),
            timeout_secs: self.timeout_secs,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum McpTransport {
    StreamableHttp {
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth: Option<AuthConfig>,
    },
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
    },
}

impl McpTransport {
    pub fn redacted(&self) -> Self {
        match self {
            Self::StreamableHttp { url, headers, auth } => Self::StreamableHttp {
                url: url.clone(),
                headers: redact_map(headers),
                auth: auth.as_ref().map(AuthConfig::redacted),
            },
            Self::Stdio { command, args, env } => Self::Stdio {
                command: command.clone(),
                args: args.clone(),
                env: redact_map(env),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpAppConfig {
    pub transport: McpTransport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

impl McpAppConfig {
    pub fn redacted(&self) -> Self {
        Self {
            transport: self.transport.redacted(),
            timeout_secs: self.timeout_secs,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "protocol", content = "config", rename_all = "lowercase")]
pub enum AppProtocolConfig {
    Http(HttpAppConfig),
    Grpc(GrpcAppConfig),
    Mcp(McpAppConfig),
}

impl AppProtocolConfig {
    pub fn protocol(&self) -> Protocol {
        match self {
            Self::Http(_) => Protocol::Http,
            Self::Grpc(_) => Protocol::Grpc,
            Self::Mcp(_) => Protocol::Mcp,
        }
    }

    pub fn redacted(&self) -> Self {
        match self {
            Self::Http(c) => Self::Http(c.redacted()),
            Self::Grpc(c) => Self::Grpc(c.redacted()),
            Self::Mcp(c) => Self::Mcp(c.redacted()),
        }
    }

    /// Parses a protocol-specific JSON config object given an explicit `Protocol`.
    pub fn from_protocol_and_value(
        protocol: Protocol,
        value: Value,
    ) -> Result<Self, serde_json::Error> {
        match protocol {
            Protocol::Http => serde_json::from_value(value).map(Self::Http),
            Protocol::Grpc => serde_json::from_value(value).map(Self::Grpc),
            Protocol::Mcp => serde_json::from_value(value).map(Self::Mcp),
        }
    }

    /// Returns the inner protocol-specific config serialized as a JSON value.
    pub fn inner_value(&self) -> Result<Value, serde_json::Error> {
        match self {
            Self::Http(c) => serde_json::to_value(c),
            Self::Grpc(c) => serde_json::to_value(c),
            Self::Mcp(c) => serde_json::to_value(c),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManagedApp {
    pub id: String,
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub protocol: Protocol,
    pub config: AppProtocolConfig,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl ManagedApp {
    pub fn redacted(&self) -> Self {
        Self {
            id: self.id.clone(),
            slug: self.slug.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            protocol: self.protocol,
            config: self.config.redacted(),
            enabled: self.enabled,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateAppInput {
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub config: AppProtocolConfig,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UpdateAppInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<AppProtocolConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ToolMetadata {
    Http {
        method: String,
        path_template: String,
        #[serde(default)]
        path_params: Vec<String>,
        #[serde(default)]
        query_params: Vec<String>,
        #[serde(default)]
        has_body: bool,
        #[serde(default)]
        is_raw: bool,
    },
    Grpc {
        service: String,
        method: String,
        input_type: String,
        output_type: String,
        #[serde(default)]
        is_server_streaming: bool,
    },
    Mcp {
        tool_name: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredTool {
    pub id: String,
    pub app_id: String,
    pub app_slug: String,
    pub name: String,
    pub qualified_name: String,
    #[serde(default)]
    pub description: String,
    pub protocol: Protocol,
    #[serde(default = "default_object_schema")]
    pub input_schema: Value,
    pub metadata: ToolMetadata,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChatRole {
    System,
    User,
    Assistant,
    Tool,
}

impl ChatRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::Tool => "tool",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallSpec {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: ChatRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCallSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCallRecord {
    pub call_id: String,
    pub app_id: String,
    pub app_slug: String,
    pub tool_name: String,
    pub protocol: Protocol,
    pub arguments: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub success: bool,
    pub duration_ms: u64,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    Running,
    Completed,
    Failed,
}

impl RunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSession {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default)]
    pub app_ids: Vec<String>,
    #[serde(default)]
    pub messages: Vec<ChatMessage>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentRun {
    pub id: String,
    pub session_id: String,
    pub prompt: String,
    #[serde(default)]
    pub app_ids: Vec<String>,
    pub status: RunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_response: Option<String>,
    #[serde(default)]
    pub tool_calls: Vec<ToolCallRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunAgentInput {
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default)]
    pub app_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_steps: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum AgentEvent {
    RunStarted {
        run_id: String,
        session_id: String,
        timestamp: DateTime<Utc>,
    },
    Thinking {
        run_id: String,
        session_id: String,
        step: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
        timestamp: DateTime<Utc>,
    },
    ToolCallStarted {
        run_id: String,
        session_id: String,
        call_id: String,
        app_id: String,
        app_slug: String,
        tool_name: String,
        protocol: Protocol,
        arguments: Value,
        timestamp: DateTime<Utc>,
    },
    ToolCallProgress {
        run_id: String,
        session_id: String,
        call_id: String,
        app_id: String,
        app_slug: String,
        tool_name: String,
        elapsed_ms: u64,
        message: String,
        timestamp: DateTime<Utc>,
    },
    ToolCallCompleted {
        run_id: String,
        session_id: String,
        call_id: String,
        app_id: String,
        app_slug: String,
        tool_name: String,
        protocol: Protocol,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        success: bool,
        duration_ms: u64,
        timestamp: DateTime<Utc>,
    },
    Completed {
        run_id: String,
        session_id: String,
        final_response: String,
        timestamp: DateTime<Utc>,
    },
    Failed {
        run_id: String,
        session_id: String,
        error: String,
        timestamp: DateTime<Utc>,
    },
}

impl AgentEvent {
    pub fn event_type(&self) -> &'static str {
        match self {
            Self::RunStarted { .. } => "run_started",
            Self::Thinking { .. } => "thinking",
            Self::ToolCallStarted { .. } => "tool_call_started",
            Self::ToolCallProgress { .. } => "tool_call_progress",
            Self::ToolCallCompleted { .. } => "tool_call_completed",
            Self::Completed { .. } => "completed",
            Self::Failed { .. } => "failed",
        }
    }

    pub fn run_id(&self) -> &str {
        match self {
            Self::RunStarted { run_id, .. }
            | Self::Thinking { run_id, .. }
            | Self::ToolCallStarted { run_id, .. }
            | Self::ToolCallProgress { run_id, .. }
            | Self::ToolCallCompleted { run_id, .. }
            | Self::Completed { run_id, .. }
            | Self::Failed { run_id, .. } => run_id,
        }
    }

    pub fn session_id(&self) -> &str {
        match self {
            Self::RunStarted { session_id, .. }
            | Self::Thinking { session_id, .. }
            | Self::ToolCallStarted { session_id, .. }
            | Self::ToolCallProgress { session_id, .. }
            | Self::ToolCallCompleted { session_id, .. }
            | Self::Completed { session_id, .. }
            | Self::Failed { session_id, .. } => session_id,
        }
    }

    pub fn timestamp(&self) -> DateTime<Utc> {
        match self {
            Self::RunStarted { timestamp, .. }
            | Self::Thinking { timestamp, .. }
            | Self::ToolCallStarted { timestamp, .. }
            | Self::ToolCallProgress { timestamp, .. }
            | Self::ToolCallCompleted { timestamp, .. }
            | Self::Completed { timestamp, .. }
            | Self::Failed { timestamp, .. } => *timestamp,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolExecutionResult {
    pub output: Value,
    #[serde(default)]
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}
