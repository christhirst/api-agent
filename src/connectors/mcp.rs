//! MCP (Model Context Protocol) client connector supporting Streamable HTTP and Stdio transports.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use reqwest::header::{AUTHORIZATION, HeaderName, HeaderValue};
use rmcp::ServiceExt;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ContentBlock, ResourceContents, Tool as McpTool,
};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::{StreamableHttpClientTransport, TokioChildProcess};
use serde_json::{Map, Value, json};
use tokio::process::Command;

use crate::domain::{
    AppProtocolConfig, AuthConfig, DiscoveredTool, ManagedApp, McpAppConfig, McpTransport,
    Protocol, ToolExecutionResult, ToolMetadata,
};
use crate::error::{AppError, AppResult};
use crate::traits::Connector;

const DEFAULT_TIMEOUT_SECS: u64 = 30;

#[derive(Clone, Default)]
pub struct McpConnector;

impl McpConnector {
    pub fn new() -> Self {
        Self
    }

    fn mcp_config(app: &ManagedApp) -> AppResult<&McpAppConfig> {
        match &app.config {
            AppProtocolConfig::Mcp(cfg) => Ok(cfg),
            other => Err(AppError::BadRequest(format!(
                "expected mcp app config for '{}', got {}",
                app.slug,
                other.protocol()
            ))),
        }
    }

    fn timeout_duration(cfg: &McpAppConfig) -> Duration {
        Duration::from_secs(cfg.timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS))
    }

    fn build_http_transport(
        url: &str,
        headers: &BTreeMap<String, String>,
        auth: Option<&AuthConfig>,
    ) -> AppResult<StreamableHttpClientTransport<reqwest::Client>> {
        let mut custom_headers: HashMap<HeaderName, HeaderValue> = HashMap::new();
        for (k, v) in headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| AppError::BadRequest(format!("invalid MCP header name '{k}': {e}")))?;
            let value = HeaderValue::from_str(v).map_err(|e| {
                AppError::BadRequest(format!("invalid MCP header value for '{k}': {e}"))
            })?;
            custom_headers.insert(name, value);
        }

        let mut config = StreamableHttpClientTransportConfig::with_uri(url.to_string());
        if let Some(auth) = auth {
            match auth {
                AuthConfig::Bearer { token } => {
                    // rmcp expects the raw bearer token without the "Bearer " prefix.
                    config = config.auth_header(token.clone());
                }
                AuthConfig::ApiKey {
                    header,
                    key,
                    prefix,
                } => {
                    let name = HeaderName::from_bytes(header.as_bytes()).map_err(|e| {
                        AppError::BadRequest(format!(
                            "invalid MCP api_key header name '{header}': {e}"
                        ))
                    })?;
                    let raw = match prefix.as_deref().map(str::trim).filter(|p| !p.is_empty()) {
                        Some(p) => format!("{p} {key}"),
                        None => key.clone(),
                    };
                    let val = HeaderValue::from_str(&raw).map_err(|e| {
                        AppError::BadRequest(format!(
                            "invalid MCP api_key header value for '{header}': {e}"
                        ))
                    })?;
                    custom_headers.insert(name, val);
                }
                AuthConfig::Basic { username, password } => {
                    let encoded = BASE64.encode(format!("{username}:{password}"));
                    let val = HeaderValue::from_str(&format!("Basic {encoded}")).map_err(|e| {
                        AppError::BadRequest(format!("invalid MCP basic auth header: {e}"))
                    })?;
                    custom_headers.insert(AUTHORIZATION, val);
                }
            }
        }

        if !custom_headers.is_empty() {
            config = config.custom_headers(custom_headers);
        }

        Ok(StreamableHttpClientTransport::from_config(config))
    }

    fn build_stdio_transport(
        command: &str,
        args: &[String],
        env: &BTreeMap<String, String>,
    ) -> AppResult<TokioChildProcess> {
        let mut cmd = Command::new(command);
        cmd.args(args);
        cmd.envs(env);
        TokioChildProcess::new(cmd).map_err(|e| {
            AppError::Connector(format!(
                "failed to spawn MCP stdio process '{command}': {e}"
            ))
        })
    }

    async fn list_with_transport<T, E, A>(
        transport: T,
        timeout: Duration,
    ) -> AppResult<Vec<McpTool>>
    where
        T: rmcp::transport::IntoTransport<rmcp::RoleClient, E, A> + Send + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        tokio::time::timeout(timeout, async {
            let client = ()
                .serve(transport)
                .await
                .map_err(|e| AppError::Connector(format!("MCP client initialize failed: {e}")))?;
            let result = client
                .list_all_tools()
                .await
                .map_err(|e| AppError::Connector(format!("MCP tools/list failed: {e}")));
            let _ = client.cancel().await;
            result
        })
        .await
        .map_err(|_| {
            AppError::Connector(format!(
                "MCP tools/list timed out after {}s",
                timeout.as_secs()
            ))
        })?
    }

    async fn call_with_transport<T, E, A>(
        transport: T,
        params: CallToolRequestParams,
        timeout: Duration,
    ) -> AppResult<CallToolResult>
    where
        T: rmcp::transport::IntoTransport<rmcp::RoleClient, E, A> + Send + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        let tool_name = params.name.to_string();
        tokio::time::timeout(timeout, async {
            let client = ()
                .serve(transport)
                .await
                .map_err(|e| AppError::Connector(format!("MCP client initialize failed: {e}")))?;
            let result = client.call_tool(params).await.map_err(|e| {
                AppError::Connector(format!("MCP tools/call '{tool_name}' failed: {e}"))
            });
            let _ = client.cancel().await;
            result
        })
        .await
        .map_err(|_| {
            AppError::Connector(format!(
                "MCP tools/call '{tool_name}' timed out after {}s",
                timeout.as_secs()
            ))
        })?
    }
}

#[async_trait]
impl Connector for McpConnector {
    fn protocol(&self) -> Protocol {
        Protocol::Mcp
    }

    async fn discover_tools(&self, app: &ManagedApp) -> AppResult<Vec<DiscoveredTool>> {
        let cfg = Self::mcp_config(app)?;
        let timeout = Self::timeout_duration(cfg);

        let mcp_tools = match &cfg.transport {
            McpTransport::StreamableHttp { url, headers, auth } => {
                let transport = Self::build_http_transport(url, headers, auth.as_ref())?;
                Self::list_with_transport(transport, timeout).await?
            }
            McpTransport::Stdio { command, args, env } => {
                let transport = Self::build_stdio_transport(command, args, env)?;
                Self::list_with_transport(transport, timeout).await?
            }
        };

        let tools = mcp_tools
            .into_iter()
            .map(|t| {
                let tool_name = t.name.to_string();
                let description = t.description.map(|d| d.to_string()).unwrap_or_default();
                let input_schema = Value::Object(t.input_schema.as_ref().clone());
                DiscoveredTool {
                    id: format!("{}:{tool_name}", app.id),
                    app_id: app.id.clone(),
                    app_slug: app.slug.clone(),
                    name: tool_name.clone(),
                    qualified_name: format!("{}__{tool_name}", app.slug),
                    description,
                    protocol: Protocol::Mcp,
                    input_schema,
                    metadata: ToolMetadata::Mcp { tool_name },
                    updated_at: Utc::now(),
                }
            })
            .collect();

        Ok(tools)
    }

    async fn invoke(
        &self,
        app: &ManagedApp,
        tool: &DiscoveredTool,
        arguments: Value,
    ) -> AppResult<ToolExecutionResult> {
        let cfg = Self::mcp_config(app)?;
        let timeout = Self::timeout_duration(cfg);

        let tool_name = match &tool.metadata {
            ToolMetadata::Mcp { tool_name } => tool_name.clone(),
            _ => {
                return Err(AppError::BadRequest(format!(
                    "tool '{}' does not have MCP metadata",
                    tool.name
                )));
            }
        };

        let args_map: Map<String, Value> = match arguments {
            Value::Null => Map::new(),
            Value::Object(m) => m,
            other => {
                return Err(AppError::BadRequest(format!(
                    "MCP tool '{tool_name}' expects a JSON object argument, got {other}"
                )));
            }
        };

        let params = CallToolRequestParams::new(tool_name).with_arguments(args_map);

        let result = match &cfg.transport {
            McpTransport::StreamableHttp { url, headers, auth } => {
                let transport = Self::build_http_transport(url, headers, auth.as_ref())?;
                Self::call_with_transport(transport, params, timeout).await?
            }
            McpTransport::Stdio { command, args, env } => {
                let transport = Self::build_stdio_transport(command, args, env)?;
                Self::call_with_transport(transport, params, timeout).await?
            }
        };

        Ok(convert_call_result(result))
    }
}

fn convert_call_result(result: CallToolResult) -> ToolExecutionResult {
    let is_error = result.is_error.unwrap_or(false);

    let output = if let Some(structured) = result.structured_content {
        structured
    } else {
        let mut blocks: Vec<Value> = result
            .content
            .into_iter()
            .map(convert_content_block)
            .collect();
        match blocks.len() {
            0 => Value::Null,
            1 => blocks.remove(0),
            _ => Value::Array(blocks),
        }
    };

    let error = if is_error {
        Some(match &output {
            Value::String(s) => s.clone(),
            Value::Null => "MCP tool returned an error".to_string(),
            other => other.to_string(),
        })
    } else {
        None
    };

    ToolExecutionResult {
        output,
        is_error,
        error,
    }
}

fn convert_content_block(block: ContentBlock) -> Value {
    match block {
        ContentBlock::Text(text) => {
            serde_json::from_str::<Value>(&text.text).unwrap_or(Value::String(text.text))
        }
        ContentBlock::Resource(embedded) => match embedded.resource {
            ResourceContents::TextResourceContents {
                uri,
                mime_type,
                text,
                ..
            } => {
                let parsed = serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text));
                json!({
                    "type": "resource",
                    "uri": uri,
                    "mime_type": mime_type,
                    "content": parsed,
                })
            }
            ResourceContents::BlobResourceContents {
                uri,
                mime_type,
                blob,
                ..
            } => json!({
                "type": "resource",
                "uri": uri,
                "mime_type": mime_type,
                "blob": blob,
            }),
            other => serde_json::to_value(other).unwrap_or_else(|_| json!({ "type": "resource" })),
        },
        ContentBlock::Image(img) => json!({
            "type": "image",
            "mime_type": img.mime_type,
            "data": img.data,
        }),
        ContentBlock::Audio(aud) => json!({
            "type": "audio",
            "mime_type": aud.mime_type,
            "data": aud.data,
        }),
        ContentBlock::ResourceLink(link) => {
            serde_json::to_value(link).unwrap_or_else(|_| json!({ "type": "resource_link" }))
        }
        other => serde_json::to_value(other).unwrap_or_else(|_| json!({ "type": "unknown" })),
    }
}
