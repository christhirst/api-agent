//! MCP Server over Streamable HTTP and stdio.

use std::str::FromStr;
use std::sync::Arc;

use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, ServerHandler, ServiceExt, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::{AppProtocolConfig, CreateAppInput, Protocol, RunAgentInput};
use crate::error::{AppError, AppResult};
use crate::traits::AppServices;

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RunAgentParams {
    /// Natural-language instruction or task for the agent to execute.
    pub prompt: String,
    /// Optional existing session ID to continue a conversation.
    #[serde(default)]
    pub session_id: Option<String>,
    /// Optional list of app IDs or slugs to scope tool selection.
    #[serde(default)]
    pub app_ids: Option<Vec<String>>,
    /// Optional maximum number of agent reasoning/tool-calling steps.
    #[serde(default)]
    pub max_steps: Option<usize>,
    /// Optional LLM model override for this run.
    #[serde(default)]
    pub model: Option<String>,
    /// Optional additional system instructions appended to the agent system prompt.
    #[serde(default)]
    pub system_prompt: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RegisterAppParams {
    /// Unique URL-safe slug identifying the app.
    pub slug: String,
    /// Human-readable display name.
    pub name: String,
    /// Optional description of the app and its capabilities.
    #[serde(default)]
    pub description: String,
    /// Protocol: "http", "grpc", or "mcp".
    pub protocol: String,
    /// JSON string containing protocol-specific app configuration.
    pub config_json: String,
    /// Whether the app is enabled for agent use.
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteAppParams {
    /// App ID or slug to delete.
    pub id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DiscoverAppToolsParams {
    /// App ID or slug to discover tools from.
    pub app_id: String,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct ListToolsParams {
    /// Optional app ID or slug to filter tools.
    #[serde(default)]
    pub app_id: Option<String>,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct ListRunsParams {
    /// Optional session ID to filter runs.
    #[serde(default)]
    pub session_id: Option<String>,
    /// Optional maximum number of runs to return.
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetRunParams {
    /// Run ID to fetch.
    pub id: String,
}

fn json_ok<T: Serialize>(value: &T) -> Result<CallToolResult, ErrorData> {
    let block = ContentBlock::json(value)?;
    Ok(CallToolResult::success(vec![block]))
}

fn tool_err(err: AppError) -> Result<CallToolResult, ErrorData> {
    Ok(CallToolResult::error(vec![ContentBlock::text(
        err.to_string(),
    )]))
}

/// MCP server exposing `api-agent` capabilities as tools.
#[derive(Clone)]
pub struct ApiAgentMcpServer {
    services: AppServices,
    tool_router: ToolRouter<Self>,
}

impl ApiAgentMcpServer {
    pub fn new(services: AppServices) -> Self {
        Self {
            services,
            tool_router: Self::tool_router(),
        }
    }
}

#[tool_router]
impl ApiAgentMcpServer {
    #[tool(
        description = "Run the api-agent loop for a prompt with optional session, app scoping, step limit, and model override."
    )]
    async fn run_agent(
        &self,
        Parameters(params): Parameters<RunAgentParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let prompt = params.prompt.trim().to_string();
        if prompt.is_empty() {
            return tool_err(AppError::BadRequest("prompt must not be empty".to_string()));
        }
        let input = RunAgentInput {
            prompt,
            session_id: params.session_id.filter(|s| !s.trim().is_empty()),
            app_ids: params.app_ids.unwrap_or_default(),
            max_steps: params.max_steps,
            model: params.model.filter(|s| !s.trim().is_empty()),
            system_prompt: params.system_prompt.filter(|s| !s.trim().is_empty()),
        };
        match self.services.agent.run_agent(input).await {
            Ok(run) => json_ok(&run),
            Err(err) => tool_err(err),
        }
    }

    #[tool(description = "List all registered managed apps (with sensitive credentials redacted).")]
    async fn list_apps(&self) -> Result<CallToolResult, ErrorData> {
        match self.services.agent.list_apps(None, false).await {
            Ok(apps) => {
                let redacted: Vec<_> = apps.into_iter().map(|a| a.redacted()).collect();
                json_ok(&redacted)
            }
            Err(err) => tool_err(err),
        }
    }

    #[tool(description = "Register a new external HTTP, gRPC, or MCP app.")]
    async fn register_app(
        &self,
        Parameters(params): Parameters<RegisterAppParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let protocol = match Protocol::from_str(&params.protocol) {
            Ok(p) => p,
            Err(msg) => return tool_err(AppError::BadRequest(msg)),
        };
        let raw_config: Value = match serde_json::from_str(&params.config_json) {
            Ok(v) => v,
            Err(err) => {
                return tool_err(AppError::BadRequest(format!("invalid config_json: {err}")));
            }
        };
        let config = match AppProtocolConfig::from_protocol_and_value(protocol, raw_config) {
            Ok(c) => c,
            Err(err) => {
                return tool_err(AppError::BadRequest(format!(
                    "config_json does not match protocol '{protocol}': {err}"
                )));
            }
        };
        let input = CreateAppInput {
            slug: params.slug,
            name: params.name,
            description: params.description,
            config,
            enabled: params.enabled,
        };
        match self.services.agent.register_app(input).await {
            Ok(app) => json_ok(&app.redacted()),
            Err(err) => tool_err(err),
        }
    }

    #[tool(description = "Delete a registered app by ID or slug.")]
    async fn delete_app(
        &self,
        Parameters(params): Parameters<DeleteAppParams>,
    ) -> Result<CallToolResult, ErrorData> {
        match self.services.agent.delete_app(&params.id).await {
            Ok(deleted_id) => json_ok(&serde_json::json!({
                "deleted": true,
                "id": deleted_id,
            })),
            Err(err) => tool_err(err),
        }
    }

    #[tool(description = "Discover and refresh available tools exposed by a registered app.")]
    async fn discover_app_tools(
        &self,
        Parameters(params): Parameters<DiscoverAppToolsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        match self.services.agent.discover_app_tools(&params.app_id).await {
            Ok(tools) => json_ok(&serde_json::json!({
                "app_id": params.app_id,
                "tools": tools,
            })),
            Err(err) => tool_err(err),
        }
    }

    #[tool(description = "List discovered tools, optionally filtered by app ID or slug.")]
    async fn list_tools(
        &self,
        Parameters(params): Parameters<ListToolsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let result = match params
            .app_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(app_id) => self.services.agent.list_app_tools(app_id).await,
            None => self.services.agent.list_tools(None).await,
        };
        match result {
            Ok(tools) => json_ok(&tools),
            Err(err) => tool_err(err),
        }
    }

    #[tool(
        description = "List recorded agent runs, optionally filtered by session ID and limited."
    )]
    async fn list_runs(
        &self,
        Parameters(params): Parameters<ListRunsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let session_id = params
            .session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match self
            .services
            .agent
            .list_runs(session_id, params.limit)
            .await
        {
            Ok(runs) => json_ok(&runs),
            Err(err) => tool_err(err),
        }
    }

    #[tool(description = "Retrieve a specific agent run by ID.")]
    async fn get_run(
        &self,
        Parameters(params): Parameters<GetRunParams>,
    ) -> Result<CallToolResult, ErrorData> {
        match self.services.agent.get_run(&params.id).await {
            Ok(run) => json_ok(&run),
            Err(err) => tool_err(err),
        }
    }
}

#[tool_handler(
    router = self.tool_router,
    name = "api-agent",
    instructions = "LLM-powered agent service for managing and invoking external HTTP, gRPC, and MCP apps."
)]
impl ServerHandler for ApiAgentMcpServer {}

/// Builds a Streamable HTTP MCP service suitable for mounting at `/mcp` in Axum.
///
/// Allowed-host validation is disabled so non-localhost `Host` headers work behind reverse proxies.
pub fn mcp_http_service(
    services: AppServices,
) -> StreamableHttpService<ApiAgentMcpServer, LocalSessionManager> {
    let config = StreamableHttpServerConfig::default().disable_allowed_hosts();
    StreamableHttpService::new(
        move || Ok(ApiAgentMcpServer::new(services.clone())),
        Arc::new(LocalSessionManager::default()),
        config,
    )
}

/// Runs the MCP server over stdin/stdout until the peer disconnects.
pub async fn serve_mcp_stdio(services: AppServices) -> AppResult<()> {
    let server = ApiAgentMcpServer::new(services);
    let running = server
        .serve(rmcp::transport::io::stdio())
        .await
        .map_err(|err| AppError::Internal(format!("MCP stdio initialization failed: {err}")))?;
    running
        .waiting()
        .await
        .map_err(|err| AppError::Internal(format!("MCP stdio server error: {err}")))?;
    Ok(())
}
