use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use futures::Stream;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::AppConfig;
use crate::domain::{
    AgentEvent, AgentRun, AgentSession, ChatMessage, CreateAppInput, DiscoveredTool, ManagedApp,
    Protocol, RunAgentInput, ToolCallSpec, ToolExecutionResult, UpdateAppInput,
};
use crate::error::AppResult;

pub type AgentEventStream = Pin<Box<dyn Stream<Item = AppResult<AgentEvent>> + Send>>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LlmToolDef {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LlmChatRequest {
    pub model: String,
    pub messages: Vec<ChatMessage>,
    #[serde(default)]
    pub tools: Vec<LlmToolDef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmChatResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(default)]
    pub tool_calls: Vec<ToolCallSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_reason: Option<String>,
}

#[async_trait]
pub trait Repository: Send + Sync {
    // Apps
    async fn create_app(&self, app: &ManagedApp) -> AppResult<ManagedApp>;
    async fn get_app(&self, id_or_slug: &str) -> AppResult<Option<ManagedApp>>;
    async fn list_apps(
        &self,
        protocol: Option<Protocol>,
        enabled_only: bool,
    ) -> AppResult<Vec<ManagedApp>>;
    async fn update_app(&self, app: &ManagedApp) -> AppResult<ManagedApp>;
    async fn delete_app(&self, id_or_slug: &str) -> AppResult<Option<String>>;

    // Discovered tools
    async fn replace_app_tools(
        &self,
        app_id: &str,
        tools: &[DiscoveredTool],
    ) -> AppResult<Vec<DiscoveredTool>>;
    async fn list_app_tools(&self, app_id: &str) -> AppResult<Vec<DiscoveredTool>>;
    async fn list_all_tools(&self, protocol: Option<Protocol>) -> AppResult<Vec<DiscoveredTool>>;

    // Sessions
    async fn create_session(&self, session: &AgentSession) -> AppResult<AgentSession>;
    async fn get_session(&self, id: &str) -> AppResult<Option<AgentSession>>;
    async fn list_sessions(&self, limit: Option<usize>) -> AppResult<Vec<AgentSession>>;
    async fn update_session(&self, session: &AgentSession) -> AppResult<AgentSession>;
    async fn append_session_messages(
        &self,
        session_id: &str,
        messages: &[ChatMessage],
    ) -> AppResult<AgentSession>;
    async fn delete_session(&self, id: &str) -> AppResult<bool>;

    // Runs
    async fn create_run(&self, run: &AgentRun) -> AppResult<AgentRun>;
    async fn update_run(&self, run: &AgentRun) -> AppResult<AgentRun>;
    async fn get_run(&self, id: &str) -> AppResult<Option<AgentRun>>;
    async fn list_runs(
        &self,
        session_id: Option<&str>,
        limit: Option<usize>,
    ) -> AppResult<Vec<AgentRun>>;
}

#[async_trait]
pub trait Connector: Send + Sync {
    fn protocol(&self) -> Protocol;
    async fn discover_tools(&self, app: &ManagedApp) -> AppResult<Vec<DiscoveredTool>>;
    async fn invoke(
        &self,
        app: &ManagedApp,
        tool: &DiscoveredTool,
        arguments: Value,
    ) -> AppResult<ToolExecutionResult>;
}

#[async_trait]
pub trait ToolDispatcher: Send + Sync {
    async fn discover_tools(&self, app: &ManagedApp) -> AppResult<Vec<DiscoveredTool>>;
    async fn invoke(
        &self,
        app: &ManagedApp,
        tool: &DiscoveredTool,
        arguments: Value,
    ) -> AppResult<ToolExecutionResult>;
}

#[async_trait]
pub trait LlmClient: Send + Sync {
    async fn chat_completion(&self, req: LlmChatRequest) -> AppResult<LlmChatResponse>;
}

#[async_trait]
pub trait AgentService: Send + Sync {
    async fn run_agent(&self, input: RunAgentInput) -> AppResult<AgentRun>;
    async fn stream_agent(&self, input: RunAgentInput) -> AppResult<AgentEventStream>;

    async fn register_app(&self, input: CreateAppInput) -> AppResult<ManagedApp>;
    async fn get_app(&self, id_or_slug: &str) -> AppResult<ManagedApp>;
    async fn list_apps(
        &self,
        protocol: Option<Protocol>,
        enabled_only: bool,
    ) -> AppResult<Vec<ManagedApp>>;
    async fn update_app(
        &self,
        id_or_slug: &str,
        input: UpdateAppInput,
    ) -> AppResult<ManagedApp>;
    async fn delete_app(&self, id_or_slug: &str) -> AppResult<String>;

    async fn discover_app_tools(&self, id_or_slug: &str) -> AppResult<Vec<DiscoveredTool>>;
    async fn list_tools(&self, protocol: Option<Protocol>) -> AppResult<Vec<DiscoveredTool>>;
    async fn list_app_tools(&self, id_or_slug: &str) -> AppResult<Vec<DiscoveredTool>>;

    async fn get_run(&self, id: &str) -> AppResult<AgentRun>;
    async fn list_runs(
        &self,
        session_id: Option<&str>,
        limit: Option<usize>,
    ) -> AppResult<Vec<AgentRun>>;

    async fn get_session(&self, id: &str) -> AppResult<AgentSession>;
    async fn list_sessions(&self, limit: Option<usize>) -> AppResult<Vec<AgentSession>>;
    async fn delete_session(&self, id: &str) -> AppResult<bool>;
}

#[derive(Clone)]
pub struct AppServices {
    pub agent: Arc<dyn AgentService>,
    pub repo: Arc<dyn Repository>,
    pub config: Arc<AppConfig>,
}
