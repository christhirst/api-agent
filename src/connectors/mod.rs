//! External application connectors (HTTP, gRPC, MCP) and dispatching registry.

pub mod grpc;
pub mod http;
pub mod mcp;

pub use grpc::GrpcConnector;
pub use http::HttpConnector;
pub use mcp::McpConnector;

use async_trait::async_trait;
use serde_json::Value;

use crate::domain::{DiscoveredTool, ManagedApp, Protocol, ToolExecutionResult};
use crate::error::AppResult;
use crate::traits::{Connector, ToolDispatcher};

/// Dispatches discovery and invocation requests to the appropriate protocol connector.
#[derive(Clone, Default)]
pub struct ConnectorRegistry {
    http: HttpConnector,
    grpc: GrpcConnector,
    mcp: McpConnector,
}

impl ConnectorRegistry {
    pub fn new() -> Self {
        Self {
            http: HttpConnector::new(),
            grpc: GrpcConnector::new(),
            mcp: McpConnector::new(),
        }
    }

    pub fn connector_for(&self, protocol: Protocol) -> &dyn Connector {
        match protocol {
            Protocol::Http => &self.http,
            Protocol::Grpc => &self.grpc,
            Protocol::Mcp => &self.mcp,
        }
    }
}

#[async_trait]
impl ToolDispatcher for ConnectorRegistry {
    async fn discover_tools(&self, app: &ManagedApp) -> AppResult<Vec<DiscoveredTool>> {
        self.connector_for(app.protocol).discover_tools(app).await
    }

    async fn invoke(
        &self,
        app: &ManagedApp,
        tool: &DiscoveredTool,
        arguments: Value,
    ) -> AppResult<ToolExecutionResult> {
        self.connector_for(tool.protocol)
            .invoke(app, tool, arguments)
            .await
    }
}
