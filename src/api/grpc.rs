//! gRPC API with gRPC-Web and Server Reflection (v1 & v1alpha).

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::str::FromStr;

use futures::{Stream, StreamExt};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};
use tonic::transport::Server;
use tonic::transport::server::Connected;
use tonic::{Request, Response, Status};
use tonic_web::GrpcWebLayer;

use crate::api::build_cors_layer;
use crate::domain::{
    AgentEvent, AgentRun, AgentSession, AppProtocolConfig, ChatMessage, CreateAppInput,
    DiscoveredTool, ManagedApp, Protocol, RunAgentInput, ToolCallRecord, UpdateAppInput,
};
use crate::error::{AppError, AppResult};
use crate::proto::api_agent_service_server::{ApiAgentService, ApiAgentServiceServer};
use crate::proto::{
    AgentEventProto, AgentRunProto, AgentSessionProto, ChatMessageProto, DeleteAppRequest,
    DeleteResponse, DiscoverAppToolsRequest, DiscoverAppToolsResponse, DiscoveredToolProto,
    GetAppRequest, GetRunRequest, GetSessionRequest, ListAppsRequest, ListAppsResponse,
    ListRunsRequest, ListRunsResponse, ListSessionsRequest, ListSessionsResponse, ListToolsRequest,
    ListToolsResponse, ManagedAppProto, RegisterAppRequest, RunAgentRequest, ToolCallRecordProto,
    UpdateAppRequest,
};
use crate::traits::AppServices;

/// Tonic gRPC service implementation wrapping `AppServices`.
#[derive(Clone)]
pub struct ApiAgentGrpcService {
    services: AppServices,
}

impl ApiAgentGrpcService {
    pub fn new(services: AppServices) -> Self {
        Self { services }
    }
}

fn parse_optional_protocol(raw: Option<&str>) -> Result<Option<Protocol>, Status> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => Protocol::from_str(s)
            .map(Some)
            .map_err(Status::invalid_argument),
        None => Ok(None),
    }
}

fn to_json_string<T: serde::Serialize>(value: &T, label: &str) -> Result<String, Status> {
    serde_json::to_string(value)
        .map_err(|err| Status::internal(format!("failed to serialize {label}: {err}")))
}

fn managed_app_to_proto(app: ManagedApp) -> Result<ManagedAppProto, Status> {
    let app = app.redacted();
    let inner = app
        .config
        .inner_value()
        .map_err(|err| Status::internal(format!("failed to serialize app config: {err}")))?;
    let config_json = to_json_string(&inner, "app config")?;
    Ok(ManagedAppProto {
        id: app.id,
        slug: app.slug,
        name: app.name,
        description: app.description,
        protocol: app.protocol.as_str().to_string(),
        config_json,
        enabled: app.enabled,
        created_at: app.created_at.to_rfc3339(),
        updated_at: app.updated_at.to_rfc3339(),
    })
}

fn tool_to_proto(tool: DiscoveredTool) -> Result<DiscoveredToolProto, Status> {
    Ok(DiscoveredToolProto {
        id: tool.id,
        app_id: tool.app_id,
        app_slug: tool.app_slug,
        name: tool.name,
        qualified_name: tool.qualified_name,
        description: tool.description,
        protocol: tool.protocol.as_str().to_string(),
        input_schema_json: to_json_string(&tool.input_schema, "tool input schema")?,
        metadata_json: to_json_string(&tool.metadata, "tool metadata")?,
        updated_at: tool.updated_at.to_rfc3339(),
    })
}

fn tool_call_record_to_proto(record: ToolCallRecord) -> Result<ToolCallRecordProto, Status> {
    let output_json = match record.output {
        Some(ref val) => Some(to_json_string(val, "tool call output")?),
        None => None,
    };
    Ok(ToolCallRecordProto {
        call_id: record.call_id,
        app_id: record.app_id,
        app_slug: record.app_slug,
        tool_name: record.tool_name,
        protocol: record.protocol.as_str().to_string(),
        arguments_json: to_json_string(&record.arguments, "tool call arguments")?,
        output_json,
        error: record.error,
        success: record.success,
        duration_ms: record.duration_ms,
        timestamp: record.timestamp.to_rfc3339(),
    })
}

fn run_to_proto(run: AgentRun) -> Result<AgentRunProto, Status> {
    let mut tool_calls = Vec::with_capacity(run.tool_calls.len());
    for tc in run.tool_calls {
        tool_calls.push(tool_call_record_to_proto(tc)?);
    }
    Ok(AgentRunProto {
        id: run.id,
        session_id: run.session_id,
        prompt: run.prompt,
        app_ids: run.app_ids,
        status: run.status.as_str().to_string(),
        final_response: run.final_response,
        tool_calls,
        error: run.error,
        created_at: run.created_at.to_rfc3339(),
        completed_at: run.completed_at.map(|t| t.to_rfc3339()),
    })
}

fn chat_message_to_proto(msg: ChatMessage) -> Result<ChatMessageProto, Status> {
    let tool_calls_json = if msg.tool_calls.is_empty() {
        None
    } else {
        Some(to_json_string(&msg.tool_calls, "chat message tool_calls")?)
    };
    Ok(ChatMessageProto {
        role: msg.role.as_str().to_string(),
        content: msg.content,
        tool_calls_json,
        tool_call_id: msg.tool_call_id,
        name: msg.name,
    })
}

fn session_to_proto(session: AgentSession) -> Result<AgentSessionProto, Status> {
    let mut messages = Vec::with_capacity(session.messages.len());
    for msg in session.messages {
        messages.push(chat_message_to_proto(msg)?);
    }
    Ok(AgentSessionProto {
        id: session.id,
        title: session.title,
        app_ids: session.app_ids,
        messages,
        created_at: session.created_at.to_rfc3339(),
        updated_at: session.updated_at.to_rfc3339(),
    })
}

fn agent_event_to_proto(event: AgentEvent) -> Result<AgentEventProto, Status> {
    let payload_json = Some(to_json_string(&event, "agent event")?);
    let event_type = event.event_type().to_string();
    let timestamp = event.timestamp().to_rfc3339();

    let mut proto = AgentEventProto {
        event_type,
        run_id: event.run_id().to_string(),
        session_id: event.session_id().to_string(),
        message: None,
        step: None,
        call_id: None,
        app_id: None,
        app_slug: None,
        tool_name: None,
        protocol: None,
        arguments_json: None,
        output_json: None,
        error: None,
        success: None,
        duration_ms: None,
        final_response: None,
        timestamp,
        payload_json,
        elapsed_ms: None,
    };

    match event {
        AgentEvent::RunStarted { .. } => {}
        AgentEvent::Thinking { step, message, .. } => {
            proto.step = Some(step);
            proto.message = message;
        }
        AgentEvent::ToolCallStarted {
            call_id,
            app_id,
            app_slug,
            tool_name,
            protocol,
            arguments,
            ..
        } => {
            proto.call_id = Some(call_id);
            proto.app_id = Some(app_id);
            proto.app_slug = Some(app_slug);
            proto.tool_name = Some(tool_name);
            proto.protocol = Some(protocol.as_str().to_string());
            proto.arguments_json = Some(to_json_string(&arguments, "tool arguments")?);
        }
        AgentEvent::ToolCallProgress {
            call_id,
            app_id,
            app_slug,
            tool_name,
            elapsed_ms,
            message,
            ..
        } => {
            proto.call_id = Some(call_id);
            proto.app_id = Some(app_id);
            proto.app_slug = Some(app_slug);
            proto.tool_name = Some(tool_name);
            proto.elapsed_ms = Some(elapsed_ms);
            proto.message = Some(message);
        }
        AgentEvent::ToolCallCompleted {
            call_id,
            app_id,
            app_slug,
            tool_name,
            protocol,
            output,
            error,
            success,
            duration_ms,
            ..
        } => {
            proto.call_id = Some(call_id);
            proto.app_id = Some(app_id);
            proto.app_slug = Some(app_slug);
            proto.tool_name = Some(tool_name);
            proto.protocol = Some(protocol.as_str().to_string());
            proto.output_json = match output {
                Some(ref v) => Some(to_json_string(v, "tool output")?),
                None => None,
            };
            proto.error = error;
            proto.success = Some(success);
            proto.duration_ms = Some(duration_ms);
        }
        AgentEvent::Completed { final_response, .. } => {
            proto.final_response = Some(final_response);
        }
        AgentEvent::Failed { error, .. } => {
            proto.error = Some(error);
        }
    }

    Ok(proto)
}

fn run_request_to_input(req: RunAgentRequest) -> Result<RunAgentInput, Status> {
    if req.prompt.trim().is_empty() {
        return Err(Status::invalid_argument("prompt must not be empty"));
    }
    Ok(RunAgentInput {
        prompt: req.prompt,
        session_id: req.session_id.filter(|s| !s.trim().is_empty()),
        app_ids: req.app_ids,
        max_steps: req.max_steps.map(|n| n as usize),
        model: req.model.filter(|s| !s.trim().is_empty()),
        system_prompt: req.system_prompt.filter(|s| !s.trim().is_empty()),
    })
}

#[tonic::async_trait]
impl ApiAgentService for ApiAgentGrpcService {
    async fn run_agent(
        &self,
        request: Request<RunAgentRequest>,
    ) -> Result<Response<AgentRunProto>, Status> {
        let input = run_request_to_input(request.into_inner())?;
        let run = self
            .services
            .agent
            .run_agent(input)
            .await
            .map_err(Status::from)?;
        Ok(Response::new(run_to_proto(run)?))
    }

    type StreamAgentStream =
        Pin<Box<dyn Stream<Item = Result<AgentEventProto, Status>> + Send + 'static>>;

    async fn stream_agent(
        &self,
        request: Request<RunAgentRequest>,
    ) -> Result<Response<Self::StreamAgentStream>, Status> {
        let input = run_request_to_input(request.into_inner())?;
        let stream = self
            .services
            .agent
            .stream_agent(input)
            .await
            .map_err(Status::from)?;
        let mapped = stream.map(|item| match item {
            Ok(ev) => agent_event_to_proto(ev),
            Err(err) => Err(Status::from(err)),
        });
        Ok(Response::new(Box::pin(mapped)))
    }

    async fn register_app(
        &self,
        request: Request<RegisterAppRequest>,
    ) -> Result<Response<ManagedAppProto>, Status> {
        let req = request.into_inner();
        let protocol = Protocol::from_str(&req.protocol).map_err(Status::invalid_argument)?;
        let raw_value: Value = serde_json::from_str(&req.config_json)
            .map_err(|err| Status::invalid_argument(format!("invalid config_json: {err}")))?;
        let config =
            AppProtocolConfig::from_protocol_and_value(protocol, raw_value).map_err(|err| {
                Status::invalid_argument(format!(
                    "config_json does not match protocol '{protocol}': {err}"
                ))
            })?;
        let input = CreateAppInput {
            slug: req.slug,
            name: req.name,
            description: req.description,
            config,
            enabled: req.enabled.unwrap_or(true),
        };
        let app = self
            .services
            .agent
            .register_app(input)
            .await
            .map_err(Status::from)?;
        Ok(Response::new(managed_app_to_proto(app)?))
    }

    async fn get_app(
        &self,
        request: Request<GetAppRequest>,
    ) -> Result<Response<ManagedAppProto>, Status> {
        let req = request.into_inner();
        let app = self
            .services
            .agent
            .get_app(&req.id_or_slug)
            .await
            .map_err(Status::from)?;
        Ok(Response::new(managed_app_to_proto(app)?))
    }

    async fn list_apps(
        &self,
        request: Request<ListAppsRequest>,
    ) -> Result<Response<ListAppsResponse>, Status> {
        let req = request.into_inner();
        let protocol = parse_optional_protocol(req.protocol.as_deref())?;
        let apps = self
            .services
            .agent
            .list_apps(protocol, req.enabled_only.unwrap_or(false))
            .await
            .map_err(Status::from)?;
        let mut proto_apps = Vec::with_capacity(apps.len());
        for app in apps {
            proto_apps.push(managed_app_to_proto(app)?);
        }
        Ok(Response::new(ListAppsResponse { apps: proto_apps }))
    }

    async fn update_app(
        &self,
        request: Request<UpdateAppRequest>,
    ) -> Result<Response<ManagedAppProto>, Status> {
        let req = request.into_inner();
        let config = match req.config_json {
            None => None,
            Some(raw_str) => {
                let raw: Value = serde_json::from_str(&raw_str).map_err(|err| {
                    Status::invalid_argument(format!("invalid config_json: {err}"))
                })?;
                let parsed = match serde_json::from_value::<AppProtocolConfig>(raw.clone()) {
                    Ok(tagged) => tagged,
                    Err(_) => {
                        let existing = self
                            .services
                            .agent
                            .get_app(&req.id_or_slug)
                            .await
                            .map_err(Status::from)?;
                        AppProtocolConfig::from_protocol_and_value(existing.protocol, raw).map_err(
                            |err| {
                                Status::invalid_argument(format!(
                                    "invalid config_json for protocol '{}': {err}",
                                    existing.protocol
                                ))
                            },
                        )?
                    }
                };
                Some(parsed)
            }
        };

        let input = UpdateAppInput {
            name: req.name,
            description: req.description,
            config,
            enabled: req.enabled,
        };
        let app = self
            .services
            .agent
            .update_app(&req.id_or_slug, input)
            .await
            .map_err(Status::from)?;
        Ok(Response::new(managed_app_to_proto(app)?))
    }

    async fn delete_app(
        &self,
        request: Request<DeleteAppRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        let req = request.into_inner();
        let id = self
            .services
            .agent
            .delete_app(&req.id_or_slug)
            .await
            .map_err(Status::from)?;
        Ok(Response::new(DeleteResponse { deleted: true, id }))
    }

    async fn discover_app_tools(
        &self,
        request: Request<DiscoverAppToolsRequest>,
    ) -> Result<Response<DiscoverAppToolsResponse>, Status> {
        let req = request.into_inner();
        let tools = self
            .services
            .agent
            .discover_app_tools(&req.id_or_slug)
            .await
            .map_err(Status::from)?;
        let mut proto_tools = Vec::with_capacity(tools.len());
        for tool in tools {
            proto_tools.push(tool_to_proto(tool)?);
        }
        Ok(Response::new(DiscoverAppToolsResponse {
            app_id: req.id_or_slug,
            tools: proto_tools,
        }))
    }

    async fn list_tools(
        &self,
        request: Request<ListToolsRequest>,
    ) -> Result<Response<ListToolsResponse>, Status> {
        let req = request.into_inner();
        let protocol = parse_optional_protocol(req.protocol.as_deref())?;
        let mut tools = match req
            .app_id_or_slug
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(app_id) => self
                .services
                .agent
                .list_app_tools(app_id)
                .await
                .map_err(Status::from)?,
            None => self
                .services
                .agent
                .list_tools(protocol)
                .await
                .map_err(Status::from)?,
        };
        if let Some(proto) = protocol {
            tools.retain(|t| t.protocol == proto);
        }
        let mut proto_tools = Vec::with_capacity(tools.len());
        for tool in tools {
            proto_tools.push(tool_to_proto(tool)?);
        }
        Ok(Response::new(ListToolsResponse { tools: proto_tools }))
    }

    async fn get_run(
        &self,
        request: Request<GetRunRequest>,
    ) -> Result<Response<AgentRunProto>, Status> {
        let req = request.into_inner();
        let run = self
            .services
            .agent
            .get_run(&req.id)
            .await
            .map_err(Status::from)?;
        Ok(Response::new(run_to_proto(run)?))
    }

    async fn list_runs(
        &self,
        request: Request<ListRunsRequest>,
    ) -> Result<Response<ListRunsResponse>, Status> {
        let req = request.into_inner();
        let session_id = req
            .session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let runs = self
            .services
            .agent
            .list_runs(session_id, req.limit.map(|n| n as usize))
            .await
            .map_err(Status::from)?;
        let mut proto_runs = Vec::with_capacity(runs.len());
        for run in runs {
            proto_runs.push(run_to_proto(run)?);
        }
        Ok(Response::new(ListRunsResponse { runs: proto_runs }))
    }

    async fn get_session(
        &self,
        request: Request<GetSessionRequest>,
    ) -> Result<Response<AgentSessionProto>, Status> {
        let req = request.into_inner();
        let session = self
            .services
            .agent
            .get_session(&req.id)
            .await
            .map_err(Status::from)?;
        Ok(Response::new(session_to_proto(session)?))
    }

    async fn list_sessions(
        &self,
        request: Request<ListSessionsRequest>,
    ) -> Result<Response<ListSessionsResponse>, Status> {
        let req = request.into_inner();
        let sessions = self
            .services
            .agent
            .list_sessions(req.limit.map(|n| n as usize))
            .await
            .map_err(Status::from)?;
        let mut proto_sessions = Vec::with_capacity(sessions.len());
        for session in sessions {
            proto_sessions.push(session_to_proto(session)?);
        }
        Ok(Response::new(ListSessionsResponse {
            sessions: proto_sessions,
        }))
    }
}

fn build_reflection_services() -> AppResult<(
    tonic_reflection::server::v1::ServerReflectionServer<
        impl tonic_reflection::server::v1::ServerReflection,
    >,
    tonic_reflection::server::v1alpha::ServerReflectionServer<
        impl tonic_reflection::server::v1alpha::ServerReflection,
    >,
)> {
    let v1 = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(crate::proto::FILE_DESCRIPTOR_SET)
        .build_v1()
        .map_err(|err| AppError::Internal(format!("failed to build gRPC reflection v1: {err}")))?;
    let v1alpha = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(crate::proto::FILE_DESCRIPTOR_SET)
        .build_v1alpha()
        .map_err(|err| {
            AppError::Internal(format!("failed to build gRPC reflection v1alpha: {err}"))
        })?;
    Ok((v1, v1alpha))
}

/// Serves gRPC, gRPC-Web, and Server Reflection (v1 & v1alpha) on `addr` until `shutdown` resolves.
pub async fn serve_grpc(
    addr: SocketAddr,
    services: AppServices,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> AppResult<()> {
    let (reflection_v1, reflection_v1alpha) = build_reflection_services()?;
    let cors = build_cors_layer(&services.config.server.cors_origins, true);
    let grpc_service = ApiAgentServiceServer::new(ApiAgentGrpcService::new(services));

    tracing::info!(%addr, "gRPC (+ gRPC-Web & Reflection) server listening");
    Server::builder()
        .accept_http1(true)
        .layer(cors)
        .layer(GrpcWebLayer::new())
        .add_service(reflection_v1)
        .add_service(reflection_v1alpha)
        .add_service(grpc_service)
        .serve_with_shutdown(addr, shutdown)
        .await
        .map_err(|err| AppError::Internal(format!("gRPC server error: {err}")))
}

/// Serves gRPC, gRPC-Web, and Server Reflection (v1 & v1alpha) over an existing incoming stream
/// (useful for binding ephemeral test ports).
pub async fn serve_grpc_incoming<I, IO, IE>(
    incoming: I,
    services: AppServices,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> AppResult<()>
where
    I: Stream<Item = Result<IO, IE>> + Send + 'static,
    IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    IE: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
{
    let (reflection_v1, reflection_v1alpha) = build_reflection_services()?;
    let cors = build_cors_layer(&services.config.server.cors_origins, true);
    let grpc_service = ApiAgentServiceServer::new(ApiAgentGrpcService::new(services));

    Server::builder()
        .accept_http1(true)
        .layer(cors)
        .layer(GrpcWebLayer::new())
        .add_service(reflection_v1)
        .add_service(reflection_v1alpha)
        .add_service(grpc_service)
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
        .map_err(|err| AppError::Internal(format!("gRPC server error: {err}")))
}
