use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::routing::{get, post};
use axum::{Json, Router};
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, ServerHandler, schemars, tool, tool_handler, tool_router};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use api_agent::agent::{AgentOrchestrator, OpenAiCompatClient};
use api_agent::api::{grpc, http};
use api_agent::config::{AppConfig, StorageMode};
use api_agent::connectors::ConnectorRegistry;
use api_agent::db::SurrealRepository;
use api_agent::domain::REDACTED_VALUE;
use api_agent::proto::api_agent_service_client::ApiAgentServiceClient;
use api_agent::proto::api_agent_service_server::{ApiAgentService, ApiAgentServiceServer};
use api_agent::proto::{
    AgentEventProto, AgentRunProto, AgentSessionProto, DeleteAppRequest, DeleteResponse,
    DiscoverAppToolsRequest, DiscoverAppToolsResponse, FILE_DESCRIPTOR_SET, GetAppRequest,
    GetRunRequest, GetSessionRequest, ListAppsRequest, ListAppsResponse, ListRunsRequest,
    ListRunsResponse, ListSessionsRequest, ListSessionsResponse, ListToolsRequest,
    ListToolsResponse, ManagedAppProto, RegisterAppRequest, RunAgentRequest, UpdateAppRequest,
};
use api_agent::traits::{AgentService, AppServices, LlmClient, Repository, ToolDispatcher};

const HTTP_SECRET: &str = "super-secret-http-token";
const GRPC_SECRET: &str = "super-secret-grpc-token";
const MCP_SECRET: &str = "super-secret-mcp-token";

async fn bind_http_router(
    router: Router,
) -> (String, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await;
    });
    (format!("http://{addr}"), tx, handle)
}

// ---------------------------------------------------------------------------
// 1. Mock OpenAI-compatible LLM server
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockLlmState {
    requests: Arc<Mutex<Vec<Value>>>,
}

async fn mock_chat_completions(
    State(state): State<MockLlmState>,
    Json(body): Json<Value>,
) -> Json<Value> {
    state.requests.lock().unwrap().push(body.clone());
    let messages = body
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let tool_names: Vec<String> = body
        .get("tools")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|t| t.pointer("/function/name").and_then(Value::as_str))
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default();

    let tool_msgs_count = messages
        .iter()
        .filter(|m| m.get("role").and_then(Value::as_str) == Some("tool"))
        .count();

    let user_prompts: Vec<String> = messages
        .iter()
        .filter(|m| m.get("role").and_then(Value::as_str) == Some("user"))
        .filter_map(|m| m.get("content").and_then(Value::as_str))
        .map(ToOwned::to_owned)
        .collect();

    // First turn (user prompt #1): emit 3 tool calls across HTTP, gRPC, and MCP apps.
    if user_prompts.len() == 1 && tool_msgs_count == 0 {
        let http_tool = tool_names
            .iter()
            .find(|n| n.starts_with("user-svc__"))
            .expect("missing user-svc HTTP tool")
            .clone();
        let grpc_tool = tool_names
            .iter()
            .find(|n| n.starts_with("resource-svc__") && n.ends_with("GetRun"))
            .expect("missing resource-svc gRPC GetRun tool")
            .clone();
        let mcp_tool = tool_names
            .iter()
            .find(|n| n.starts_with("audit-mcp__"))
            .expect("missing audit-mcp MCP tool")
            .clone();

        return Json(json!({
            "id": "chatcmpl-e2e-1",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "finish_reason": "tool_calls",
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [
                        {
                            "id": "call-http-1",
                            "type": "function",
                            "function": {
                                "name": http_tool,
                                "arguments": json!({"name": "Alice", "email": "alice@example.com"}).to_string()
                            }
                        },
                        {
                            "id": "call-grpc-1",
                            "type": "function",
                            "function": {
                                "name": grpc_tool,
                                "arguments": json!({"id": "res-42"}).to_string()
                            }
                        },
                        {
                            "id": "call-mcp-1",
                            "type": "function",
                            "function": {
                                "name": mcp_tool,
                                "arguments": json!({"resource_id": "res-42", "owner": "Alice"}).to_string()
                            }
                        }
                    ]
                }
            }]
        }));
    }

    if user_prompts.len() == 1 && tool_msgs_count >= 3 {
        return Json(json!({
            "id": "chatcmpl-e2e-2",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "finish_reason": "stop",
                "message": {
                    "role": "assistant",
                    "content": "Created user Alice via HTTP, fetched resource res-42 via gRPC, and logged audit record via MCP."
                }
            }]
        }));
    }

    // Follow-up turn (session continuity via gRPC StreamAgent).
    let saw_prior = messages.iter().any(|m| {
        m.get("role").and_then(Value::as_str) == Some("assistant")
            && m.get("content")
                .and_then(Value::as_str)
                .is_some_and(|c| c.contains("Alice"))
    });
    let reply = if saw_prior {
        "Follow-up confirmed: session remembers Alice and res-42."
    } else {
        "Follow-up ERROR: missing prior session context."
    };

    Json(json!({
        "id": "chatcmpl-e2e-3",
        "object": "chat.completion",
        "choices": [{
            "index": 0,
            "finish_reason": "stop",
            "message": {
                "role": "assistant",
                "content": reply
            }
        }]
    }))
}

// ---------------------------------------------------------------------------
// 2. Mock downstream HTTP app (OpenAPI + Bearer auth)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockHttpAppState {
    created_users: Arc<Mutex<Vec<Value>>>,
}

async fn mock_http_openapi() -> Json<Value> {
    Json(json!({
        "openapi": "3.0.3",
        "info": { "title": "User Service", "version": "1.0.0" },
        "paths": {
            "/users": {
                "post": {
                    "operationId": "createUser",
                    "summary": "Create a user",
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "name": { "type": "string" },
                                        "email": { "type": "string" }
                                    },
                                    "required": ["name", "email"]
                                }
                            }
                        }
                    },
                    "responses": { "201": { "description": "Created" } }
                }
            }
        }
    }))
}

async fn mock_http_create_user(
    State(state): State<MockHttpAppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let expected = format!("Bearer {HTTP_SECRET}");
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if auth != Some(expected.as_str()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid bearer token" })),
        );
    }
    state.created_users.lock().unwrap().push(body.clone());
    (
        StatusCode::CREATED,
        Json(json!({
            "id": "user-101",
            "name": body.get("name"),
            "email": body.get("email")
        })),
    )
}

// ---------------------------------------------------------------------------
// 3. Mock downstream gRPC app (ApiAgentService + Server Reflection v1)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockGrpcApp {
    requested_ids: Arc<Mutex<Vec<String>>>,
}

#[tonic::async_trait]
impl ApiAgentService for MockGrpcApp {
    type StreamAgentStream =
        tokio_stream::Iter<std::vec::IntoIter<Result<AgentEventProto, Status>>>;

    async fn run_agent(
        &self,
        _request: Request<RunAgentRequest>,
    ) -> Result<Response<AgentRunProto>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn stream_agent(
        &self,
        _request: Request<RunAgentRequest>,
    ) -> Result<Response<Self::StreamAgentStream>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn register_app(
        &self,
        _request: Request<RegisterAppRequest>,
    ) -> Result<Response<ManagedAppProto>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn get_app(
        &self,
        _request: Request<GetAppRequest>,
    ) -> Result<Response<ManagedAppProto>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn list_apps(
        &self,
        _request: Request<ListAppsRequest>,
    ) -> Result<Response<ListAppsResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn update_app(
        &self,
        _request: Request<UpdateAppRequest>,
    ) -> Result<Response<ManagedAppProto>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn delete_app(
        &self,
        _request: Request<DeleteAppRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn discover_app_tools(
        &self,
        _request: Request<DiscoverAppToolsRequest>,
    ) -> Result<Response<DiscoverAppToolsResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn list_tools(
        &self,
        _request: Request<ListToolsRequest>,
    ) -> Result<Response<ListToolsResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn get_run(
        &self,
        request: Request<GetRunRequest>,
    ) -> Result<Response<AgentRunProto>, Status> {
        let expected = format!("Bearer {GRPC_SECRET}");
        let auth = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok());
        if auth != Some(expected.as_str()) {
            return Err(Status::unauthenticated("invalid gRPC bearer metadata"));
        }

        let id = request.into_inner().id;
        self.requested_ids.lock().unwrap().push(id.clone());

        Ok(Response::new(AgentRunProto {
            id: id.clone(),
            session_id: "downstream-sess-1".to_string(),
            prompt: "resource provisioned".to_string(),
            app_ids: vec!["resource-svc".to_string()],
            status: "completed".to_string(),
            final_response: Some(format!("Resource {id} ready")),
            tool_calls: vec![],
            error: None,
            created_at: "2026-12-27T00:00:00Z".to_string(),
            completed_at: Some("2026-12-27T00:00:01Z".to_string()),
        }))
    }

    async fn list_runs(
        &self,
        _request: Request<ListRunsRequest>,
    ) -> Result<Response<ListRunsResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn get_session(
        &self,
        _request: Request<GetSessionRequest>,
    ) -> Result<Response<AgentSessionProto>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn list_sessions(
        &self,
        _request: Request<ListSessionsRequest>,
    ) -> Result<Response<ListSessionsResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }
}

// ---------------------------------------------------------------------------
// 4. Mock downstream MCP app (Streamable HTTP)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct AuditParams {
    resource_id: String,
    owner: String,
}

#[derive(Clone)]
struct MockMcpApp {
    audit_calls: Arc<Mutex<Vec<Value>>>,
    tool_router: ToolRouter<Self>,
}

#[tool_router]
impl MockMcpApp {
    fn new(audit_calls: Arc<Mutex<Vec<Value>>>) -> Self {
        Self {
            audit_calls,
            tool_router: Self::tool_router(),
        }
    }

    #[tool(description = "Create an audit resource entry")]
    async fn create_audit_resource(
        &self,
        Parameters(params): Parameters<AuditParams>,
    ) -> Result<CallToolResult, McpError> {
        let entry = json!({
            "resource_id": params.resource_id,
            "owner": params.owner,
            "status": "recorded"
        });
        self.audit_calls.lock().unwrap().push(entry.clone());
        Ok(CallToolResult::success(vec![ContentBlock::text(
            entry.to_string(),
        )]))
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for MockMcpApp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("audit-mcp", "1.0.0"))
    }
}

async fn check_mcp_bearer(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let expected = format!("Bearer {MCP_SECRET}");
    let auth = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if auth != Some(expected.as_str()) {
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }
    next.run(req).await
}

// ---------------------------------------------------------------------------
// Full vertical-slice E2E test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn full_vertical_slice_http_grpc_mcp_surrealkv() {
    // 1. Mock OpenAI-compatible LLM server.
    let llm_state = MockLlmState::default();
    let llm_router = Router::new()
        .route("/v1/chat/completions", post(mock_chat_completions))
        .with_state(llm_state.clone());
    let (llm_base, llm_shutdown, llm_handle) = bind_http_router(llm_router).await;

    // 2. Mock HTTP user-service.
    let http_app_state = MockHttpAppState::default();
    let http_app_router = Router::new()
        .route("/openapi.json", get(mock_http_openapi))
        .route("/users", post(mock_http_create_user))
        .with_state(http_app_state.clone());
    let (http_app_url, http_app_shutdown, http_app_handle) =
        bind_http_router(http_app_router).await;

    // 3. Mock gRPC resource-service with Server Reflection v1.
    let grpc_app = MockGrpcApp::default();
    let grpc_app_calls = grpc_app.requested_ids.clone();
    let reflection_v1 = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1()
        .unwrap();
    let grpc_app_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_app_addr = grpc_app_listener.local_addr().unwrap();
    let (grpc_app_shutdown, grpc_app_rx) = oneshot::channel::<()>();
    let grpc_app_handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(reflection_v1)
            .add_service(ApiAgentServiceServer::new(grpc_app))
            .serve_with_incoming_shutdown(TcpListenerStream::new(grpc_app_listener), async move {
                let _ = grpc_app_rx.await;
            })
            .await;
    });

    // 4. Mock MCP audit server with Bearer middleware.
    let mcp_calls = Arc::new(Mutex::new(Vec::new()));
    let mcp_calls_factory = mcp_calls.clone();
    let mcp_service = StreamableHttpService::new(
        move || Ok(MockMcpApp::new(mcp_calls_factory.clone())),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default().disable_allowed_hosts(),
    );
    let mcp_router = Router::new()
        .nest_service("/mcp", mcp_service)
        .layer(axum::middleware::from_fn(check_mcp_bearer));
    let (mcp_app_url, mcp_app_shutdown, mcp_app_handle) = bind_http_router(mcp_router).await;

    // 5. Real api-agent stack backed by embedded SurrealKV.
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("api-agent.db");
    let mut cfg = AppConfig::default();
    cfg.surreal.storage = StorageMode::Embedded;
    cfg.surreal.data_dir = db_path.to_string_lossy().into_owned();
    cfg.llm.base_url = format!("{llm_base}/v1");
    cfg.llm.api_key = Some("sk-e2e-mock".to_string());
    cfg.llm.model = "e2e-model".to_string();
    cfg.llm.max_steps = 8;

    let config = Arc::new(cfg);
    let surreal_repo = Arc::new(SurrealRepository::connect(&config).await.unwrap());
    let repo: Arc<dyn Repository> = surreal_repo.clone();
    let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(ConnectorRegistry::new());
    let llm: Arc<dyn LlmClient> = Arc::new(OpenAiCompatClient::from_config(&config).unwrap());
    let agent: Arc<dyn AgentService> = Arc::new(AgentOrchestrator::new(
        repo.clone(),
        dispatcher,
        llm,
        config.clone(),
    ));
    let services = AppServices {
        agent,
        repo,
        config: config.clone(),
    };

    // Start real HTTP/REST/MCP server and real gRPC server on ephemeral ports.
    let (agent_http_url, agent_http_shutdown, agent_http_handle) =
        bind_http_router(http::build_http_router(services.clone())).await;

    let agent_grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let agent_grpc_addr = agent_grpc_listener.local_addr().unwrap();
    let (agent_grpc_shutdown, agent_grpc_rx) = oneshot::channel::<()>();
    let agent_grpc_services = services.clone();
    let agent_grpc_handle = tokio::spawn(async move {
        grpc::serve_grpc_incoming(
            TcpListenerStream::new(agent_grpc_listener),
            agent_grpc_services,
            async move {
                let _ = agent_grpc_rx.await;
            },
        )
        .await
        .unwrap();
    });

    let client = reqwest::Client::new();
    let mut grpc_client = ApiAgentServiceClient::connect(format!("http://{agent_grpc_addr}"))
        .await
        .unwrap();

    // 6. Register all 3 apps (HTTP & MCP via REST, gRPC via gRPC RPC).
    let http_reg_resp = client
        .post(format!("{agent_http_url}/api/v1/apps"))
        .json(&json!({
            "slug": "user-svc",
            "name": "User Service",
            "description": "HTTP OpenAPI user service",
            "protocol": "http",
            "config": {
                "base_url": http_app_url,
                "openapi_url": format!("{http_app_url}/openapi.json"),
                "auth": { "type": "bearer", "token": HTTP_SECRET }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(http_reg_resp.status(), StatusCode::CREATED);
    let http_app: Value = http_reg_resp.json().await.unwrap();
    let http_app_id = http_app["id"].as_str().unwrap().to_string();

    let mcp_reg_resp = client
        .post(format!("{agent_http_url}/api/v1/apps"))
        .json(&json!({
            "slug": "audit-mcp",
            "name": "Audit MCP",
            "description": "MCP audit log service",
            "protocol": "mcp",
            "config": {
                "transport": {
                    "type": "streamable_http",
                    "url": format!("{mcp_app_url}/mcp"),
                    "auth": { "type": "bearer", "token": MCP_SECRET }
                }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_reg_resp.status(), StatusCode::CREATED);
    let mcp_app: Value = mcp_reg_resp.json().await.unwrap();
    let mcp_app_id = mcp_app["id"].as_str().unwrap().to_string();

    let grpc_reg_resp = grpc_client
        .register_app(RegisterAppRequest {
            slug: "resource-svc".to_string(),
            name: "Resource Service".to_string(),
            description: "gRPC resource service".to_string(),
            protocol: "grpc".to_string(),
            config_json: json!({
                "endpoint": format!("http://{grpc_app_addr}"),
                "use_tls": false,
                "use_reflection": true,
                "auth": { "type": "bearer", "token": GRPC_SECRET }
            })
            .to_string(),
            enabled: Some(true),
        })
        .await
        .unwrap()
        .into_inner();
    let grpc_app_id = grpc_reg_resp.id.clone();

    // Trigger discovery on all 3 apps.
    let http_disc: Value = client
        .post(format!(
            "{agent_http_url}/api/v1/apps/{http_app_id}/discover"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!http_disc["tools"].as_array().unwrap().is_empty());

    let mcp_disc: Value = client
        .post(format!(
            "{agent_http_url}/api/v1/apps/{mcp_app_id}/discover"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!mcp_disc["tools"].as_array().unwrap().is_empty());

    let grpc_disc = grpc_client
        .discover_app_tools(DiscoverAppToolsRequest {
            id_or_slug: grpc_app_id.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!grpc_disc.tools.is_empty());

    // Verify secrets are redacted in GET /api/v1/apps.
    let apps_text = client
        .get(format!("{agent_http_url}/api/v1/apps"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!apps_text.contains(HTTP_SECRET), "HTTP secret leaked");
    assert!(!apps_text.contains(GRPC_SECRET), "gRPC secret leaked");
    assert!(!apps_text.contains(MCP_SECRET), "MCP secret leaked");
    assert!(
        apps_text.contains(REDACTED_VALUE),
        "expected redaction marker"
    );

    // 7. Submit form-encoded agent run invoking all 3 protocols.
    let form_resp = client
        .post(format!("{agent_http_url}/api/v1/agent/run"))
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body("prompt=Create+Alice+and+audit+res-42+across+all+apps")
        .send()
        .await
        .unwrap();
    assert_eq!(form_resp.status(), StatusCode::OK);
    let run_json: Value = form_resp.json().await.unwrap();
    assert_eq!(run_json["status"], "completed");
    let run_id = run_json["id"].as_str().unwrap().to_string();
    let session_id = run_json["session_id"].as_str().unwrap().to_string();
    let tool_calls = run_json["tool_calls"].as_array().unwrap();
    assert_eq!(tool_calls.len(), 3, "expected 3 tool calls: {run_json}");
    assert!(tool_calls.iter().all(|tc| tc["success"] == true));

    // Confirm all 3 real downstream servers received authenticated requests.
    {
        let users = http_app_state.created_users.lock().unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0]["name"], "Alice");
    }
    {
        let ids = grpc_app_calls.lock().unwrap();
        assert_eq!(ids.as_slice(), &["res-42".to_string()]);
    }
    {
        let audits = mcp_calls.lock().unwrap();
        assert_eq!(audits.len(), 1);
        assert_eq!(audits[0]["resource_id"], "res-42");
        assert_eq!(audits[0]["owner"], "Alice");
    }

    // Confirm run & session persisted in SurrealKV via REST endpoints.
    let fetched_run: Value = client
        .get(format!("{agent_http_url}/api/v1/runs/{run_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched_run["id"], run_id);
    assert_eq!(fetched_run["tool_calls"].as_array().unwrap().len(), 3);

    let fetched_session: Value = client
        .get(format!("{agent_http_url}/api/v1/sessions/{session_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched_session["id"], session_id);
    assert!(fetched_session["messages"].as_array().unwrap().len() >= 4);

    // 8. Reuse session_id via gRPC StreamAgent and verify streaming events + continuity.
    let mut stream = grpc_client
        .stream_agent(Request::new(RunAgentRequest {
            prompt: "Confirm what you just did".to_string(),
            session_id: Some(session_id.clone()),
            app_ids: vec![],
            max_steps: None,
            model: None,
            system_prompt: None,
        }))
        .await
        .unwrap()
        .into_inner();

    let mut events = Vec::new();
    while let Some(item) = stream.next().await {
        events.push(item.unwrap());
    }
    let event_types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(event_types.first().copied(), Some("run_started"));
    assert!(event_types.contains(&"thinking"));
    assert_eq!(event_types.last().copied(), Some("completed"));
    let final_text = events
        .last()
        .and_then(|e| e.final_response.as_deref())
        .unwrap_or("");
    assert!(
        final_text.contains("session remembers Alice and res-42"),
        "unexpected follow-up response: {final_text}"
    );

    // Clean shutdown across all servers and embedded SurrealKV.
    let _ = agent_grpc_shutdown.send(());
    let _ = agent_http_shutdown.send(());
    let _ = mcp_app_shutdown.send(());
    let _ = grpc_app_shutdown.send(());
    let _ = http_app_shutdown.send(());
    let _ = llm_shutdown.send(());
    let _ = tokio::join!(
        agent_grpc_handle,
        agent_http_handle,
        mcp_app_handle,
        grpc_app_handle,
        http_app_handle,
        llm_handle,
    );
    surreal_repo.shutdown().await.unwrap();
}
