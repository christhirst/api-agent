use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use rmcp::ErrorData as McpError;
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool as McpTool,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use api_agent::connectors::{ConnectorRegistry, GrpcConnector, HttpConnector, McpConnector};
use api_agent::domain::{
    AppProtocolConfig, AuthConfig, GrpcAppConfig, HttpAppConfig, HttpOperationDef, ManagedApp,
    McpAppConfig, McpTransport, Protocol,
};
use api_agent::proto::api_agent_service_server::{ApiAgentService, ApiAgentServiceServer};
use api_agent::proto::{
    AgentEventProto, AgentRunProto, AgentSessionProto, DeleteAppRequest, DeleteResponse,
    DiscoverAppToolsRequest, DiscoverAppToolsResponse, GetAppRequest, GetRunRequest,
    GetSessionRequest, ListAppsRequest, ListAppsResponse, ListRunsRequest, ListRunsResponse,
    ListSessionsRequest, ListSessionsResponse, ListToolsRequest, ListToolsResponse,
    ManagedAppProto, RegisterAppRequest, RunAgentRequest, UpdateAppRequest,
};
use api_agent::traits::{Connector, ToolDispatcher};

fn make_app(id: &str, slug: &str, config: AppProtocolConfig) -> ManagedApp {
    let now = Utc::now();
    ManagedApp {
        id: id.to_string(),
        slug: slug.to_string(),
        name: slug.to_string(),
        description: format!("Test app {slug}"),
        protocol: config.protocol(),
        config,
        enabled: true,
        created_at: now,
        updated_at: now,
    }
}

// ---------------------------------------------------------------------------
// HTTP / OpenAPI tests
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct HttpMockState {
    users: Arc<Mutex<BTreeMap<String, Value>>>,
    last_auth: Arc<Mutex<Option<String>>>,
}

fn check_bearer(state: &HttpMockState, headers: &HeaderMap) -> Result<(), (StatusCode, Json<Value>)> {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    *state.last_auth.lock().unwrap() = auth.clone();
    if auth.as_deref() == Some("Bearer test-http-token") {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        ))
    }
}

async fn http_openapi(
    State(state): State<HttpMockState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    check_bearer(&state, &headers)?;
    Ok(Json(json!({
        "openapi": "3.0.3",
        "info": { "title": "Users API", "version": "1.0.0" },
        "paths": {
            "/users": {
                "post": {
                    "operationId": "createUser",
                    "summary": "Create a new user",
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/CreateUserRequest" }
                            }
                        }
                    },
                    "responses": {
                        "201": { "description": "Created" }
                    }
                }
            },
            "/users/{id}": {
                "get": {
                    "operationId": "getUser",
                    "summary": "Fetch a user by ID",
                    "parameters": [
                        {
                            "name": "id",
                            "in": "path",
                            "required": true,
                            "schema": { "type": "string" }
                        },
                        {
                            "name": "verbose",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "boolean" }
                        }
                    ],
                    "responses": {
                        "200": { "description": "OK" }
                    }
                }
            }
        },
        "components": {
            "schemas": {
                "CreateUserRequest": {
                    "type": "object",
                    "required": ["name", "email"],
                    "properties": {
                        "name": { "type": "string" },
                        "email": { "type": "string" },
                        "parent": { "$ref": "#/components/schemas/Node" }
                    }
                },
                "Node": {
                    "type": "object",
                    "properties": {
                        "label": { "type": "string" },
                        "next": { "$ref": "#/components/schemas/Node" }
                    }
                }
            }
        }
    })))
}

async fn http_create_user(
    State(state): State<HttpMockState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
    check_bearer(&state, &headers)?;
    let id = body
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_lowercase();
    let user = json!({
        "id": id,
        "name": body.get("name").cloned().unwrap_or(Value::Null),
        "email": body.get("email").cloned().unwrap_or(Value::Null),
    });
    state
        .users
        .lock()
        .unwrap()
        .insert(id, user.clone());
    Ok((StatusCode::CREATED, Json(user)))
}

async fn http_get_user(
    State(state): State<HttpMockState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<BTreeMap<String, String>>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    check_bearer(&state, &headers)?;
    let users = state.users.lock().unwrap();
    if let Some(user) = users.get(&id) {
        let mut resp = user.clone();
        if let Some(v) = query.get("verbose") {
            resp.as_object_mut()
                .unwrap()
                .insert("verbose".to_string(), Value::String(v.clone()));
        }
        Ok(Json(resp))
    } else {
        Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("user '{id}' not found") })),
        ))
    }
}

async fn spawn_http_server() -> (String, HttpMockState) {
    let state = HttpMockState::default();
    let router = Router::new()
        .route("/openapi.json", get(http_openapi))
        .route("/users", post(http_create_user))
        .route("/users/{id}", get(http_get_user))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("http://{addr}"), state)
}

#[tokio::test]
async fn http_connector_discovers_openapi_and_invokes_with_auth() {
    let (base_url, state) = spawn_http_server().await;
    let app = make_app(
        "app-http",
        "users-api",
        AppProtocolConfig::Http(HttpAppConfig {
            base_url: base_url.clone(),
            openapi_url: Some("/openapi.json".to_string()),
            openapi_spec: None,
            operations: vec![HttpOperationDef {
                name: "manual_lookup".to_string(),
                description: "Manual lookup".to_string(),
                method: "GET".to_string(),
                path_template: "/users/{id}".to_string(),
                input_schema: json!({
                    "type": "object",
                    "properties": { "id": { "type": "string" } },
                    "required": ["id"]
                }),
            }],
            allow_raw_request: true,
            default_headers: BTreeMap::from([("x-client".to_string(), "api-agent".to_string())]),
            auth: Some(AuthConfig::Bearer {
                token: "test-http-token".to_string(),
            }),
            timeout_secs: Some(5),
        }),
    );

    let connector = HttpConnector::new();
    let tools = connector.discover_tools(&app).await.unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    assert!(names.contains(&"createuser"), "tools were: {names:?}");
    assert!(names.contains(&"getuser"), "tools were: {names:?}");
    assert!(names.contains(&"manual_lookup"), "tools were: {names:?}");
    assert!(names.contains(&"http_request"), "tools were: {names:?}");

    let create_tool = tools.iter().find(|t| t.name == "createuser").unwrap();
    // Ensure cyclic $ref resolved cleanly without overflowing.
    assert!(create_tool.input_schema["properties"]["parent"]["properties"]["next"].is_object());

    let create_res = connector
        .invoke(
            &app,
            create_tool,
            json!({ "name": "Alice Smith", "email": "alice@example.com" }),
        )
        .await
        .unwrap();
    assert!(!create_res.is_error);
    assert_eq!(create_res.output["status"], 201);
    assert_eq!(create_res.output["ok"], true);
    assert_eq!(create_res.output["body"]["email"], "alice@example.com");
    assert_eq!(
        state.last_auth.lock().unwrap().as_deref(),
        Some("Bearer test-http-token")
    );

    // Path parameter containing a space verifies percent-encoding.
    let get_tool = tools.iter().find(|t| t.name == "getuser").unwrap();
    let get_res = connector
        .invoke(
            &app,
            get_tool,
            json!({ "id": "alice smith", "verbose": true }),
        )
        .await
        .unwrap();
    assert!(!get_res.is_error);
    assert_eq!(get_res.output["status"], 200);
    assert_eq!(get_res.output["body"]["name"], "Alice Smith");
    assert_eq!(get_res.output["body"]["verbose"], "true");

    // 404 returns is_error = true with structured status/ok/body.
    let missing_res = connector
        .invoke(&app, get_tool, json!({ "id": "nobody" }))
        .await
        .unwrap();
    assert!(missing_res.is_error);
    assert_eq!(missing_res.output["status"], 404);
    assert_eq!(missing_res.output["ok"], false);

    // Raw http_request tool works too.
    let raw_tool = tools.iter().find(|t| t.name == "http_request").unwrap();
    let raw_res = connector
        .invoke(
            &app,
            raw_tool,
            json!({ "method": "GET", "path": "/users/alice%20smith" }),
        )
        .await
        .unwrap();
    assert!(!raw_res.is_error);
    assert_eq!(raw_res.output["status"], 200);
}

#[tokio::test]
async fn http_connector_adds_raw_fallback_when_no_ops() {
    let app = make_app(
        "app-http-empty",
        "empty-api",
        AppProtocolConfig::Http(HttpAppConfig {
            base_url: "http://127.0.0.1:9".to_string(),
            openapi_url: None,
            openapi_spec: None,
            operations: vec![],
            allow_raw_request: false,
            default_headers: BTreeMap::new(),
            auth: None,
            timeout_secs: Some(5),
        }),
    );
    let tools = HttpConnector::new().discover_tools(&app).await.unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].name, "http_request");
}

// ---------------------------------------------------------------------------
// gRPC Reflection & Dynamic Invocation tests
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockGrpcService {
    last_auth: Arc<Mutex<Option<String>>>,
}

#[tonic::async_trait]
impl ApiAgentService for MockGrpcService {
    type StreamAgentStream = ReceiverStream<Result<AgentEventProto, Status>>;

    async fn run_agent(
        &self,
        _request: Request<RunAgentRequest>,
    ) -> Result<Response<AgentRunProto>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn stream_agent(
        &self,
        _request: Request<RunAgentRequest>,
    ) -> Result<Response<Self::StreamAgentStream>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn register_app(
        &self,
        _request: Request<RegisterAppRequest>,
    ) -> Result<Response<ManagedAppProto>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn get_app(
        &self,
        request: Request<GetAppRequest>,
    ) -> Result<Response<ManagedAppProto>, Status> {
        let auth = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        *self.last_auth.lock().unwrap() = auth;

        let id = request.into_inner().id_or_slug;
        if id == "missing" {
            return Err(Status::not_found("app not found"));
        }
        Ok(Response::new(ManagedAppProto {
            id: format!("id-{id}"),
            slug: id.clone(),
            name: format!("App {id}"),
            description: "served via dynamic gRPC".to_string(),
            protocol: "grpc".to_string(),
            config_json: "{}".to_string(),
            enabled: true,
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
        }))
    }

    async fn list_apps(
        &self,
        _request: Request<ListAppsRequest>,
    ) -> Result<Response<ListAppsResponse>, Status> {
        Ok(Response::new(ListAppsResponse { apps: vec![] }))
    }

    async fn update_app(
        &self,
        _request: Request<UpdateAppRequest>,
    ) -> Result<Response<ManagedAppProto>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn delete_app(
        &self,
        _request: Request<DeleteAppRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn discover_app_tools(
        &self,
        _request: Request<DiscoverAppToolsRequest>,
    ) -> Result<Response<DiscoverAppToolsResponse>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn list_tools(
        &self,
        _request: Request<ListToolsRequest>,
    ) -> Result<Response<ListToolsResponse>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn get_run(
        &self,
        _request: Request<GetRunRequest>,
    ) -> Result<Response<AgentRunProto>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn list_runs(
        &self,
        _request: Request<ListRunsRequest>,
    ) -> Result<Response<ListRunsResponse>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn get_session(
        &self,
        _request: Request<GetSessionRequest>,
    ) -> Result<Response<AgentSessionProto>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }

    async fn list_sessions(
        &self,
        _request: Request<ListSessionsRequest>,
    ) -> Result<Response<ListSessionsResponse>, Status> {
        Err(Status::unimplemented("not implemented in mock"))
    }
}

async fn spawn_grpc_server(v1: bool, v1alpha: bool) -> (String, MockGrpcService) {
    let svc = MockGrpcService::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

    let reflection_v1 = v1.then(|| {
        tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(api_agent::proto::FILE_DESCRIPTOR_SET)
            .build_v1()
            .unwrap()
    });
    let reflection_v1alpha = v1alpha.then(|| {
        tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(api_agent::proto::FILE_DESCRIPTOR_SET)
            .build_v1alpha()
            .unwrap()
    });

    let server_svc = svc.clone();
    tokio::spawn(async move {
        Server::builder()
            .add_service(ApiAgentServiceServer::new(server_svc))
            .add_optional_service(reflection_v1)
            .add_optional_service(reflection_v1alpha)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    (format!("http://{addr}"), svc)
}

#[tokio::test]
async fn grpc_connector_discovers_via_reflection_v1_and_invokes() {
    let (endpoint, state) = spawn_grpc_server(true, false).await;
    let app = make_app(
        "app-grpc",
        "self-grpc",
        AppProtocolConfig::Grpc(GrpcAppConfig {
            endpoint,
            use_tls: false,
            use_reflection: true,
            descriptor_set_base64: None,
            default_metadata: BTreeMap::from([("x-env".to_string(), "test".to_string())]),
            auth: Some(AuthConfig::Bearer {
                token: "grpc-secret".to_string(),
            }),
            timeout_secs: Some(5),
        }),
    );

    let connector = GrpcConnector::new();
    let tools = connector.discover_tools(&app).await.unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    assert!(names.contains(&"ApiAgentService_GetApp"), "tools: {names:?}");
    assert!(names.contains(&"ApiAgentService_ListApps"), "tools: {names:?}");
    // Streaming RPC and reflection services must be skipped.
    assert!(!names.iter().any(|n| n.contains("StreamAgent")));
    assert!(!names.iter().any(|n| n.contains("reflection")));

    let get_app_tool = tools
        .iter()
        .find(|t| t.name == "ApiAgentService_GetApp")
        .unwrap();
    assert_eq!(
        get_app_tool.input_schema["properties"]["id_or_slug"]["type"],
        "string"
    );

    let res = connector
        .invoke(&app, get_app_tool, json!({ "id_or_slug": "billing" }))
        .await
        .unwrap();
    assert!(!res.is_error, "unexpected error: {:?}", res.error);
    assert_eq!(res.output["slug"], "billing");
    assert_eq!(res.output["name"], "App billing");
    assert_eq!(res.output["enabled"], true);
    assert_eq!(
        state.last_auth.lock().unwrap().as_deref(),
        Some("Bearer grpc-secret")
    );

    // Remote gRPC error status yields is_error = true.
    let err_res = connector
        .invoke(&app, get_app_tool, json!({ "id_or_slug": "missing" }))
        .await
        .unwrap();
    assert!(err_res.is_error);
    assert_eq!(err_res.output["status"], "NotFound");
}

#[tokio::test]
async fn grpc_connector_falls_back_to_v1alpha_reflection() {
    let (endpoint, _state) = spawn_grpc_server(false, true).await;
    let app = make_app(
        "app-grpc-alpha",
        "alpha-grpc",
        AppProtocolConfig::Grpc(GrpcAppConfig {
            endpoint,
            use_tls: false,
            use_reflection: true,
            descriptor_set_base64: None,
            default_metadata: BTreeMap::new(),
            auth: None,
            timeout_secs: Some(5),
        }),
    );

    let connector = GrpcConnector::new();
    let tools = connector.discover_tools(&app).await.unwrap();
    let get_app_tool = tools
        .iter()
        .find(|t| t.name == "ApiAgentService_GetApp")
        .unwrap();
    let res = connector
        .invoke(&app, get_app_tool, json!({ "id_or_slug": "alpha" }))
        .await
        .unwrap();
    assert!(!res.is_error);
    assert_eq!(res.output["id"], "id-alpha");
}

#[tokio::test]
async fn grpc_connector_supports_inline_descriptor_set() {
    let (endpoint, _state) = spawn_grpc_server(false, false).await;
    let b64 = BASE64.encode(api_agent::proto::FILE_DESCRIPTOR_SET);
    let app = make_app(
        "app-grpc-fds",
        "fds-grpc",
        AppProtocolConfig::Grpc(GrpcAppConfig {
            endpoint,
            use_tls: false,
            use_reflection: false,
            descriptor_set_base64: Some(b64),
            default_metadata: BTreeMap::new(),
            auth: None,
            timeout_secs: Some(5),
        }),
    );

    let connector = GrpcConnector::new();
    let tools = connector.discover_tools(&app).await.unwrap();
    let get_app_tool = tools
        .iter()
        .find(|t| t.name == "ApiAgentService_GetApp")
        .unwrap();
    let res = connector
        .invoke(&app, get_app_tool, json!({ "id_or_slug": "inline" }))
        .await
        .unwrap();
    assert!(!res.is_error);
    assert_eq!(res.output["slug"], "inline");
}

// ---------------------------------------------------------------------------
// MCP Streamable HTTP tests
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct MockMcpServer;

impl ServerHandler for MockMcpServer {
    fn get_info(&self) -> ServerConfig {
        let mut caps = ServerCapabilities::default();
        caps.tools = Some(rmcp::model::ToolsCapability::default());
        let mut info = ServerConfig::default();
        info.capabilities = caps;
        info
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        let add_schema = json!({
            "type": "object",
            "properties": {
                "a": { "type": "number" },
                "b": { "type": "number" }
            },
            "required": ["a", "b"]
        });
        let fail_schema = json!({
            "type": "object",
            "properties": {}
        });

        let mut add_tool = McpTool::default();
        add_tool.name = "add_numbers".into();
        add_tool.description = Some("Add two numbers together".into());
        add_tool.input_schema = Arc::new(add_schema.as_object().unwrap().clone());

        let mut fail_tool = McpTool::default();
        fail_tool.name = "always_fail".into();
        fail_tool.description = Some("Return an error result".into());
        fail_tool.input_schema = Arc::new(fail_schema.as_object().unwrap().clone());

        Ok(ListToolsResult {
            tools: vec![add_tool, fail_tool],
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        match request.name.as_ref() {
            "add_numbers" => {
                let args = request.arguments.unwrap_or_default();
                let a = args.get("a").and_then(Value::as_f64).unwrap_or(0.0);
                let b = args.get("b").and_then(Value::as_f64).unwrap_or(0.0);
                let payload = json!({ "sum": a + b }).to_string();
                Ok(CallToolResult::success(vec![ContentBlock::text(payload)]).into())
            }
            "always_fail" => {
                Ok(CallToolResult::error(vec![ContentBlock::text("boom")]).into())
            }
            other => Err(McpError::invalid_params(
                format!("unknown tool: {other}"),
                None,
            )),
        }
    }
}

async fn spawn_mcp_server() -> String {
    let config = StreamableHttpServerConfig::default().disable_allowed_hosts();
    let service = StreamableHttpService::new(
        || Ok(MockMcpServer),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    let router = Router::new().nest_service("/mcp", service);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    format!("http://{addr}/mcp")
}

#[tokio::test]
async fn mcp_connector_discovers_and_invokes_streamable_http() {
    let mcp_url = spawn_mcp_server().await;
    let app = make_app(
        "app-mcp",
        "math-mcp",
        AppProtocolConfig::Mcp(McpAppConfig {
            transport: McpTransport::StreamableHttp {
                url: mcp_url,
                headers: BTreeMap::new(),
                auth: None,
            },
            timeout_secs: Some(10),
        }),
    );

    let connector = McpConnector::new();
    let tools = connector.discover_tools(&app).await.unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, vec!["add_numbers", "always_fail"]);

    let add_tool = tools.iter().find(|t| t.name == "add_numbers").unwrap();
    let res = connector
        .invoke(&app, add_tool, json!({ "a": 19, "b": 23 }))
        .await
        .unwrap();
    assert!(!res.is_error, "unexpected error: {:?}", res.error);
    assert_eq!(res.output["sum"], 42.0);

    let fail_tool = tools.iter().find(|t| t.name == "always_fail").unwrap();
    let fail_res = connector.invoke(&app, fail_tool, json!({})).await.unwrap();
    assert!(fail_res.is_error);
    assert_eq!(fail_res.error.as_deref(), Some("boom"));
}

#[tokio::test]
async fn connector_registry_dispatches_all_protocols() {
    let (http_base, _) = spawn_http_server().await;
    let (grpc_endpoint, _) = spawn_grpc_server(true, false).await;
    let mcp_url = spawn_mcp_server().await;

    let registry = ConnectorRegistry::new();

    let http_app = make_app(
        "reg-http",
        "reg-http",
        AppProtocolConfig::Http(HttpAppConfig {
            base_url: http_base,
            openapi_url: Some("/openapi.json".to_string()),
            openapi_spec: None,
            operations: vec![],
            allow_raw_request: false,
            default_headers: BTreeMap::new(),
            auth: Some(AuthConfig::Bearer {
                token: "test-http-token".to_string(),
            }),
            timeout_secs: Some(5),
        }),
    );
    let grpc_app = make_app(
        "reg-grpc",
        "reg-grpc",
        AppProtocolConfig::Grpc(GrpcAppConfig {
            endpoint: grpc_endpoint,
            use_tls: false,
            use_reflection: true,
            descriptor_set_base64: None,
            default_metadata: BTreeMap::new(),
            auth: None,
            timeout_secs: Some(5),
        }),
    );
    let mcp_app = make_app(
        "reg-mcp",
        "reg-mcp",
        AppProtocolConfig::Mcp(McpAppConfig {
            transport: McpTransport::StreamableHttp {
                url: mcp_url,
                headers: BTreeMap::new(),
                auth: None,
            },
            timeout_secs: Some(10),
        }),
    );

    let http_tools = registry.discover_tools(&http_app).await.unwrap();
    let grpc_tools = registry.discover_tools(&grpc_app).await.unwrap();
    let mcp_tools = registry.discover_tools(&mcp_app).await.unwrap();

    assert!(http_tools.iter().all(|t| t.protocol == Protocol::Http));
    assert!(grpc_tools.iter().all(|t| t.protocol == Protocol::Grpc));
    assert!(mcp_tools.iter().all(|t| t.protocol == Protocol::Mcp));

    let mcp_add = mcp_tools.iter().find(|t| t.name == "add_numbers").unwrap();
    let out = registry
        .invoke(&mcp_app, mcp_add, json!({ "a": 2, "b": 3 }))
        .await
        .unwrap();
    assert_eq!(out.output["sum"], 5.0);
}
