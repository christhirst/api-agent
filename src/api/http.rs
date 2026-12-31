//! HTTP/JSON REST API with form-submit, SSE streaming, CORS, OpenAPI JSON, and MCP mount.

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::str::FromStr;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post};
use futures::{Stream, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tower_http::trace::TraceLayer;

use crate::api::build_cors_layer;
use crate::api::mcp::mcp_http_service;
use crate::domain::{
    AgentEvent, AgentRun, AgentSession, AppProtocolConfig, CreateAppInput, DiscoveredTool,
    ManagedApp, Protocol, RunAgentInput, UpdateAppInput,
};
use crate::error::{AppError, AppResult};
use crate::traits::AppServices;

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
struct ListAppsQuery {
    protocol: Option<String>,
    #[serde(default)]
    enabled_only: bool,
}

#[derive(Debug, Deserialize)]
struct ListToolsQuery {
    app_id: Option<String>,
    protocol: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ListSessionsQuery {
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct ListRunsQuery {
    session_id: Option<String>,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct CreateAppBody {
    slug: String,
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    protocol: Option<String>,
    config: Value,
    #[serde(default = "default_true")]
    enabled: bool,
}

#[derive(Debug, Deserialize)]
struct UpdateAppBody {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    protocol: Option<String>,
    #[serde(default)]
    config: Option<Value>,
    #[serde(default)]
    enabled: Option<bool>,
}

fn parse_optional_protocol(raw: Option<&str>) -> AppResult<Option<Protocol>> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => Protocol::from_str(s)
            .map(Some)
            .map_err(AppError::BadRequest),
        None => Ok(None),
    }
}

/// Parses a `RunAgentInput` from either `application/json` or `application/x-www-form-urlencoded`.
fn parse_run_agent_input(headers: &HeaderMap, body: &Bytes) -> AppResult<RunAgentInput> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| {
            s.split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
        });

    let input = match content_type.as_deref() {
        Some("application/x-www-form-urlencoded") => parse_form_run_input(body)?,
        Some("application/json") | None => serde_json::from_slice::<RunAgentInput>(body)
            .map_err(|err| AppError::BadRequest(format!("invalid JSON body: {err}")))?,
        Some(other) => {
            return Err(AppError::BadRequest(format!(
                "unsupported Content-Type '{other}' (expected application/json or application/x-www-form-urlencoded)"
            )));
        }
    };

    if input.prompt.trim().is_empty() {
        return Err(AppError::BadRequest("prompt must not be empty".to_string()));
    }

    Ok(input)
}

fn parse_form_run_input(body: &Bytes) -> AppResult<RunAgentInput> {
    let pairs: Vec<(String, String)> = serde_urlencoded::from_bytes(body)
        .map_err(|err| AppError::BadRequest(format!("invalid form body: {err}")))?;

    let mut prompt: Option<String> = None;
    let mut session_id: Option<String> = None;
    let mut app_ids: Vec<String> = Vec::new();
    let mut max_steps: Option<usize> = None;
    let mut model: Option<String> = None;
    let mut system_prompt: Option<String> = None;

    for (key, value) in pairs {
        match key.as_str() {
            "prompt" => prompt = Some(value),
            "session_id" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    session_id = Some(trimmed.to_string());
                }
            }
            "app_ids" | "app_id" => {
                for item in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    app_ids.push(item.to_string());
                }
            }
            "max_steps" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    let parsed = trimmed.parse::<usize>().map_err(|err| {
                        AppError::BadRequest(format!("invalid max_steps '{trimmed}': {err}"))
                    })?;
                    max_steps = Some(parsed);
                }
            }
            "model" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    model = Some(trimmed.to_string());
                }
            }
            "system_prompt" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    system_prompt = Some(trimmed.to_string());
                }
            }
            _ => {}
        }
    }

    let prompt = prompt
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::BadRequest("missing required form field 'prompt'".to_string()))?;

    Ok(RunAgentInput {
        prompt,
        session_id,
        app_ids,
        max_steps,
        model,
        system_prompt,
    })
}

async fn health() -> Json<Value> {
    Json(json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn openapi_json() -> Json<Value> {
    Json(build_openapi_spec())
}

async fn run_agent(
    State(services): State<AppServices>,
    headers: HeaderMap,
    body: Bytes,
) -> AppResult<Json<AgentRun>> {
    let input = parse_run_agent_input(&headers, &body)?;
    let run = services.agent.run_agent(input).await?;
    Ok(Json(run))
}

async fn stream_agent(
    State(services): State<AppServices>,
    headers: HeaderMap,
    body: Bytes,
) -> AppResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    let input = parse_run_agent_input(&headers, &body)?;
    let stream = services.agent.stream_agent(input).await?;
    let sse_stream = stream.map(|item| {
        let event = match item {
            Ok(ev) => event_to_sse(ev),
            Err(err) => Event::default().event("error").data(
                json!({
                    "error": err.to_string(),
                    "code": err.code(),
                })
                .to_string(),
            ),
        };
        Ok(event)
    });
    Ok(Sse::new(sse_stream).keep_alive(KeepAlive::default()))
}

fn event_to_sse(ev: AgentEvent) -> Event {
    let event_type = ev.event_type();
    let payload = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_string());
    Event::default().event(event_type).data(payload)
}

async fn list_apps(
    State(services): State<AppServices>,
    Query(query): Query<ListAppsQuery>,
) -> AppResult<Json<Vec<ManagedApp>>> {
    let protocol = parse_optional_protocol(query.protocol.as_deref())?;
    let apps = services
        .agent
        .list_apps(protocol, query.enabled_only)
        .await?;
    Ok(Json(apps.into_iter().map(|a| a.redacted()).collect()))
}

async fn register_app(
    State(services): State<AppServices>,
    Json(body): Json<CreateAppBody>,
) -> AppResult<(StatusCode, Json<ManagedApp>)> {
    let config = match parse_optional_protocol(body.protocol.as_deref())? {
        Some(protocol) => AppProtocolConfig::from_protocol_and_value(protocol, body.config)
            .map_err(|err| {
                AppError::BadRequest(format!(
                    "config does not match protocol '{protocol}': {err}"
                ))
            })?,
        None => serde_json::from_value::<AppProtocolConfig>(body.config).map_err(|err| {
            AppError::BadRequest(format!(
                "invalid app config (provide 'protocol' field or tagged config object): {err}"
            ))
        })?,
    };

    let input = CreateAppInput {
        slug: body.slug,
        name: body.name,
        description: body.description,
        config,
        enabled: body.enabled,
    };
    let app = services.agent.register_app(input).await?;
    Ok((StatusCode::CREATED, Json(app.redacted())))
}

async fn get_app(
    State(services): State<AppServices>,
    Path(id): Path<String>,
) -> AppResult<Json<ManagedApp>> {
    let app = services.agent.get_app(&id).await?;
    Ok(Json(app.redacted()))
}

async fn update_app(
    State(services): State<AppServices>,
    Path(id): Path<String>,
    Json(body): Json<UpdateAppBody>,
) -> AppResult<Json<ManagedApp>> {
    let explicit_protocol = parse_optional_protocol(body.protocol.as_deref())?;
    let config = match body.config {
        None => None,
        Some(raw) => Some(match explicit_protocol {
            Some(protocol) => {
                AppProtocolConfig::from_protocol_and_value(protocol, raw).map_err(|err| {
                    AppError::BadRequest(format!(
                        "config does not match protocol '{protocol}': {err}"
                    ))
                })?
            }
            None => match serde_json::from_value::<AppProtocolConfig>(raw.clone()) {
                Ok(tagged) => tagged,
                Err(_) => {
                    let existing = services.agent.get_app(&id).await?;
                    AppProtocolConfig::from_protocol_and_value(existing.protocol, raw).map_err(
                        |err| {
                            AppError::BadRequest(format!(
                                "invalid config for app protocol '{}': {err}",
                                existing.protocol
                            ))
                        },
                    )?
                }
            },
        }),
    };

    let input = UpdateAppInput {
        name: body.name,
        description: body.description,
        config,
        enabled: body.enabled,
    };
    let app = services.agent.update_app(&id, input).await?;
    Ok(Json(app.redacted()))
}

async fn delete_app(
    State(services): State<AppServices>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let deleted_id = services.agent.delete_app(&id).await?;
    Ok(Json(json!({
        "deleted": true,
        "id": deleted_id,
    })))
}

async fn discover_app_tools(
    State(services): State<AppServices>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let tools = services.agent.discover_app_tools(&id).await?;
    Ok(Json(json!({
        "app_id": id,
        "tools": tools,
    })))
}

async fn list_app_tools(
    State(services): State<AppServices>,
    Path(id): Path<String>,
) -> AppResult<Json<Vec<DiscoveredTool>>> {
    let tools = services.agent.list_app_tools(&id).await?;
    Ok(Json(tools))
}

async fn list_tools(
    State(services): State<AppServices>,
    Query(query): Query<ListToolsQuery>,
) -> AppResult<Json<Vec<DiscoveredTool>>> {
    let protocol = parse_optional_protocol(query.protocol.as_deref())?;
    let mut tools = match query
        .app_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(app_id) => services.agent.list_app_tools(app_id).await?,
        None => services.agent.list_tools(protocol).await?,
    };
    if let Some(proto) = protocol {
        tools.retain(|t| t.protocol == proto);
    }
    Ok(Json(tools))
}

async fn list_sessions(
    State(services): State<AppServices>,
    Query(query): Query<ListSessionsQuery>,
) -> AppResult<Json<Vec<AgentSession>>> {
    let sessions = services.agent.list_sessions(query.limit).await?;
    Ok(Json(sessions))
}

async fn get_session(
    State(services): State<AppServices>,
    Path(id): Path<String>,
) -> AppResult<Json<AgentSession>> {
    let session = services.agent.get_session(&id).await?;
    Ok(Json(session))
}

async fn delete_session(
    State(services): State<AppServices>,
    Path(id): Path<String>,
) -> AppResult<Json<Value>> {
    let deleted = services.agent.delete_session(&id).await?;
    if !deleted {
        return Err(AppError::NotFound(format!("session '{id}'")));
    }
    Ok(Json(json!({
        "deleted": true,
        "id": id,
    })))
}

async fn list_runs(
    State(services): State<AppServices>,
    Query(query): Query<ListRunsQuery>,
) -> AppResult<Json<Vec<AgentRun>>> {
    let session_id = query
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let runs = services.agent.list_runs(session_id, query.limit).await?;
    Ok(Json(runs))
}

async fn get_run(
    State(services): State<AppServices>,
    Path(id): Path<String>,
) -> AppResult<Json<AgentRun>> {
    let run = services.agent.get_run(&id).await?;
    Ok(Json(run))
}

/// Builds the Axum router serving REST endpoints, OpenAPI JSON, SSE streaming, CORS, and MCP `/mcp`.
pub fn build_http_router(services: AppServices) -> Router {
    let cors = build_cors_layer(&services.config.server.cors_origins, false);
    let mcp = mcp_http_service(services.clone());

    Router::new()
        .route("/health", get(health))
        .route("/openapi.json", get(openapi_json))
        .route("/api/v1/agent/run", post(run_agent))
        .route("/api/v1/agent/stream", post(stream_agent))
        .route("/api/v1/apps", get(list_apps).post(register_app))
        .route(
            "/api/v1/apps/{id}",
            get(get_app).put(update_app).delete(delete_app),
        )
        .route("/api/v1/apps/{id}/discover", post(discover_app_tools))
        .route("/api/v1/apps/{id}/tools", get(list_app_tools))
        .route("/api/v1/tools", get(list_tools))
        .route("/api/v1/sessions", get(list_sessions))
        .route(
            "/api/v1/sessions/{id}",
            get(get_session).delete(delete_session),
        )
        .route("/api/v1/runs", get(list_runs))
        .route("/api/v1/runs/{id}", get(get_run))
        .nest_service("/mcp", mcp)
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(services)
}

/// Binds and serves the HTTP/REST + MCP Streamable HTTP server until `shutdown` resolves.
pub async fn serve_http(
    addr: SocketAddr,
    services: AppServices,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> AppResult<()> {
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|err| AppError::Internal(format!("failed to bind HTTP address {addr}: {err}")))?;
    let router = build_http_router(services);
    tracing::info!(%addr, "HTTP/REST + MCP server listening");
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
        .map_err(|err| AppError::Internal(format!("HTTP server error: {err}")))
}

fn build_openapi_spec() -> Value {
    let run_request_body = json!({
        "required": true,
        "content": {
            "application/json": {
                "schema": { "$ref": "#/components/schemas/RunAgentRequest" }
            },
            "application/x-www-form-urlencoded": {
                "schema": { "$ref": "#/components/schemas/RunAgentFormRequest" }
            }
        }
    });

    json!({
        "openapi": "3.0.3",
        "info": {
            "title": "api-agent HTTP API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "LLM-powered agent service for managing and invoking external HTTP, gRPC, and MCP apps. MCP Streamable HTTP is mounted at /mcp."
        },
        "paths": {
            "/health": {
                "get": {
                    "summary": "Health check",
                    "responses": {
                        "200": {
                            "description": "Service is healthy",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "status": { "type": "string", "example": "ok" },
                                            "version": { "type": "string" }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            "/openapi.json": {
                "get": {
                    "summary": "OpenAPI 3.0.3 specification",
                    "responses": {
                        "200": { "description": "OpenAPI document" }
                    }
                }
            },
            "/api/v1/agent/run": {
                "post": {
                    "summary": "Run the agent synchronously",
                    "requestBody": run_request_body,
                    "responses": {
                        "200": {
                            "description": "Completed or failed agent run",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/AgentRun" }
                                }
                            }
                        },
                        "400": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                }
            },
            "/api/v1/agent/stream": {
                "post": {
                    "summary": "Run the agent and stream AgentEvent messages over SSE",
                    "requestBody": run_request_body,
                    "responses": {
                        "200": {
                            "description": "Server-sent event stream of AgentEvent JSON objects",
                            "content": {
                                "text/event-stream": {
                                    "schema": { "type": "string" }
                                }
                            }
                        },
                        "400": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                }
            },
            "/api/v1/apps": {
                "get": {
                    "summary": "List registered apps",
                    "parameters": [
                        {
                            "name": "protocol",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "string", "enum": ["http", "grpc", "mcp"] }
                        },
                        {
                            "name": "enabled_only",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "boolean" }
                        }
                    ],
                    "responses": {
                        "200": {
                            "description": "List of managed apps",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": { "$ref": "#/components/schemas/ManagedApp" }
                                    }
                                }
                            }
                        }
                    }
                },
                "post": {
                    "summary": "Register a new app",
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/CreateAppRequest" }
                            }
                        }
                    },
                    "responses": {
                        "201": {
                            "description": "Created app",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/ManagedApp" }
                                }
                            }
                        },
                        "400": { "$ref": "#/components/responses/ErrorResponse" },
                        "409": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                }
            },
            "/api/v1/apps/{id}": {
                "get": {
                    "summary": "Get an app by ID or slug",
                    "parameters": [
                        { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": {
                            "description": "Managed app",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/ManagedApp" }
                                }
                            }
                        },
                        "404": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                },
                "put": {
                    "summary": "Update an app by ID or slug",
                    "parameters": [
                        { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/UpdateAppRequest" }
                            }
                        }
                    },
                    "responses": {
                        "200": {
                            "description": "Updated app",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/ManagedApp" }
                                }
                            }
                        },
                        "404": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                },
                "delete": {
                    "summary": "Delete an app by ID or slug",
                    "parameters": [
                        { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": {
                            "description": "Deletion confirmation",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/DeleteResponse" }
                                }
                            }
                        },
                        "404": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                }
            },
            "/api/v1/apps/{id}/discover": {
                "post": {
                    "summary": "Discover and persist tools for an app",
                    "parameters": [
                        { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": {
                            "description": "Discovered tools",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "app_id": { "type": "string" },
                                            "tools": {
                                                "type": "array",
                                                "items": { "$ref": "#/components/schemas/DiscoveredTool" }
                                            }
                                        }
                                    }
                                }
                            }
                        },
                        "404": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                }
            },
            "/api/v1/apps/{id}/tools": {
                "get": {
                    "summary": "List discovered tools for an app",
                    "parameters": [
                        { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": {
                            "description": "List of discovered tools",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": { "$ref": "#/components/schemas/DiscoveredTool" }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            "/api/v1/tools": {
                "get": {
                    "summary": "List all discovered tools",
                    "parameters": [
                        { "name": "app_id", "in": "query", "required": false, "schema": { "type": "string" } },
                        { "name": "protocol", "in": "query", "required": false, "schema": { "type": "string", "enum": ["http", "grpc", "mcp"] } }
                    ],
                    "responses": {
                        "200": {
                            "description": "List of discovered tools",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": { "$ref": "#/components/schemas/DiscoveredTool" }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            "/api/v1/sessions": {
                "get": {
                    "summary": "List agent sessions",
                    "parameters": [
                        { "name": "limit", "in": "query", "required": false, "schema": { "type": "integer", "minimum": 1 } }
                    ],
                    "responses": {
                        "200": {
                            "description": "List of agent sessions",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": { "$ref": "#/components/schemas/AgentSession" }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            "/api/v1/sessions/{id}": {
                "get": {
                    "summary": "Get an agent session by ID",
                    "parameters": [
                        { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": {
                            "description": "Agent session",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/AgentSession" }
                                }
                            }
                        },
                        "404": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                },
                "delete": {
                    "summary": "Delete an agent session by ID",
                    "parameters": [
                        { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": {
                            "description": "Deletion confirmation",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/DeleteResponse" }
                                }
                            }
                        },
                        "404": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                }
            },
            "/api/v1/runs": {
                "get": {
                    "summary": "List agent runs",
                    "parameters": [
                        { "name": "session_id", "in": "query", "required": false, "schema": { "type": "string" } },
                        { "name": "limit", "in": "query", "required": false, "schema": { "type": "integer", "minimum": 1 } }
                    ],
                    "responses": {
                        "200": {
                            "description": "List of agent runs",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": { "$ref": "#/components/schemas/AgentRun" }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            "/api/v1/runs/{id}": {
                "get": {
                    "summary": "Get an agent run by ID",
                    "parameters": [
                        { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": {
                            "description": "Agent run",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/AgentRun" }
                                }
                            }
                        },
                        "404": { "$ref": "#/components/responses/ErrorResponse" }
                    }
                }
            }
        },
        "components": {
            "responses": {
                "ErrorResponse": {
                    "description": "Error response",
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "properties": {
                                    "error": { "type": "string" },
                                    "code": { "type": "string" }
                                },
                                "required": ["error", "code"]
                            }
                        }
                    }
                }
            },
            "schemas": {
                "RunAgentRequest": {
                    "type": "object",
                    "required": ["prompt"],
                    "properties": {
                        "prompt": { "type": "string" },
                        "session_id": { "type": "string", "nullable": true },
                        "app_ids": { "type": "array", "items": { "type": "string" } },
                        "max_steps": { "type": "integer", "minimum": 1, "nullable": true },
                        "model": { "type": "string", "nullable": true },
                        "system_prompt": { "type": "string", "nullable": true }
                    }
                },
                "RunAgentFormRequest": {
                    "type": "object",
                    "required": ["prompt"],
                    "properties": {
                        "prompt": { "type": "string" },
                        "session_id": { "type": "string" },
                        "app_ids": { "type": "string", "description": "Comma-separated app IDs or slugs" },
                        "max_steps": { "type": "integer", "minimum": 1 },
                        "model": { "type": "string" },
                        "system_prompt": { "type": "string" }
                    }
                },
                "CreateAppRequest": {
                    "type": "object",
                    "required": ["slug", "name", "config"],
                    "properties": {
                        "slug": { "type": "string" },
                        "name": { "type": "string" },
                        "description": { "type": "string" },
                        "protocol": { "type": "string", "enum": ["http", "grpc", "mcp"] },
                        "config": { "type": "object" },
                        "enabled": { "type": "boolean", "default": true }
                    }
                },
                "UpdateAppRequest": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string" },
                        "description": { "type": "string" },
                        "protocol": { "type": "string", "enum": ["http", "grpc", "mcp"] },
                        "config": { "type": "object" },
                        "enabled": { "type": "boolean" }
                    }
                },
                "ManagedApp": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "slug": { "type": "string" },
                        "name": { "type": "string" },
                        "description": { "type": "string" },
                        "protocol": { "type": "string", "enum": ["http", "grpc", "mcp"] },
                        "config": { "type": "object" },
                        "enabled": { "type": "boolean" },
                        "created_at": { "type": "string", "format": "date-time" },
                        "updated_at": { "type": "string", "format": "date-time" }
                    }
                },
                "DiscoveredTool": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "app_id": { "type": "string" },
                        "app_slug": { "type": "string" },
                        "name": { "type": "string" },
                        "qualified_name": { "type": "string" },
                        "description": { "type": "string" },
                        "protocol": { "type": "string", "enum": ["http", "grpc", "mcp"] },
                        "input_schema": { "type": "object" },
                        "metadata": { "type": "object" },
                        "updated_at": { "type": "string", "format": "date-time" }
                    }
                },
                "AgentSession": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "title": { "type": "string", "nullable": true },
                        "app_ids": { "type": "array", "items": { "type": "string" } },
                        "messages": { "type": "array", "items": { "type": "object" } },
                        "created_at": { "type": "string", "format": "date-time" },
                        "updated_at": { "type": "string", "format": "date-time" }
                    }
                },
                "AgentRun": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "session_id": { "type": "string" },
                        "prompt": { "type": "string" },
                        "app_ids": { "type": "array", "items": { "type": "string" } },
                        "status": { "type": "string", "enum": ["running", "completed", "failed"] },
                        "final_response": { "type": "string", "nullable": true },
                        "tool_calls": { "type": "array", "items": { "type": "object" } },
                        "error": { "type": "string", "nullable": true },
                        "created_at": { "type": "string", "format": "date-time" },
                        "completed_at": { "type": "string", "format": "date-time", "nullable": true }
                    }
                },
                "DeleteResponse": {
                    "type": "object",
                    "properties": {
                        "deleted": { "type": "boolean" },
                        "id": { "type": "string" }
                    }
                }
            }
        }
    })
}
