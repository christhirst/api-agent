use std::collections::BTreeMap;
use std::sync::Arc;

use api_agent::api::{build_http_router, serve_grpc_incoming};
use api_agent::config::AppConfig;
use api_agent::domain::{
    AgentEvent, AgentRun, AgentSession, AppProtocolConfig, AuthConfig, ChatMessage, ChatRole,
    CreateAppInput, DiscoveredTool, HttpAppConfig, ManagedApp, Protocol, REDACTED_VALUE,
    RunAgentInput, RunStatus, ToolMetadata, UpdateAppInput,
};
use api_agent::error::{AppError, AppResult};
use api_agent::proto::api_agent_service_client::ApiAgentServiceClient;
use api_agent::proto::{
    DeleteAppRequest, DiscoverAppToolsRequest, GetAppRequest, GetRunRequest, GetSessionRequest,
    ListAppsRequest, ListRunsRequest, ListSessionsRequest, ListToolsRequest, RegisterAppRequest,
    RunAgentRequest, UpdateAppRequest,
};
use api_agent::traits::{AgentEventStream, AgentService, AppServices, Repository};
use async_trait::async_trait;
use axum::body::Body;
use chrono::Utc;
use futures::StreamExt;
use http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use prost::Message as _;
use rmcp::ServiceExt;
use rmcp::model::CallToolRequestParams;
use rmcp::transport::StreamableHttpClientTransport;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic_reflection::pb::v1::ServerReflectionRequest;
use tonic_reflection::pb::v1::server_reflection_client::ServerReflectionClient;
use tonic_reflection::pb::v1::server_reflection_request::MessageRequest;
use tonic_reflection::pb::v1::server_reflection_response::MessageResponse;
use tower::ServiceExt as _;

#[derive(Default)]
struct MockState {
    apps: BTreeMap<String, ManagedApp>,
    tools: BTreeMap<String, Vec<DiscoveredTool>>,
    sessions: BTreeMap<String, AgentSession>,
    runs: BTreeMap<String, AgentRun>,
    last_run_input: Option<RunAgentInput>,
    next_id: u64,
}

impl MockState {
    fn next_id(&mut self, prefix: &str) -> String {
        self.next_id += 1;
        format!("{prefix}-{}", self.next_id)
    }

    fn find_app_key(&self, id_or_slug: &str) -> Option<String> {
        if self.apps.contains_key(id_or_slug) {
            return Some(id_or_slug.to_string());
        }
        self.apps
            .iter()
            .find(|(_, app)| app.slug == id_or_slug)
            .map(|(k, _)| k.clone())
    }
}

#[derive(Clone, Default)]
struct MockService {
    state: Arc<Mutex<MockState>>,
}

#[async_trait]
impl Repository for MockService {
    async fn create_app(&self, app: &ManagedApp) -> AppResult<ManagedApp> {
        let mut st = self.state.lock().await;
        st.apps.insert(app.id.clone(), app.clone());
        Ok(app.clone())
    }

    async fn get_app(&self, id_or_slug: &str) -> AppResult<Option<ManagedApp>> {
        let st = self.state.lock().await;
        Ok(st
            .find_app_key(id_or_slug)
            .and_then(|k| st.apps.get(&k).cloned()))
    }

    async fn list_apps(
        &self,
        protocol: Option<Protocol>,
        enabled_only: bool,
    ) -> AppResult<Vec<ManagedApp>> {
        let st = self.state.lock().await;
        Ok(st
            .apps
            .values()
            .filter(|a| protocol.is_none_or(|p| a.protocol == p))
            .filter(|a| !enabled_only || a.enabled)
            .cloned()
            .collect())
    }

    async fn update_app(&self, app: &ManagedApp) -> AppResult<ManagedApp> {
        let mut st = self.state.lock().await;
        st.apps.insert(app.id.clone(), app.clone());
        Ok(app.clone())
    }

    async fn delete_app(&self, id_or_slug: &str) -> AppResult<Option<String>> {
        let mut st = self.state.lock().await;
        let Some(key) = st.find_app_key(id_or_slug) else {
            return Ok(None);
        };
        st.apps.remove(&key);
        st.tools.remove(&key);
        Ok(Some(key))
    }

    async fn replace_app_tools(
        &self,
        app_id: &str,
        tools: &[DiscoveredTool],
    ) -> AppResult<Vec<DiscoveredTool>> {
        let mut st = self.state.lock().await;
        st.tools.insert(app_id.to_string(), tools.to_vec());
        Ok(tools.to_vec())
    }

    async fn list_app_tools(&self, app_id: &str) -> AppResult<Vec<DiscoveredTool>> {
        let st = self.state.lock().await;
        Ok(st.tools.get(app_id).cloned().unwrap_or_default())
    }

    async fn list_all_tools(&self, protocol: Option<Protocol>) -> AppResult<Vec<DiscoveredTool>> {
        let st = self.state.lock().await;
        Ok(st
            .tools
            .values()
            .flatten()
            .filter(|t| protocol.is_none_or(|p| t.protocol == p))
            .cloned()
            .collect())
    }

    async fn create_session(&self, session: &AgentSession) -> AppResult<AgentSession> {
        let mut st = self.state.lock().await;
        st.sessions.insert(session.id.clone(), session.clone());
        Ok(session.clone())
    }

    async fn get_session(&self, id: &str) -> AppResult<Option<AgentSession>> {
        let st = self.state.lock().await;
        Ok(st.sessions.get(id).cloned())
    }

    async fn list_sessions(&self, limit: Option<usize>) -> AppResult<Vec<AgentSession>> {
        let st = self.state.lock().await;
        let iter = st.sessions.values().cloned();
        Ok(match limit {
            Some(n) => iter.take(n).collect(),
            None => iter.collect(),
        })
    }

    async fn update_session(&self, session: &AgentSession) -> AppResult<AgentSession> {
        let mut st = self.state.lock().await;
        st.sessions.insert(session.id.clone(), session.clone());
        Ok(session.clone())
    }

    async fn append_session_messages(
        &self,
        session_id: &str,
        messages: &[ChatMessage],
    ) -> AppResult<AgentSession> {
        let mut st = self.state.lock().await;
        let session = st
            .sessions
            .get_mut(session_id)
            .ok_or_else(|| AppError::NotFound(format!("session '{session_id}'")))?;
        session.messages.extend_from_slice(messages);
        session.updated_at = Utc::now();
        Ok(session.clone())
    }

    async fn delete_session(&self, id: &str) -> AppResult<bool> {
        let mut st = self.state.lock().await;
        Ok(st.sessions.remove(id).is_some())
    }

    async fn create_run(&self, run: &AgentRun) -> AppResult<AgentRun> {
        let mut st = self.state.lock().await;
        st.runs.insert(run.id.clone(), run.clone());
        Ok(run.clone())
    }

    async fn update_run(&self, run: &AgentRun) -> AppResult<AgentRun> {
        let mut st = self.state.lock().await;
        st.runs.insert(run.id.clone(), run.clone());
        Ok(run.clone())
    }

    async fn get_run(&self, id: &str) -> AppResult<Option<AgentRun>> {
        let st = self.state.lock().await;
        Ok(st.runs.get(id).cloned())
    }

    async fn list_runs(
        &self,
        session_id: Option<&str>,
        limit: Option<usize>,
    ) -> AppResult<Vec<AgentRun>> {
        let st = self.state.lock().await;
        let iter = st
            .runs
            .values()
            .filter(|r| session_id.is_none_or(|sid| r.session_id == sid))
            .cloned();
        Ok(match limit {
            Some(n) => iter.take(n).collect(),
            None => iter.collect(),
        })
    }
}

#[async_trait]
impl AgentService for MockService {
    async fn run_agent(&self, input: RunAgentInput) -> AppResult<AgentRun> {
        let mut st = self.state.lock().await;
        st.last_run_input = Some(input.clone());
        let now = Utc::now();
        let session_id = input
            .session_id
            .clone()
            .unwrap_or_else(|| st.next_id("sess"));
        st.sessions
            .entry(session_id.clone())
            .or_insert_with(|| AgentSession {
                id: session_id.clone(),
                title: Some(input.prompt.clone()),
                app_ids: input.app_ids.clone(),
                messages: vec![ChatMessage {
                    role: ChatRole::User,
                    content: Some(input.prompt.clone()),
                    tool_calls: vec![],
                    tool_call_id: None,
                    name: None,
                }],
                created_at: now,
                updated_at: now,
            });
        let run_id = st.next_id("run");
        let run = AgentRun {
            id: run_id.clone(),
            session_id,
            prompt: input.prompt.clone(),
            app_ids: input.app_ids,
            status: RunStatus::Completed,
            final_response: Some(format!("Echo: {}", input.prompt)),
            tool_calls: vec![],
            error: None,
            created_at: now,
            completed_at: Some(now),
        };
        st.runs.insert(run_id, run.clone());
        Ok(run)
    }

    async fn stream_agent(&self, input: RunAgentInput) -> AppResult<AgentEventStream> {
        let run = self.run_agent(input.clone()).await?;
        let now = Utc::now();
        let events = vec![
            Ok(AgentEvent::RunStarted {
                run_id: run.id.clone(),
                session_id: run.session_id.clone(),
                timestamp: now,
            }),
            Ok(AgentEvent::Thinking {
                run_id: run.id.clone(),
                session_id: run.session_id.clone(),
                step: 1,
                message: Some("Planning response".to_string()),
                timestamp: now,
            }),
            Ok(AgentEvent::ToolCallProgress {
                run_id: run.id.clone(),
                session_id: run.session_id.clone(),
                call_id: "call-prog-1".to_string(),
                app_id: "app-1".to_string(),
                app_slug: "ai-agent".to_string(),
                tool_name: "Research".to_string(),
                elapsed_ms: 10_000,
                message: "Running ai-agent/Research (10s elapsed)...".to_string(),
                timestamp: now,
            }),
            Ok(AgentEvent::Completed {
                run_id: run.id.clone(),
                session_id: run.session_id.clone(),
                final_response: run.final_response.clone().unwrap_or_default(),
                timestamp: now,
            }),
        ];
        Ok(Box::pin(futures::stream::iter(events)))
    }

    async fn register_app(&self, input: CreateAppInput) -> AppResult<ManagedApp> {
        let mut st = self.state.lock().await;
        if st.apps.values().any(|a| a.slug == input.slug) {
            return Err(AppError::Conflict(format!(
                "app slug '{}' already exists",
                input.slug
            )));
        }
        let now = Utc::now();
        let id = st.next_id("app");
        let app = ManagedApp {
            id: id.clone(),
            slug: input.slug,
            name: input.name,
            description: input.description,
            protocol: input.config.protocol(),
            config: input.config,
            enabled: input.enabled,
            created_at: now,
            updated_at: now,
        };
        st.apps.insert(id, app.clone());
        Ok(app)
    }

    async fn get_app(&self, id_or_slug: &str) -> AppResult<ManagedApp> {
        let st = self.state.lock().await;
        let key = st
            .find_app_key(id_or_slug)
            .ok_or_else(|| AppError::NotFound(format!("app '{id_or_slug}'")))?;
        Ok(st.apps[&key].clone())
    }

    async fn list_apps(
        &self,
        protocol: Option<Protocol>,
        enabled_only: bool,
    ) -> AppResult<Vec<ManagedApp>> {
        Repository::list_apps(self, protocol, enabled_only).await
    }

    async fn update_app(&self, id_or_slug: &str, input: UpdateAppInput) -> AppResult<ManagedApp> {
        let mut st = self.state.lock().await;
        let key = st
            .find_app_key(id_or_slug)
            .ok_or_else(|| AppError::NotFound(format!("app '{id_or_slug}'")))?;
        let app = st.apps.get_mut(&key).unwrap();
        if let Some(name) = input.name {
            app.name = name;
        }
        if let Some(desc) = input.description {
            app.description = desc;
        }
        if let Some(config) = input.config {
            app.protocol = config.protocol();
            app.config = config;
        }
        if let Some(enabled) = input.enabled {
            app.enabled = enabled;
        }
        app.updated_at = Utc::now();
        Ok(app.clone())
    }

    async fn delete_app(&self, id_or_slug: &str) -> AppResult<String> {
        Repository::delete_app(self, id_or_slug)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("app '{id_or_slug}'")))
    }

    async fn discover_app_tools(&self, id_or_slug: &str) -> AppResult<Vec<DiscoveredTool>> {
        let mut st = self.state.lock().await;
        let key = st
            .find_app_key(id_or_slug)
            .ok_or_else(|| AppError::NotFound(format!("app '{id_or_slug}'")))?;
        let app = st.apps[&key].clone();
        let tool = DiscoveredTool {
            id: st.next_id("tool"),
            app_id: app.id.clone(),
            app_slug: app.slug.clone(),
            name: "ping".to_string(),
            qualified_name: format!("{}.ping", app.slug),
            description: "Ping endpoint".to_string(),
            protocol: app.protocol,
            input_schema: json!({"type": "object", "properties": {}}),
            metadata: ToolMetadata::Http {
                method: "GET".to_string(),
                path_template: "/ping".to_string(),
                path_params: vec![],
                query_params: vec![],
                has_body: false,
                is_raw: false,
            },
            updated_at: Utc::now(),
        };
        let list = vec![tool];
        st.tools.insert(app.id.clone(), list.clone());
        Ok(list)
    }

    async fn list_tools(&self, protocol: Option<Protocol>) -> AppResult<Vec<DiscoveredTool>> {
        Repository::list_all_tools(self, protocol).await
    }

    async fn list_app_tools(&self, id_or_slug: &str) -> AppResult<Vec<DiscoveredTool>> {
        let st = self.state.lock().await;
        let key = st
            .find_app_key(id_or_slug)
            .ok_or_else(|| AppError::NotFound(format!("app '{id_or_slug}'")))?;
        Ok(st.tools.get(&key).cloned().unwrap_or_default())
    }

    async fn get_run(&self, id: &str) -> AppResult<AgentRun> {
        Repository::get_run(self, id)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("run '{id}'")))
    }

    async fn list_runs(
        &self,
        session_id: Option<&str>,
        limit: Option<usize>,
    ) -> AppResult<Vec<AgentRun>> {
        Repository::list_runs(self, session_id, limit).await
    }

    async fn get_session(&self, id: &str) -> AppResult<AgentSession> {
        Repository::get_session(self, id)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("session '{id}'")))
    }

    async fn list_sessions(&self, limit: Option<usize>) -> AppResult<Vec<AgentSession>> {
        Repository::list_sessions(self, limit).await
    }

    async fn delete_session(&self, id: &str) -> AppResult<bool> {
        Repository::delete_session(self, id).await
    }
}

fn make_services() -> (MockService, AppServices) {
    let mock = MockService::default();
    let services = AppServices {
        agent: Arc::new(mock.clone()),
        repo: Arc::new(mock.clone()),
        config: Arc::new(AppConfig::default()),
    };
    (mock, services)
}

async fn read_json(res: axum::response::Response) -> Value {
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn http_rest_form_sse_openapi_and_cors() {
    let (mock, services) = make_services();
    let router = build_http_router(services);

    // 1. Health check
    let res = router
        .clone()
        .oneshot(Request::get("/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = read_json(res).await;
    assert_eq!(body["status"], "ok");
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));

    // 2. OpenAPI JSON
    let res = router
        .clone()
        .oneshot(Request::get("/openapi.json").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let spec = read_json(res).await;
    assert_eq!(spec["openapi"], "3.0.3");
    assert!(spec["paths"]["/api/v1/agent/run"].is_object());
    assert!(spec["paths"]["/api/v1/agent/stream"].is_object());
    assert!(spec["paths"]["/api/v1/apps"].is_object());
    assert!(spec["paths"]["/api/v1/apps/{id}/discover"].is_object());
    assert!(spec["paths"]["/api/v1/tools"].is_object());
    assert!(spec["paths"]["/api/v1/sessions"].is_object());
    assert!(spec["paths"]["/api/v1/runs"].is_object());
    assert!(
        spec["components"]["schemas"]["RunAgentRequest"]["properties"]["system_prompt"].is_object()
    );
    assert!(
        spec["components"]["schemas"]["RunAgentFormRequest"]["properties"]["system_prompt"]
            .is_object()
    );

    // 3. CORS preflight OPTIONS
    let res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/api/v1/agent/run")
                .header(header::ORIGIN, "https://ui.example.com")
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "content-type")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(res.status().is_success());
    assert_eq!(
        res.headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some("*")
    );

    // 4. POST /api/v1/agent/run with JSON
    let res = router
        .clone()
        .oneshot(
            Request::post("/api/v1/agent/run")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "prompt": "hello json",
                        "app_ids": ["alpha"],
                        "max_steps": 4,
                        "model": "test-model",
                        "system_prompt": "Be concise and cite tables."
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let run_json = read_json(res).await;
    let run_id = run_json["id"].as_str().unwrap().to_string();
    let session_id = run_json["session_id"].as_str().unwrap().to_string();
    assert_eq!(run_json["final_response"], "Echo: hello json");
    assert_eq!(run_json["app_ids"], json!(["alpha"]));
    {
        let st = mock.state.lock().await;
        let last = st.last_run_input.as_ref().unwrap();
        assert_eq!(
            last.system_prompt.as_deref(),
            Some("Be concise and cite tables.")
        );
    }

    // 5. POST /api/v1/agent/run with application/x-www-form-urlencoded
    let res = router
        .clone()
        .oneshot(
            Request::post("/api/v1/agent/run")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from(
                    format!(
                        "prompt=hello+form&session_id={session_id}&app_ids=app1%2C+app2&max_steps=3&model=form-model&system_prompt=Use+solidflow+ns"
                    ),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let form_run = read_json(res).await;
    assert_eq!(form_run["final_response"], "Echo: hello form");
    assert_eq!(form_run["session_id"], session_id);
    assert_eq!(form_run["app_ids"], json!(["app1", "app2"]));
    {
        let st = mock.state.lock().await;
        let last = st.last_run_input.as_ref().unwrap();
        assert_eq!(last.max_steps, Some(3));
        assert_eq!(last.model.as_deref(), Some("form-model"));
        assert_eq!(last.system_prompt.as_deref(), Some("Use solidflow ns"));
    }

    // 6. POST /api/v1/agent/stream SSE (form-urlencoded & JSON)
    let res = router
        .clone()
        .oneshot(
            Request::post("/api/v1/agent/stream")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from("prompt=stream+me&app_ids=a%2Cb"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let ct = res
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(ct.starts_with("text/event-stream"));
    let sse_text =
        String::from_utf8(res.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert!(sse_text.contains("event: run_started"));
    assert!(sse_text.contains("event: thinking"));
    assert!(sse_text.contains("event: tool_call_progress"));
    assert!(sse_text.contains("Running ai-agent/Research (10s elapsed)..."));
    assert!(sse_text.contains("event: completed"));
    assert!(sse_text.contains("Echo: stream me"));

    let res = router
        .clone()
        .oneshot(
            Request::post("/api/v1/agent/stream")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({"prompt": "stream json"}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let sse_text =
        String::from_utf8(res.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert!(sse_text.contains("Echo: stream json"));

    // 7. Apps CRUD + secret redaction + discover + tools
    let res = router
        .clone()
        .oneshot(
            Request::post("/api/v1/apps")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "slug": "weather",
                        "name": "Weather API",
                        "description": "Forecasts",
                        "protocol": "http",
                        "config": {
                            "base_url": "https://weather.example.com",
                            "auth": { "type": "bearer", "token": "super-secret-token" }
                        },
                        "enabled": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let app = read_json(res).await;
    let app_id = app["id"].as_str().unwrap().to_string();
    assert_eq!(app["slug"], "weather");
    assert_eq!(app["config"]["config"]["auth"]["token"], REDACTED_VALUE);

    let res = router
        .clone()
        .oneshot(Request::get("/api/v1/apps").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await.as_array().unwrap().len(), 1);

    let res = router
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/apps/{app_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await["slug"], "weather");

    let res = router
        .clone()
        .oneshot(
            Request::put(format!("/api/v1/apps/{app_id}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({"name": "Weather v2"}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await["name"], "Weather v2");

    let res = router
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/apps/{app_id}/discover"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let discovered = read_json(res).await;
    assert_eq!(discovered["tools"].as_array().unwrap().len(), 1);

    let res = router
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/apps/{app_id}/tools"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await.as_array().unwrap().len(), 1);

    let res = router
        .clone()
        .oneshot(
            Request::get("/api/v1/tools?protocol=http")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await.as_array().unwrap().len(), 1);

    // 8. Runs & sessions
    let res = router
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/runs?session_id={session_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await.as_array().unwrap().len(), 2);

    let res = router
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/runs/{run_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await["id"], run_id);

    let res = router
        .clone()
        .oneshot(
            Request::get("/api/v1/sessions")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(!read_json(res).await.as_array().unwrap().is_empty());

    let res = router
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/sessions/{session_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await["id"], session_id);

    let res = router
        .clone()
        .oneshot(
            Request::delete(format!("/api/v1/sessions/{session_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await["deleted"], true);

    let res = router
        .clone()
        .oneshot(
            Request::delete(format!("/api/v1/apps/{app_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(read_json(res).await["deleted"], true);
}

fn grpc_web_frame(payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0); // uncompressed data frame
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

#[tokio::test]
async fn grpc_unary_stream_reflection_and_grpc_web() {
    let (mock, services) = make_services();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let server_task = tokio::spawn(serve_grpc_incoming(incoming, services, async move {
        let _ = shutdown_rx.await;
    }));

    let endpoint = format!("http://{addr}");
    let mut client = ApiAgentServiceClient::connect(endpoint.clone())
        .await
        .unwrap();

    // RegisterApp + redaction + GetApp + ListApps + UpdateApp + Discover + ListTools
    let reg = client
        .register_app(RegisterAppRequest {
            slug: "billing".to_string(),
            name: "Billing API".to_string(),
            description: "Invoices".to_string(),
            protocol: "http".to_string(),
            config_json: json!({
                "base_url": "https://billing.example.com",
                "auth": { "type": "bearer", "token": "secret-grpc-token" }
            })
            .to_string(),
            enabled: Some(true),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reg.slug, "billing");
    assert!(reg.config_json.contains(REDACTED_VALUE));
    assert!(!reg.config_json.contains("secret-grpc-token"));

    let fetched = client
        .get_app(GetAppRequest {
            id_or_slug: "billing".to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fetched.id, reg.id);

    let apps = client
        .list_apps(ListAppsRequest {
            protocol: Some("http".to_string()),
            enabled_only: Some(true),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(apps.apps.len(), 1);

    let updated = client
        .update_app(UpdateAppRequest {
            id_or_slug: reg.id.clone(),
            name: Some("Billing v2".to_string()),
            description: None,
            config_json: None,
            enabled: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(updated.name, "Billing v2");

    let discovered = client
        .discover_app_tools(DiscoverAppToolsRequest {
            id_or_slug: reg.id.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(discovered.tools.len(), 1);

    let tools = client
        .list_tools(ListToolsRequest {
            app_id_or_slug: Some(reg.id.clone()),
            protocol: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(tools.tools.len(), 1);

    // Unary RunAgent + GetRun + ListRuns + GetSession + ListSessions
    let run = client
        .run_agent(RunAgentRequest {
            prompt: "hello grpc".to_string(),
            session_id: None,
            app_ids: vec!["billing".to_string()],
            max_steps: Some(5),
            model: Some("grpc-model".to_string()),
            system_prompt: Some("gRPC orchestration rules".to_string()),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(run.final_response.as_deref(), Some("Echo: hello grpc"));
    {
        let st = mock.state.lock().await;
        assert_eq!(
            st.last_run_input
                .as_ref()
                .and_then(|i| i.system_prompt.as_deref()),
            Some("gRPC orchestration rules")
        );
    }

    let fetched_run = client
        .get_run(GetRunRequest { id: run.id.clone() })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fetched_run.id, run.id);

    let runs = client
        .list_runs(ListRunsRequest {
            session_id: Some(run.session_id.clone()),
            limit: Some(10),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(runs.runs.len(), 1);

    let session = client
        .get_session(GetSessionRequest {
            id: run.session_id.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(session.id, run.session_id);

    let sessions = client
        .list_sessions(ListSessionsRequest { limit: Some(10) })
        .await
        .unwrap()
        .into_inner();
    assert!(!sessions.sessions.is_empty());

    // Server-streaming StreamAgent
    let mut stream = client
        .stream_agent(RunAgentRequest {
            prompt: "stream grpc".to_string(),
            session_id: Some(run.session_id.clone()),
            app_ids: vec![],
            max_steps: None,
            model: None,
            system_prompt: Some("stream rules".to_string()),
        })
        .await
        .unwrap()
        .into_inner();
    let mut event_types = Vec::new();
    let mut saw_progress_elapsed = None;
    while let Some(ev) = stream.next().await {
        let ev = ev.unwrap();
        assert!(ev.payload_json.is_some());
        if ev.event_type == "tool_call_progress" {
            saw_progress_elapsed = ev.elapsed_ms;
            assert_eq!(ev.app_slug.as_deref(), Some("ai-agent"));
            assert_eq!(ev.tool_name.as_deref(), Some("Research"));
        }
        event_types.push(ev.event_type);
    }
    assert_eq!(
        event_types,
        vec!["run_started", "thinking", "tool_call_progress", "completed"]
    );
    assert_eq!(saw_progress_elapsed, Some(10_000));

    // Server Reflection v1 check
    let refl_channel = tonic::transport::Channel::from_shared(endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut refl = ServerReflectionClient::new(refl_channel);
    let req_stream = futures::stream::once(async {
        ServerReflectionRequest {
            host: "".to_string(),
            message_request: Some(MessageRequest::ListServices(String::new())),
        }
    });
    let mut refl_resp = refl
        .server_reflection_info(req_stream)
        .await
        .unwrap()
        .into_inner();
    let first = refl_resp.next().await.unwrap().unwrap();
    let service_names: Vec<String> = match first.message_response {
        Some(MessageResponse::ListServicesResponse(list)) => {
            list.service.into_iter().map(|s| s.name).collect()
        }
        other => panic!("unexpected reflection response: {other:?}"),
    };
    assert!(
        service_names
            .iter()
            .any(|name| name == "api_agent.v1.ApiAgentService"),
        "expected ApiAgentService in reflection list, got {service_names:?}"
    );

    // Raw HTTP/1.1 gRPC-Web request (`application/grpc-web+proto`)
    let encoded_req = ListAppsRequest {
        protocol: None,
        enabled_only: None,
    }
    .encode_to_vec();
    let http_client = reqwest::Client::builder().http1_only().build().unwrap();
    let web_resp = http_client
        .post(format!("{endpoint}/api_agent.v1.ApiAgentService/ListApps"))
        .header("content-type", "application/grpc-web+proto")
        .header("x-grpc-web", "1")
        .header("origin", "https://web.example.com")
        .body(grpc_web_frame(&encoded_req))
        .send()
        .await
        .unwrap();
    assert_eq!(web_resp.status(), 200);
    let resp_ct = web_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        resp_ct.starts_with("application/grpc-web"),
        "unexpected gRPC-Web content-type: {resp_ct}"
    );
    assert_eq!(
        web_resp
            .headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("*")
    );
    let body_bytes = web_resp.bytes().await.unwrap();
    assert!(body_bytes.len() >= 5, "expected gRPC-Web framed response");
    assert_eq!(body_bytes[0], 0);
    let msg_len =
        u32::from_be_bytes([body_bytes[1], body_bytes[2], body_bytes[3], body_bytes[4]]) as usize;
    let list_resp =
        api_agent::proto::ListAppsResponse::decode(&body_bytes[5..5 + msg_len]).unwrap();
    assert_eq!(list_resp.apps.len(), 1);
    assert_eq!(list_resp.apps[0].slug, "billing");
    let trailers = String::from_utf8_lossy(&body_bytes[5 + msg_len..]);
    assert!(
        trailers.contains("grpc-status:0"),
        "expected grpc-status:0 trailer, got {trailers:?}"
    );

    // DeleteApp cleanup
    let deleted = client
        .delete_app(DeleteAppRequest { id_or_slug: reg.id })
        .await
        .unwrap()
        .into_inner();
    assert!(deleted.deleted);

    let _ = shutdown_tx.send(());
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn mcp_streamable_http_tools() {
    let (mock, services) = make_services();

    // Seed one app with a secret token to confirm MCP redacts it.
    services
        .agent
        .register_app(CreateAppInput {
            slug: "crm".to_string(),
            name: "CRM".to_string(),
            description: "Customer records".to_string(),
            config: AppProtocolConfig::Http(HttpAppConfig {
                base_url: "https://crm.example.com".to_string(),
                openapi_url: None,
                openapi_spec: None,
                operations: vec![],
                allow_raw_request: false,
                default_headers: BTreeMap::new(),
                auth: Some(AuthConfig::Bearer {
                    token: "secret-mcp-token".to_string(),
                }),
                timeout_secs: None,
            }),
            enabled: true,
        })
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = build_http_router(services);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    let transport = StreamableHttpClientTransport::from_uri(format!("http://{addr}/mcp"));
    let client = ().serve(transport).await.unwrap();

    let tools = client.list_all_tools().await.unwrap();
    let names: Vec<String> = tools.iter().map(|t| t.name.to_string()).collect();
    for expected in [
        "run_agent",
        "list_apps",
        "register_app",
        "delete_app",
        "discover_app_tools",
        "list_tools",
        "list_runs",
        "get_run",
    ] {
        assert!(
            names.iter().any(|n| n == expected),
            "missing MCP tool '{expected}' in {names:?}"
        );
    }

    // Call list_apps
    let apps_res = client
        .call_tool(CallToolRequestParams::new("list_apps"))
        .await
        .unwrap();
    assert_eq!(apps_res.is_error, Some(false));
    let apps_text = apps_res.content[0].as_text().unwrap().text.clone();
    assert!(apps_text.contains("\"slug\":\"crm\""));
    assert!(apps_text.contains(REDACTED_VALUE));
    assert!(!apps_text.contains("secret-mcp-token"));

    // Call run_agent
    let args = json!({
        "prompt": "hello mcp",
        "app_ids": ["crm"],
        "max_steps": 2,
        "system_prompt": "MCP extra instructions"
    })
    .as_object()
    .unwrap()
    .clone();
    let run_res = client
        .call_tool(CallToolRequestParams::new("run_agent").with_arguments(args))
        .await
        .unwrap();
    assert_eq!(run_res.is_error, Some(false));
    let run_text = run_res.content[0].as_text().unwrap().text.clone();
    let run_val: Value = serde_json::from_str(&run_text).unwrap();
    assert_eq!(run_val["final_response"], "Echo: hello mcp");
    assert_eq!(run_val["app_ids"], json!(["crm"]));
    {
        let st = mock.state.lock().await;
        assert_eq!(
            st.last_run_input
                .as_ref()
                .and_then(|i| i.system_prompt.as_deref()),
            Some("MCP extra instructions")
        );
    }

    client.cancel().await.unwrap();
    let _ = shutdown_tx.send(());
    server_task.await.unwrap();
}
