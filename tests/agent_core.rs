use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use chrono::Utc;
use futures::StreamExt;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use api_agent::agent::{AgentOrchestrator, OpenAiCompatClient};
use api_agent::config::AppConfig;
use api_agent::domain::{
    AgentEvent, AgentRun, AgentSession, AppProtocolConfig, AuthConfig, ChatMessage, ChatRole,
    CreateAppInput, DiscoveredTool, GrpcAppConfig, HttpAppConfig, ManagedApp, Protocol,
    REDACTED_VALUE, RunAgentInput, RunStatus, ToolCallSpec, ToolExecutionResult, ToolMetadata,
    UpdateAppInput,
};
use api_agent::error::{AppError, AppResult};
use api_agent::traits::{
    AgentService, LlmChatRequest, LlmChatResponse, LlmClient, LlmToolDef, Repository,
    ToolDispatcher,
};

// ---------------------------------------------------------------------------
// In-memory mock Repository
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MemoryState {
    apps: HashMap<String, ManagedApp>,
    tools: HashMap<String, Vec<DiscoveredTool>>,
    sessions: HashMap<String, AgentSession>,
    runs: HashMap<String, AgentRun>,
}

#[derive(Default, Clone)]
struct MockRepo {
    state: Arc<Mutex<MemoryState>>,
}

impl MockRepo {
    fn find_app_key(apps: &HashMap<String, ManagedApp>, id_or_slug: &str) -> Option<String> {
        if apps.contains_key(id_or_slug) {
            return Some(id_or_slug.to_string());
        }
        apps.iter()
            .find(|(_, a)| a.slug == id_or_slug)
            .map(|(k, _)| k.clone())
    }
}

#[async_trait]
impl Repository for MockRepo {
    async fn create_app(&self, app: &ManagedApp) -> AppResult<ManagedApp> {
        let mut st = self.state.lock().unwrap();
        if st.apps.values().any(|a| a.slug == app.slug) {
            return Err(AppError::Conflict(format!("duplicate slug '{}'", app.slug)));
        }
        st.apps.insert(app.id.clone(), app.clone());
        Ok(app.clone())
    }

    async fn get_app(&self, id_or_slug: &str) -> AppResult<Option<ManagedApp>> {
        let st = self.state.lock().unwrap();
        Ok(Self::find_app_key(&st.apps, id_or_slug).and_then(|k| st.apps.get(&k).cloned()))
    }

    async fn list_apps(
        &self,
        protocol: Option<Protocol>,
        enabled_only: bool,
    ) -> AppResult<Vec<ManagedApp>> {
        let st = self.state.lock().unwrap();
        let mut apps: Vec<ManagedApp> = st
            .apps
            .values()
            .filter(|a| protocol.is_none_or(|p| a.protocol == p))
            .filter(|a| !enabled_only || a.enabled)
            .cloned()
            .collect();
        apps.sort_by(|a, b| a.slug.cmp(&b.slug));
        Ok(apps)
    }

    async fn update_app(&self, app: &ManagedApp) -> AppResult<ManagedApp> {
        let mut st = self.state.lock().unwrap();
        if !st.apps.contains_key(&app.id) {
            return Err(AppError::NotFound(format!("app '{}' not found", app.id)));
        }
        st.apps.insert(app.id.clone(), app.clone());
        Ok(app.clone())
    }

    async fn delete_app(&self, id_or_slug: &str) -> AppResult<Option<String>> {
        let mut st = self.state.lock().unwrap();
        let Some(key) = Self::find_app_key(&st.apps, id_or_slug) else {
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
        let mut st = self.state.lock().unwrap();
        st.tools.insert(app_id.to_string(), tools.to_vec());
        Ok(tools.to_vec())
    }

    async fn list_app_tools(&self, app_id: &str) -> AppResult<Vec<DiscoveredTool>> {
        let st = self.state.lock().unwrap();
        Ok(st.tools.get(app_id).cloned().unwrap_or_default())
    }

    async fn list_all_tools(&self, protocol: Option<Protocol>) -> AppResult<Vec<DiscoveredTool>> {
        let st = self.state.lock().unwrap();
        Ok(st
            .tools
            .values()
            .flatten()
            .filter(|t| protocol.is_none_or(|p| t.protocol == p))
            .cloned()
            .collect())
    }

    async fn create_session(&self, session: &AgentSession) -> AppResult<AgentSession> {
        let mut st = self.state.lock().unwrap();
        st.sessions.insert(session.id.clone(), session.clone());
        Ok(session.clone())
    }

    async fn get_session(&self, id: &str) -> AppResult<Option<AgentSession>> {
        let st = self.state.lock().unwrap();
        Ok(st.sessions.get(id).cloned())
    }

    async fn list_sessions(&self, limit: Option<usize>) -> AppResult<Vec<AgentSession>> {
        let st = self.state.lock().unwrap();
        let mut items: Vec<AgentSession> = st.sessions.values().cloned().collect();
        items.sort_by_key(|b| std::cmp::Reverse(b.created_at));
        if let Some(n) = limit {
            items.truncate(n);
        }
        Ok(items)
    }

    async fn update_session(&self, session: &AgentSession) -> AppResult<AgentSession> {
        let mut st = self.state.lock().unwrap();
        st.sessions.insert(session.id.clone(), session.clone());
        Ok(session.clone())
    }

    async fn append_session_messages(
        &self,
        session_id: &str,
        messages: &[ChatMessage],
    ) -> AppResult<AgentSession> {
        let mut st = self.state.lock().unwrap();
        let session = st
            .sessions
            .get_mut(session_id)
            .ok_or_else(|| AppError::NotFound(format!("session '{session_id}' not found")))?;
        session.messages.extend_from_slice(messages);
        session.updated_at = Utc::now();
        Ok(session.clone())
    }

    async fn delete_session(&self, id: &str) -> AppResult<bool> {
        let mut st = self.state.lock().unwrap();
        Ok(st.sessions.remove(id).is_some())
    }

    async fn create_run(&self, run: &AgentRun) -> AppResult<AgentRun> {
        let mut st = self.state.lock().unwrap();
        st.runs.insert(run.id.clone(), run.clone());
        Ok(run.clone())
    }

    async fn update_run(&self, run: &AgentRun) -> AppResult<AgentRun> {
        let mut st = self.state.lock().unwrap();
        st.runs.insert(run.id.clone(), run.clone());
        Ok(run.clone())
    }

    async fn get_run(&self, id: &str) -> AppResult<Option<AgentRun>> {
        let st = self.state.lock().unwrap();
        Ok(st.runs.get(id).cloned())
    }

    async fn list_runs(
        &self,
        session_id: Option<&str>,
        limit: Option<usize>,
    ) -> AppResult<Vec<AgentRun>> {
        let st = self.state.lock().unwrap();
        let mut items: Vec<AgentRun> = st
            .runs
            .values()
            .filter(|r| session_id.is_none_or(|sid| r.session_id == sid))
            .cloned()
            .collect();
        items.sort_by_key(|b| std::cmp::Reverse(b.created_at));
        if let Some(n) = limit {
            items.truncate(n);
        }
        Ok(items)
    }
}

// ---------------------------------------------------------------------------
// Mock ToolDispatcher
// ---------------------------------------------------------------------------

type InvokeHandler =
    dyn Fn(&ManagedApp, &DiscoveredTool, Value) -> AppResult<ToolExecutionResult> + Send + Sync;
type DiscoverHandler = dyn Fn(&ManagedApp) -> AppResult<Vec<DiscoveredTool>> + Send + Sync;

struct MockDispatcher {
    discover_fn: Arc<DiscoverHandler>,
    invoke_fn: Arc<InvokeHandler>,
    invocations: Arc<Mutex<Vec<(String, String, Value)>>>,
}

impl MockDispatcher {
    fn new(
        discover_fn: impl Fn(&ManagedApp) -> AppResult<Vec<DiscoveredTool>> + Send + Sync + 'static,
        invoke_fn: impl Fn(&ManagedApp, &DiscoveredTool, Value) -> AppResult<ToolExecutionResult>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            discover_fn: Arc::new(discover_fn),
            invoke_fn: Arc::new(invoke_fn),
            invocations: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn invocations(&self) -> Vec<(String, String, Value)> {
        self.invocations.lock().unwrap().clone()
    }
}

#[async_trait]
impl ToolDispatcher for MockDispatcher {
    async fn discover_tools(&self, app: &ManagedApp) -> AppResult<Vec<DiscoveredTool>> {
        (self.discover_fn)(app)
    }

    async fn invoke(
        &self,
        app: &ManagedApp,
        tool: &DiscoveredTool,
        arguments: Value,
    ) -> AppResult<ToolExecutionResult> {
        self.invocations.lock().unwrap().push((
            app.slug.clone(),
            tool.name.clone(),
            arguments.clone(),
        ));
        (self.invoke_fn)(app, tool, arguments)
    }
}

// ---------------------------------------------------------------------------
// Scripted Mock LlmClient
// ---------------------------------------------------------------------------

#[derive(Default, Clone)]
struct MockLlm {
    responses: Arc<Mutex<VecDeque<AppResult<LlmChatResponse>>>>,
    requests: Arc<Mutex<Vec<LlmChatRequest>>>,
}

impl MockLlm {
    fn push_ok(&self, content: Option<&str>, tool_calls: Vec<ToolCallSpec>) {
        self.responses
            .lock()
            .unwrap()
            .push_back(Ok(LlmChatResponse {
                content: content.map(str::to_string),
                tool_calls,
                finish_reason: Some("stop".to_string()),
            }));
    }

    fn push_err(&self, err: AppError) {
        self.responses.lock().unwrap().push_back(Err(err));
    }

    fn requests(&self) -> Vec<LlmChatRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl LlmClient for MockLlm {
    async fn chat_completion(&self, req: LlmChatRequest) -> AppResult<LlmChatResponse> {
        self.requests.lock().unwrap().push(req);
        self.responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(AppError::Llm("mock LLM queue exhausted".to_string())))
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn make_http_app_input(slug: &str, secret_token: &str) -> CreateAppInput {
    let mut headers = BTreeMap::new();
    headers.insert(
        "Authorization".to_string(),
        format!("Bearer {secret_token}"),
    );
    headers.insert("X-Custom-Header".to_string(), "visible".to_string());
    CreateAppInput {
        slug: slug.to_string(),
        name: format!("App {slug}"),
        description: format!("HTTP app {slug}"),
        config: AppProtocolConfig::Http(HttpAppConfig {
            base_url: "https://example.test".to_string(),
            openapi_url: None,
            openapi_spec: None,
            operations: Vec::new(),
            allow_raw_request: false,
            default_headers: headers,
            auth: Some(AuthConfig::Bearer {
                token: secret_token.to_string(),
            }),
            timeout_secs: Some(30),
        }),
        enabled: true,
    }
}

fn make_grpc_app_input(slug: &str) -> CreateAppInput {
    CreateAppInput {
        slug: slug.to_string(),
        name: format!("App {slug}"),
        description: format!("gRPC app {slug}"),
        config: AppProtocolConfig::Grpc(GrpcAppConfig {
            endpoint: "http://127.0.0.1:50099".to_string(),
            use_tls: false,
            use_reflection: true,
            descriptor_set_base64: None,
            default_metadata: BTreeMap::new(),
            auth: None,
            timeout_secs: Some(30),
        }),
        enabled: true,
    }
}

fn sample_tool(app: &ManagedApp, name: &str, desc: &str) -> DiscoveredTool {
    let metadata = match app.protocol {
        Protocol::Http => ToolMetadata::Http {
            method: "POST".to_string(),
            path_template: format!("/{name}"),
            path_params: Vec::new(),
            query_params: Vec::new(),
            has_body: true,
            is_raw: false,
        },
        Protocol::Grpc => ToolMetadata::Grpc {
            service: "svc.Service".to_string(),
            method: name.to_string(),
            input_type: "Req".to_string(),
            output_type: "Resp".to_string(),
            is_server_streaming: false,
        },
        Protocol::Mcp => ToolMetadata::Mcp {
            tool_name: name.to_string(),
        },
    };
    DiscoveredTool {
        id: String::new(),
        app_id: app.id.clone(),
        app_slug: app.slug.clone(),
        name: name.to_string(),
        qualified_name: String::new(),
        description: desc.to_string(),
        protocol: app.protocol,
        input_schema: json!({
            "type": "object",
            "properties": {
                "name": { "type": "string" }
            }
        }),
        metadata,
        updated_at: Utc::now(),
    }
}

fn test_config() -> Arc<AppConfig> {
    let mut cfg = AppConfig::default();
    cfg.llm.model = "test-model".to_string();
    cfg.llm.max_steps = 5;
    Arc::new(cfg)
}

// ---------------------------------------------------------------------------
// OpenAiCompatClient tests (real local Axum mock server)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockServerState {
    captured_auth: Arc<Mutex<Vec<Option<String>>>>,
    captured_bodies: Arc<Mutex<Vec<Value>>>,
    next_response: Arc<Mutex<VecDeque<(StatusCode, String)>>>,
}

async fn mock_chat_handler(
    State(state): State<MockServerState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    state.captured_auth.lock().unwrap().push(auth);
    state.captured_bodies.lock().unwrap().push(body);

    let (status, payload) = state
        .next_response
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "no mock response queued"}).to_string(),
            )
        });
    (status, [("content-type", "application/json")], payload)
}

async fn start_mock_llm_server(state: MockServerState) -> String {
    let app = Router::new()
        .route("/v1/chat/completions", post(mock_chat_handler))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}/v1/")
}

#[tokio::test]
async fn openai_client_sends_tools_auth_and_parses_tool_calls() {
    let state = MockServerState::default();
    state.next_response.lock().unwrap().push_back((
        StatusCode::OK,
        json!({
            "choices": [{
                "finish_reason": "tool_calls",
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [
                        {
                            "id": "call_abc",
                            "type": "function",
                            "function": {
                                "name": "users__create_user",
                                "arguments": "{\"email\":\"alice@example.com\"}"
                            }
                        },
                        {
                            "id": "",
                            "type": "function",
                            "function": {
                                "name": "billing__create_account",
                                "arguments": { "plan": "pro" }
                            }
                        }
                    ]
                }
            }]
        })
        .to_string(),
    ));

    let base_url = start_mock_llm_server(state.clone()).await;
    let client = OpenAiCompatClient::new(
        base_url,
        Some("sk-secret-123".to_string()),
        "gpt-x",
        Some(0.2),
    );

    let req = LlmChatRequest {
        model: String::new(), // falls back to default_model
        messages: vec![ChatMessage {
            role: ChatRole::User,
            content: Some("create alice".to_string()),
            tool_calls: Vec::new(),
            tool_call_id: None,
            name: None,
        }],
        tools: vec![LlmToolDef {
            name: "users__create_user".to_string(),
            description: "Create a user".to_string(),
            parameters: json!({"type": "object", "properties": {"email": {"type": "string"}}}),
        }],
        temperature: None, // falls back to default_temperature
    };

    let resp = client.chat_completion(req).await.unwrap();
    assert_eq!(resp.content, None);
    assert_eq!(resp.finish_reason.as_deref(), Some("tool_calls"));
    assert_eq!(resp.tool_calls.len(), 2);
    assert_eq!(resp.tool_calls[0].id, "call_abc");
    assert_eq!(resp.tool_calls[0].name, "users__create_user");
    assert_eq!(
        resp.tool_calls[0].arguments,
        "{\"email\":\"alice@example.com\"}"
    );
    assert!(!resp.tool_calls[1].id.is_empty());
    assert_eq!(resp.tool_calls[1].name, "billing__create_account");
    let parsed: Value = serde_json::from_str(&resp.tool_calls[1].arguments).unwrap();
    assert_eq!(parsed, json!({"plan": "pro"}));

    // Verify wire request
    let auths = state.captured_auth.lock().unwrap();
    assert_eq!(auths[0].as_deref(), Some("Bearer sk-secret-123"));
    let bodies = state.captured_bodies.lock().unwrap();
    assert_eq!(bodies[0]["model"], "gpt-x");
    assert_eq!(bodies[0]["tool_choice"], "auto");
    assert_eq!(bodies[0]["tools"][0]["type"], "function");
    assert_eq!(
        bodies[0]["tools"][0]["function"]["name"],
        "users__create_user"
    );
    assert!((bodies[0]["temperature"].as_f64().unwrap() - 0.2).abs() < 1e-5);
}

#[tokio::test]
async fn openai_client_omits_auth_when_key_empty_and_maps_errors() {
    let state = MockServerState::default();
    state.next_response.lock().unwrap().push_back((
        StatusCode::OK,
        json!({
            "choices": [{
                "finish_reason": "stop",
                "message": {
                    "role": "assistant",
                    "content": "hello from local ollama"
                }
            }]
        })
        .to_string(),
    ));
    state
        .next_response
        .lock()
        .unwrap()
        .push_back((StatusCode::TOO_MANY_REQUESTS, "rate limited".to_string()));
    state
        .next_response
        .lock()
        .unwrap()
        .push_back((StatusCode::OK, "{not json".to_string()));
    state
        .next_response
        .lock()
        .unwrap()
        .push_back((StatusCode::OK, json!({"choices": []}).to_string()));

    let base_url = start_mock_llm_server(state.clone()).await;
    let client = OpenAiCompatClient::new(base_url, Some("   ".to_string()), "llama3", None);
    let simple_req = || LlmChatRequest {
        model: "llama3".to_string(),
        messages: vec![ChatMessage {
            role: ChatRole::User,
            content: Some("hi".to_string()),
            tool_calls: Vec::new(),
            tool_call_id: None,
            name: None,
        }],
        tools: Vec::new(),
        temperature: None,
    };

    let ok_resp = client.chat_completion(simple_req()).await.unwrap();
    assert_eq!(ok_resp.content.as_deref(), Some("hello from local ollama"));
    assert!(ok_resp.tool_calls.is_empty());

    {
        let auths = state.captured_auth.lock().unwrap();
        assert_eq!(auths[0], None);
        let bodies = state.captured_bodies.lock().unwrap();
        assert!(bodies[0].get("tools").is_none());
        assert!(bodies[0].get("tool_choice").is_none());
    }

    // HTTP 429 -> AppError::Llm
    let err = client.chat_completion(simple_req()).await.unwrap_err();
    assert!(
        matches!(err, AppError::Llm(msg) if msg.contains("429") && msg.contains("rate limited"))
    );

    // Malformed JSON -> AppError::Llm
    let err = client.chat_completion(simple_req()).await.unwrap_err();
    assert!(matches!(err, AppError::Llm(msg) if msg.contains("JSON")));

    // Empty choices -> AppError::Llm
    let err = client.chat_completion(simple_req()).await.unwrap_err();
    assert!(matches!(err, AppError::Llm(msg) if msg.contains("no choices")));
}

#[test]
fn openai_client_from_config_validates_fields() {
    let mut cfg = AppConfig::default();
    cfg.llm.base_url = "   ".to_string();
    assert!(matches!(
        OpenAiCompatClient::from_config(&cfg),
        Err(AppError::Llm(_))
    ));

    let mut cfg = AppConfig::default();
    cfg.llm.model = "".to_string();
    assert!(matches!(
        OpenAiCompatClient::from_config(&cfg),
        Err(AppError::Llm(_))
    ));

    let cfg = AppConfig::default();
    let client = OpenAiCompatClient::from_config(&cfg).unwrap();
    assert_eq!(client.timeout_secs(), 180);

    let mut custom_cfg = AppConfig::default();
    custom_cfg.llm.timeout_secs = 45;
    let custom_client = OpenAiCompatClient::from_config(&custom_cfg).unwrap();
    assert_eq!(custom_client.timeout_secs(), 45);
}

#[tokio::test]
async fn openai_client_from_config_enforces_timeout_secs() {
    let slow_router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            (
                StatusCode::OK,
                Json(json!({
                    "choices": [{
                        "finish_reason": "stop",
                        "message": { "role": "assistant", "content": "too late" }
                    }]
                })),
            )
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, slow_router).await.unwrap();
    });

    let mut cfg = AppConfig::default();
    cfg.llm.base_url = format!("http://{addr}/v1");
    cfg.llm.timeout_secs = 1;
    let client = OpenAiCompatClient::from_config(&cfg).unwrap();
    let err = client
        .chat_completion(LlmChatRequest {
            model: "test".to_string(),
            messages: vec![ChatMessage {
                role: ChatRole::User,
                content: Some("ping".to_string()),
                tool_calls: Vec::new(),
                tool_call_id: None,
                name: None,
            }],
            tools: Vec::new(),
            temperature: None,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(err, AppError::Llm(ref msg) if msg.contains("LLM request failed")),
        "expected timeout error, got {err:?}"
    );
}

// ---------------------------------------------------------------------------
// AgentOrchestrator tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn orchestrator_multi_step_across_two_apps_and_session_reuse() {
    let repo = MockRepo::default();
    let dispatcher = Arc::new(MockDispatcher::new(
        |app| match app.slug.as_str() {
            "users-api" => Ok(vec![sample_tool(app, "create_user", "Create user")]),
            "billing-svc" => Ok(vec![sample_tool(
                app,
                "create_account",
                "Create billing account",
            )]),
            _ => Ok(Vec::new()),
        },
        |app, tool, args| match (app.slug.as_str(), tool.name.as_str()) {
            ("users-api", "create_user") => Ok(ToolExecutionResult {
                output: json!({ "user_id": "u-42", "name": args["name"] }),
                is_error: false,
                error: None,
            }),
            ("billing-svc", "create_account") => Ok(ToolExecutionResult {
                output: json!({ "account_id": "acct-99", "user_id": args["user_id"] }),
                is_error: false,
                error: None,
            }),
            _ => Err(AppError::NotFound("unknown tool".to_string())),
        },
    ));
    let llm = MockLlm::default();
    // Turn 1: call users-api, then billing-svc, then reply
    llm.push_ok(
        None,
        vec![ToolCallSpec {
            id: "c1".to_string(),
            name: "users-api__create_user".to_string(),
            arguments: json!({"name": "Alice"}).to_string(),
        }],
    );
    llm.push_ok(
        None,
        vec![ToolCallSpec {
            id: "c2".to_string(),
            name: "billing-svc__create_account".to_string(),
            arguments: json!({"user_id": "u-42"}).to_string(),
        }],
    );
    llm.push_ok(
        Some("Created Alice (u-42) and billing account acct-99."),
        Vec::new(),
    );
    // Turn 2: reuse session
    llm.push_ok(Some("Her billing account ID is acct-99."), Vec::new());

    let orchestrator = AgentOrchestrator::new(
        Arc::new(repo.clone()),
        dispatcher.clone(),
        Arc::new(llm.clone()),
        test_config(),
    );

    orchestrator
        .register_app(make_http_app_input("users-api", "super-secret"))
        .await
        .unwrap();
    orchestrator
        .register_app(make_grpc_app_input("billing-svc"))
        .await
        .unwrap();

    let run1 = orchestrator
        .run_agent(RunAgentInput {
            prompt: "Onboard Alice".to_string(),
            session_id: None,
            app_ids: Vec::new(),
            max_steps: None,
            model: None,
            system_prompt: None,
        })
        .await
        .unwrap();

    assert_eq!(run1.status, RunStatus::Completed);
    assert_eq!(
        run1.final_response.as_deref(),
        Some("Created Alice (u-42) and billing account acct-99.")
    );
    assert_eq!(run1.tool_calls.len(), 2);
    assert_eq!(run1.tool_calls[0].app_slug, "users-api");
    assert_eq!(run1.tool_calls[0].protocol, Protocol::Http);
    assert!(run1.tool_calls[0].success);
    assert_eq!(run1.tool_calls[1].app_slug, "billing-svc");
    assert_eq!(run1.tool_calls[1].protocol, Protocol::Grpc);
    assert!(run1.tool_calls[1].success);

    let inv = dispatcher.invocations();
    assert_eq!(inv.len(), 2);
    assert_eq!(inv[0].0, "users-api");
    assert_eq!(inv[1].0, "billing-svc");

    // Verify system prompt mentions both apps & protocols
    let reqs = llm.requests();
    let sys_msg = reqs[0].messages[0].content.as_deref().unwrap();
    assert!(sys_msg.contains("users-api"));
    assert!(sys_msg.contains("http"));
    assert!(sys_msg.contains("billing-svc"));
    assert!(sys_msg.contains("grpc"));

    // Turn 2 reusing session
    let run2 = orchestrator
        .run_agent(RunAgentInput {
            prompt: "What was her billing account ID?".to_string(),
            session_id: Some(run1.session_id.clone()),
            app_ids: Vec::new(),
            max_steps: None,
            model: None,
            system_prompt: None,
        })
        .await
        .unwrap();
    assert_eq!(run2.session_id, run1.session_id);
    assert_eq!(run2.status, RunStatus::Completed);

    let reqs = llm.requests();
    let turn2_msgs = &reqs.last().unwrap().messages;
    assert!(
        turn2_msgs
            .iter()
            .any(|m| m.content.as_deref() == Some("Onboard Alice"))
    );
    assert!(
        turn2_msgs
            .iter()
            .any(|m| m.content.as_deref()
                == Some("Created Alice (u-42) and billing account acct-99."))
    );

    let session = orchestrator.get_session(&run1.session_id).await.unwrap();
    assert!(session.messages.len() >= 6);
}

#[tokio::test]
async fn orchestrator_recovers_from_tool_errors_and_invalid_json_and_truncates() {
    let repo = MockRepo::default();
    let medium_payload = "m".repeat(40_000);
    let medium_clone = medium_payload.clone();
    let big_payload = format!("{}😀", "x".repeat(70_000));
    let big_clone = big_payload.clone();

    let dispatcher = Arc::new(MockDispatcher::new(
        |app| {
            Ok(vec![
                sample_tool(app, "fail_tool", "Always fails"),
                sample_tool(app, "medium_tool", "Returns 40KB payload"),
                sample_tool(app, "big_tool", "Returns huge payload"),
            ])
        },
        move |_app, tool, _args| match tool.name.as_str() {
            "fail_tool" => Err(AppError::Connector("upstream 503".to_string())),
            "medium_tool" => Ok(ToolExecutionResult {
                output: Value::String(medium_clone.clone()),
                is_error: false,
                error: None,
            }),
            "big_tool" => Ok(ToolExecutionResult {
                output: Value::String(big_clone.clone()),
                is_error: false,
                error: None,
            }),
            _ => unreachable!(),
        },
    ));

    let llm = MockLlm::default();
    llm.push_ok(
        None,
        vec![
            ToolCallSpec {
                id: "err1".to_string(),
                name: "ops__fail_tool".to_string(),
                arguments: "{bad json".to_string(),
            },
            ToolCallSpec {
                id: "err2".to_string(),
                name: "ops__fail_tool".to_string(),
                arguments: "{}".to_string(),
            },
            ToolCallSpec {
                id: "med1".to_string(),
                name: "ops__medium_tool".to_string(),
                arguments: "{}".to_string(),
            },
            ToolCallSpec {
                id: "big1".to_string(),
                name: "ops__big_tool".to_string(),
                arguments: "{}".to_string(),
            },
            ToolCallSpec {
                id: "unk1".to_string(),
                name: "ops__missing".to_string(),
                arguments: "{}".to_string(),
            },
        ],
    );
    llm.push_ok(Some("Recovered cleanly from errors."), Vec::new());

    let orchestrator = AgentOrchestrator::new(
        Arc::new(repo),
        dispatcher,
        Arc::new(llm.clone()),
        test_config(),
    );
    orchestrator
        .register_app(make_http_app_input("ops", "tok"))
        .await
        .unwrap();

    let run = orchestrator
        .run_agent(RunAgentInput {
            prompt: "Run checks".to_string(),
            session_id: None,
            app_ids: Vec::new(),
            max_steps: None,
            model: None,
            system_prompt: None,
        })
        .await
        .unwrap();

    assert_eq!(run.status, RunStatus::Completed);
    assert_eq!(run.tool_calls.len(), 5);
    assert!(!run.tool_calls[0].success); // invalid JSON
    assert!(
        run.tool_calls[0]
            .error
            .as_deref()
            .unwrap()
            .contains("invalid JSON")
    );
    assert!(!run.tool_calls[1].success); // connector error
    assert!(run.tool_calls[1].error.as_deref().unwrap().contains("503"));
    assert!(run.tool_calls[2].success); // 40KB payload succeeded
    assert!(run.tool_calls[3].success); // huge payload succeeded
    assert!(!run.tool_calls[4].success); // unknown tool

    // Check truncation in second LLM request (64 KiB cap preserves 40KB, truncates 70KB)
    let req2 = &llm.requests()[1];
    let med_tool_msg = req2
        .messages
        .iter()
        .find(|m| m.tool_call_id.as_deref() == Some("med1"))
        .unwrap();
    assert_eq!(
        med_tool_msg.content.as_deref(),
        Some(medium_payload.as_str())
    );

    let big_tool_msg = req2
        .messages
        .iter()
        .find(|m| m.tool_call_id.as_deref() == Some("big1"))
        .unwrap();
    let content = big_tool_msg.content.as_deref().unwrap();
    assert!(content.contains("[TRUNCATED:"));
    assert!(content.len() < big_payload.len());
}

#[tokio::test]
async fn orchestrator_max_steps_exhaustion_marks_run_failed() {
    let repo = MockRepo::default();
    let dispatcher = Arc::new(MockDispatcher::new(
        |app| Ok(vec![sample_tool(app, "ping", "Ping")]),
        |_app, _tool, _args| {
            Ok(ToolExecutionResult {
                output: json!({"ok": true}),
                is_error: false,
                error: None,
            })
        },
    ));
    let llm = MockLlm::default();
    for i in 0..3 {
        llm.push_ok(
            None,
            vec![ToolCallSpec {
                id: format!("loop_{i}"),
                name: "svc__ping".to_string(),
                arguments: "{}".to_string(),
            }],
        );
    }

    let orchestrator =
        AgentOrchestrator::new(Arc::new(repo), dispatcher, Arc::new(llm), test_config());
    orchestrator
        .register_app(make_http_app_input("svc", "tok"))
        .await
        .unwrap();

    let run = orchestrator
        .run_agent(RunAgentInput {
            prompt: "Keep pinging".to_string(),
            session_id: None,
            app_ids: Vec::new(),
            max_steps: Some(2),
            model: None,
            system_prompt: None,
        })
        .await
        .unwrap();

    assert_eq!(run.status, RunStatus::Failed);
    assert!(
        run.error
            .as_deref()
            .unwrap()
            .contains("maximum step limit (2)")
    );
    assert_eq!(run.tool_calls.len(), 2);

    let persisted = orchestrator.get_run(&run.id).await.unwrap();
    assert_eq!(persisted.status, RunStatus::Failed);
}

#[tokio::test]
async fn orchestrator_llm_error_marks_run_failed_and_emits_event() {
    let repo = MockRepo::default();
    let dispatcher = Arc::new(MockDispatcher::new(
        |_| Ok(Vec::new()),
        |_, _, _| unreachable!(),
    ));
    let llm = MockLlm::default();
    llm.push_err(AppError::Llm("upstream timeout".to_string()));

    let orchestrator = AgentOrchestrator::new(
        Arc::new(repo),
        dispatcher,
        Arc::new(llm.clone()),
        test_config(),
    );

    let err = orchestrator
        .run_agent(RunAgentInput {
            prompt: "Fail now".to_string(),
            session_id: None,
            app_ids: Vec::new(),
            max_steps: None,
            model: None,
            system_prompt: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(err, AppError::Llm(msg) if msg.contains("timeout")));

    let runs = orchestrator.list_runs(None, None).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, RunStatus::Failed);
    assert!(runs[0].error.as_deref().unwrap().contains("timeout"));

    // Same via stream_agent
    llm.push_err(AppError::Llm("stream boom".to_string()));
    let mut stream = orchestrator
        .stream_agent(RunAgentInput {
            prompt: "Stream fail".to_string(),
            session_id: None,
            app_ids: Vec::new(),
            max_steps: None,
            model: None,
            system_prompt: None,
        })
        .await
        .unwrap();

    let events: Vec<AgentEvent> = stream.by_ref().map(|r| r.unwrap()).collect().await;
    assert_eq!(events.first().unwrap().event_type(), "run_started");
    assert_eq!(events.last().unwrap().event_type(), "failed");
}

#[tokio::test]
async fn orchestrator_redacts_secrets_validates_slug_and_handles_collisions() {
    let repo = MockRepo::default();
    let fail_first_discovery = Arc::new(Mutex::new(true));
    let flag_clone = fail_first_discovery.clone();
    let dispatcher = Arc::new(MockDispatcher::new(
        move |app| {
            let mut fail = flag_clone.lock().unwrap();
            if *fail {
                *fail = false;
                return Err(AppError::Connector("app unreachable".to_string()));
            }
            let long_a = format!("very_long_tool_name_{}", "a".repeat(60));
            let long_b = format!("very_long_tool_name_{}", "a".repeat(60));
            Ok(vec![
                sample_tool(app, "get/user.v1", "Sanitize test"),
                sample_tool(app, &long_a, "Long 1"),
                sample_tool(app, &long_b, "Long 2"),
            ])
        },
        |_, _, _| unreachable!(),
    ));
    let llm = MockLlm::default();
    let orchestrator = AgentOrchestrator::new(
        Arc::new(repo.clone()),
        dispatcher,
        Arc::new(llm),
        test_config(),
    );

    // Invalid slugs rejected
    assert!(matches!(
        orchestrator
            .register_app(make_http_app_input("Bad Slug!", "secret"))
            .await,
        Err(AppError::BadRequest(_))
    ));
    assert!(matches!(
        orchestrator
            .register_app(make_http_app_input("", "secret"))
            .await,
        Err(AppError::BadRequest(_))
    ));

    // Initial discovery failure is non-fatal, secrets redacted
    let created = orchestrator
        .register_app(make_http_app_input("my-app_1", "top-secret-token"))
        .await
        .unwrap();
    let assert_redacted = |app: &ManagedApp| match &app.config {
        AppProtocolConfig::Http(cfg) => {
            assert_eq!(
                cfg.auth,
                Some(AuthConfig::Bearer {
                    token: REDACTED_VALUE.to_string()
                })
            );
            assert_eq!(
                cfg.default_headers.get("Authorization").map(String::as_str),
                Some(REDACTED_VALUE)
            );
            assert_eq!(
                cfg.default_headers
                    .get("X-Custom-Header")
                    .map(String::as_str),
                Some("visible")
            );
        }
        _ => panic!("expected http config"),
    };
    assert_redacted(&created);
    assert_redacted(&orchestrator.get_app("my-app_1").await.unwrap());
    let listed = orchestrator.list_apps(None, false).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_redacted(&listed[0]);

    // Update also returns redacted
    let updated = orchestrator
        .update_app(
            "my-app_1",
            UpdateAppInput {
                name: Some("Updated Name".to_string()),
                ..UpdateAppInput::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.name, "Updated Name");
    assert_redacted(&updated);

    // Raw repo still holds unredacted token for connectors
    let raw = repo.get_app("my-app_1").await.unwrap().unwrap();
    match raw.config {
        AppProtocolConfig::Http(cfg) => assert_eq!(
            cfg.auth,
            Some(AuthConfig::Bearer {
                token: "top-secret-token".to_string()
            })
        ),
        _ => panic!("expected http config"),
    }

    // Duplicate slug -> Conflict
    assert!(matches!(
        orchestrator
            .register_app(make_http_app_input("my-app_1", "other"))
            .await,
        Err(AppError::Conflict(_))
    ));

    // Tool discovery sanitization + 64 char cap + collision avoidance
    let tools = orchestrator.discover_app_tools("my-app_1").await.unwrap();
    assert_eq!(tools.len(), 3);
    assert_eq!(tools[0].qualified_name, "my-app_1__get_user_v1");
    assert!(tools[1].qualified_name.len() <= 64);
    assert!(tools[2].qualified_name.len() <= 64);
    assert_ne!(tools[1].qualified_name, tools[2].qualified_name);
    for t in &tools {
        assert!(
            t.qualified_name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        );
    }
}

#[tokio::test]
async fn orchestrator_stream_agent_emits_live_event_sequence() {
    let repo = MockRepo::default();
    let dispatcher = Arc::new(MockDispatcher::new(
        |app| Ok(vec![sample_tool(app, "echo", "Echo tool")]),
        |_app, _tool, args| {
            Ok(ToolExecutionResult {
                output: json!({ "echoed": args }),
                is_error: false,
                error: None,
            })
        },
    ));
    let llm = MockLlm::default();
    llm.push_ok(
        None,
        vec![ToolCallSpec {
            id: "call_1".to_string(),
            name: "echo-app__echo".to_string(),
            arguments: json!({"name": "ping"}).to_string(),
        }],
    );
    llm.push_ok(Some("Done echoing."), Vec::new());

    let orchestrator =
        AgentOrchestrator::new(Arc::new(repo), dispatcher, Arc::new(llm), test_config());
    orchestrator
        .register_app(make_http_app_input("echo-app", "tok"))
        .await
        .unwrap();

    let stream = orchestrator
        .stream_agent(RunAgentInput {
            prompt: "Echo ping".to_string(),
            session_id: None,
            app_ids: vec!["echo-app".to_string()],
            max_steps: None,
            model: None,
            system_prompt: None,
        })
        .await
        .unwrap();

    let events: Vec<AgentEvent> = stream.map(|r| r.unwrap()).collect().await;
    let kinds: Vec<&str> = events.iter().map(AgentEvent::event_type).collect();
    assert_eq!(
        kinds,
        vec![
            "run_started",
            "thinking",
            "tool_call_started",
            "tool_call_completed",
            "thinking",
            "completed",
        ]
    );

    let run_id = events[0].run_id();
    let session_id = events[0].session_id();
    for ev in &events {
        assert_eq!(ev.run_id(), run_id);
        assert_eq!(ev.session_id(), session_id);
    }

    // Empty prompt / missing session validation
    assert!(matches!(
        orchestrator
            .run_agent(RunAgentInput {
                prompt: "   ".to_string(),
                session_id: None,
                app_ids: Vec::new(),
                max_steps: None,
                model: None,
                system_prompt: None,
            })
            .await,
        Err(AppError::BadRequest(_))
    ));
    assert!(matches!(
        orchestrator
            .run_agent(RunAgentInput {
                prompt: "hello".to_string(),
                session_id: Some("does-not-exist".to_string()),
                app_ids: Vec::new(),
                max_steps: None,
                model: None,
                system_prompt: None,
            })
            .await,
        Err(AppError::NotFound(_))
    ));
}

#[tokio::test]
async fn orchestrator_appends_system_prompt_without_polluting_user_message_or_title() {
    let repo = MockRepo::default();
    let dispatcher = Arc::new(MockDispatcher::new(
        |_| Ok(Vec::new()),
        |_, _, _| unreachable!(),
    ));
    let llm = MockLlm::default();
    llm.push_ok(Some("Dashboard created."), Vec::new());

    let orchestrator = AgentOrchestrator::new(
        Arc::new(repo),
        dispatcher,
        Arc::new(llm.clone()),
        test_config(),
    );

    let run = orchestrator
        .run_agent(RunAgentInput {
            prompt: "Build a sales dashboard".to_string(),
            session_id: None,
            app_ids: Vec::new(),
            max_steps: None,
            model: None,
            system_prompt: Some(
                "  Always query SurrealDB namespace solidflow first.  ".to_string(),
            ),
        })
        .await
        .unwrap();

    assert_eq!(run.status, RunStatus::Completed);
    assert_eq!(run.prompt, "Build a sales dashboard");

    let reqs = llm.requests();
    assert_eq!(reqs.len(), 1);
    let sys_msg = &reqs[0].messages[0];
    assert_eq!(sys_msg.role, ChatRole::System);
    let sys_content = sys_msg.content.as_deref().unwrap();
    assert!(sys_content.contains("autonomous API management agent"));
    assert!(sys_content.contains("Always query SurrealDB namespace solidflow first."));
    assert!(!sys_content.ends_with(' '));

    let user_msg = &reqs[0].messages[1];
    assert_eq!(user_msg.role, ChatRole::User);
    assert_eq!(user_msg.content.as_deref(), Some("Build a sales dashboard"));

    let session = orchestrator.get_session(&run.session_id).await.unwrap();
    assert_eq!(session.title.as_deref(), Some("Build a sales dashboard"));
    assert!(session.messages.iter().all(|m| {
        !m.content
            .as_deref()
            .unwrap_or("")
            .contains("Always query SurrealDB namespace solidflow first.")
    }));
}

struct SlowMockDispatcher {
    delay: std::time::Duration,
}

#[async_trait]
impl ToolDispatcher for SlowMockDispatcher {
    async fn discover_tools(&self, app: &ManagedApp) -> AppResult<Vec<DiscoveredTool>> {
        Ok(vec![sample_tool(app, "deep_research", "Long research RPC")])
    }

    async fn invoke(
        &self,
        _app: &ManagedApp,
        _tool: &DiscoveredTool,
        args: Value,
    ) -> AppResult<ToolExecutionResult> {
        tokio::time::sleep(self.delay).await;
        Ok(ToolExecutionResult {
            output: json!({ "done": true, "args": args }),
            is_error: false,
            error: None,
        })
    }
}

#[tokio::test]
async fn orchestrator_emits_tool_call_progress_events_during_slow_tool_calls() {
    let repo = MockRepo::default();
    let dispatcher = Arc::new(SlowMockDispatcher {
        delay: std::time::Duration::from_millis(120),
    });
    let llm = MockLlm::default();
    llm.push_ok(
        None,
        vec![ToolCallSpec {
            id: "slow_call_1".to_string(),
            name: "ai-agent__deep_research".to_string(),
            arguments: json!({"topic": "energy"}).to_string(),
        }],
    );
    llm.push_ok(Some("Research complete."), Vec::new());

    let orchestrator =
        AgentOrchestrator::new(Arc::new(repo), dispatcher, Arc::new(llm), test_config())
            .with_tool_progress_interval(std::time::Duration::from_millis(30));

    orchestrator
        .register_app(make_grpc_app_input("ai-agent"))
        .await
        .unwrap();

    let stream = orchestrator
        .stream_agent(RunAgentInput {
            prompt: "Research energy".to_string(),
            session_id: None,
            app_ids: vec!["ai-agent".to_string()],
            max_steps: None,
            model: None,
            system_prompt: None,
        })
        .await
        .unwrap();

    let events: Vec<AgentEvent> = stream.map(|r| r.unwrap()).collect().await;
    let progress_events: Vec<&AgentEvent> = events
        .iter()
        .filter(|e| e.event_type() == "tool_call_progress")
        .collect();
    assert!(
        !progress_events.is_empty(),
        "expected at least one tool_call_progress event, got: {events:?}"
    );

    let first_progress = progress_events[0];
    let serialized = serde_json::to_value(first_progress).unwrap();
    assert_eq!(serialized["event"], "tool_call_progress");
    assert_eq!(serialized["call_id"], "slow_call_1");
    assert_eq!(serialized["app_slug"], "ai-agent");
    assert_eq!(serialized["tool_name"], "deep_research");
    assert!(serialized["elapsed_ms"].as_u64().unwrap() > 0);
    assert!(
        serialized["message"]
            .as_str()
            .unwrap()
            .contains("Running ai-agent/deep_research")
    );
    let roundtrip: AgentEvent = serde_json::from_value(serialized).unwrap();
    assert_eq!(&roundtrip, first_progress);

    let started_pos = events
        .iter()
        .position(|e| e.event_type() == "tool_call_started")
        .unwrap();
    let progress_pos = events
        .iter()
        .position(|e| e.event_type() == "tool_call_progress")
        .unwrap();
    let completed_pos = events
        .iter()
        .position(|e| e.event_type() == "tool_call_completed")
        .unwrap();
    assert!(started_pos < progress_pos && progress_pos < completed_pos);
    assert_eq!(events.last().unwrap().event_type(), "completed");
}

#[tokio::test]
async fn orchestrator_continues_and_persists_run_when_stream_consumer_disconnects() {
    let repo = MockRepo::default();
    let dispatcher = Arc::new(SlowMockDispatcher {
        delay: std::time::Duration::from_millis(80),
    });
    let llm = MockLlm::default();
    llm.push_ok(
        None,
        vec![ToolCallSpec {
            id: "disconnect_call_1".to_string(),
            name: "ai-agent__deep_research".to_string(),
            arguments: json!({"topic": "resilience"}).to_string(),
        }],
    );
    llm.push_ok(Some("Finished after client disconnected."), Vec::new());

    let orchestrator =
        AgentOrchestrator::new(Arc::new(repo), dispatcher, Arc::new(llm), test_config())
            .with_tool_progress_interval(std::time::Duration::from_millis(25));

    orchestrator
        .register_app(make_grpc_app_input("ai-agent"))
        .await
        .unwrap();

    let mut stream = orchestrator
        .stream_agent(RunAgentInput {
            prompt: "Run slow job".to_string(),
            session_id: None,
            app_ids: vec!["ai-agent".to_string()],
            max_steps: None,
            model: None,
            system_prompt: None,
        })
        .await
        .unwrap();

    // Read the first event to get run_id & session_id, then drop the stream mid-run.
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.event_type(), "run_started");
    let run_id = first.run_id().to_string();
    let session_id = first.session_id().to_string();
    drop(stream);

    // Poll until background task completes and persists.
    let mut final_run = None;
    for _ in 0..40 {
        let run = orchestrator.get_run(&run_id).await.unwrap();
        if run.status != RunStatus::Running {
            final_run = Some(run);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let persisted_run = final_run.expect("run did not finish after stream disconnect");
    assert_eq!(persisted_run.status, RunStatus::Completed);
    assert_eq!(
        persisted_run.final_response.as_deref(),
        Some("Finished after client disconnected.")
    );
    assert_eq!(persisted_run.tool_calls.len(), 1);
    assert!(persisted_run.tool_calls[0].success);

    let persisted_session = orchestrator.get_session(&session_id).await.unwrap();
    assert!(
        persisted_session
            .messages
            .iter()
            .any(|m| m.content.as_deref() == Some("Finished after client disconnected."))
    );
}
