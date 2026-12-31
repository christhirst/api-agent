//! Agent orchestration loop and core service implementation.

pub mod llm;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::config::AppConfig;
use crate::domain::{
    AgentEvent, AgentRun, AgentSession, ChatMessage, ChatRole, CreateAppInput, DiscoveredTool,
    ManagedApp, Protocol, RunAgentInput, RunStatus, ToolCallRecord, ToolExecutionResult,
    UpdateAppInput,
};
use crate::error::{AppError, AppResult};
use crate::traits::{
    AgentEventStream, AgentService, LlmChatRequest, LlmClient, LlmToolDef, Repository,
    ToolDispatcher,
};

pub use llm::OpenAiCompatClient;

const MAX_QUALIFIED_TOOL_NAME_LEN: usize = 64;
const MAX_TOOL_OUTPUT_BYTES: usize = 64 * 1024;
const MAX_SESSION_TITLE_CHARS: usize = 64;
const EVENT_CHANNEL_CAPACITY: usize = 64;
const DEFAULT_TOOL_PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

/// Core agent orchestrator decoupled from concrete DB, connector, and LLM implementations.
#[derive(Clone)]
pub struct AgentOrchestrator {
    repo: Arc<dyn Repository>,
    dispatcher: Arc<dyn ToolDispatcher>,
    llm: Arc<dyn LlmClient>,
    config: Arc<AppConfig>,
    tool_progress_interval: Duration,
}

impl AgentOrchestrator {
    pub fn new(
        repo: Arc<dyn Repository>,
        dispatcher: Arc<dyn ToolDispatcher>,
        llm: Arc<dyn LlmClient>,
        config: Arc<AppConfig>,
    ) -> Self {
        Self {
            repo,
            dispatcher,
            llm,
            config,
            tool_progress_interval: DEFAULT_TOOL_PROGRESS_INTERVAL,
        }
    }

    /// Overrides the interval between `AgentEvent::ToolCallProgress` heartbeats emitted
    /// while a tool invocation is in flight.
    pub fn with_tool_progress_interval(mut self, interval: Duration) -> Self {
        self.tool_progress_interval = interval;
        self
    }

    async fn fetch_app_unredacted(&self, id_or_slug: &str) -> AppResult<ManagedApp> {
        self.repo
            .get_app(id_or_slug)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("app '{id_or_slug}' not found")))
    }

    async fn discover_and_save_tools(&self, app: &ManagedApp) -> AppResult<Vec<DiscoveredTool>> {
        let mut discovered = self.dispatcher.discover_tools(app).await?;
        let now = Utc::now();
        let mut used_names = HashSet::new();

        for tool in &mut discovered {
            tool.app_id = app.id.clone();
            tool.app_slug = app.slug.clone();
            tool.protocol = app.protocol;
            tool.qualified_name =
                make_unique_qualified_name(&app.slug, &tool.name, &mut used_names);
            tool.updated_at = now;
            if tool.id.trim().is_empty() {
                tool.id = Uuid::new_v4().to_string();
            }
        }

        self.repo.replace_app_tools(&app.id, &discovered).await
    }

    async fn prepare_run(&self, input: RunAgentInput) -> AppResult<PreparedRun> {
        if input.prompt.trim().is_empty() {
            return Err(AppError::BadRequest("prompt must not be empty".to_string()));
        }

        let now = Utc::now();
        let session = match input.session_id.as_deref().filter(|s| !s.trim().is_empty()) {
            Some(sid) => self
                .repo
                .get_session(sid)
                .await?
                .ok_or_else(|| AppError::NotFound(format!("session '{sid}' not found")))?,
            None => {
                let new_session = AgentSession {
                    id: Uuid::new_v4().to_string(),
                    title: derive_session_title(&input.prompt),
                    app_ids: input.app_ids.clone(),
                    messages: Vec::new(),
                    created_at: now,
                    updated_at: now,
                };
                self.repo.create_session(&new_session).await?
            }
        };

        let all_enabled_apps = self.repo.list_apps(None, true).await?;
        let selected_apps: Vec<ManagedApp> = if input.app_ids.is_empty() {
            all_enabled_apps
        } else {
            all_enabled_apps
                .into_iter()
                .filter(|app| {
                    input
                        .app_ids
                        .iter()
                        .any(|filter| filter == &app.id || filter == &app.slug)
                })
                .collect()
        };

        let mut tool_map: HashMap<String, (DiscoveredTool, ManagedApp)> = HashMap::new();
        let mut llm_tools: Vec<LlmToolDef> = Vec::new();
        let mut used_qualified_names: HashSet<String> = HashSet::new();
        let mut app_tool_counts: Vec<(ManagedApp, usize)> = Vec::with_capacity(selected_apps.len());

        for app in selected_apps {
            let tools = self.repo.list_app_tools(&app.id).await?;
            let count = tools.len();
            for tool in tools {
                let exposed_name = if !tool.qualified_name.is_empty()
                    && tool.qualified_name.len() <= MAX_QUALIFIED_TOOL_NAME_LEN
                    && is_valid_tool_name(&tool.qualified_name)
                    && used_qualified_names.insert(tool.qualified_name.clone())
                {
                    tool.qualified_name.clone()
                } else {
                    make_unique_qualified_name(&app.slug, &tool.name, &mut used_qualified_names)
                };

                llm_tools.push(LlmToolDef {
                    name: exposed_name.clone(),
                    description: build_tool_description(&app, &tool),
                    parameters: ensure_object_schema(tool.input_schema.clone()),
                });
                tool_map.insert(exposed_name, (tool, app.clone()));
            }
            app_tool_counts.push((app, count));
        }

        let system_prompt = build_system_prompt(&app_tool_counts, input.system_prompt.as_deref());
        let mut messages = Vec::with_capacity(session.messages.len() + 2);
        messages.push(ChatMessage {
            role: ChatRole::System,
            content: Some(system_prompt),
            tool_calls: Vec::new(),
            tool_call_id: None,
            name: None,
        });
        for msg in &session.messages {
            if msg.role != ChatRole::System {
                messages.push(msg.clone());
            }
        }

        let user_message = ChatMessage {
            role: ChatRole::User,
            content: Some(input.prompt.clone()),
            tool_calls: Vec::new(),
            tool_call_id: None,
            name: None,
        };
        messages.push(user_message.clone());

        let selected_app_ids: Vec<String> = app_tool_counts
            .iter()
            .map(|(app, _)| app.id.clone())
            .collect();

        let initial_run = AgentRun {
            id: Uuid::new_v4().to_string(),
            session_id: session.id.clone(),
            prompt: input.prompt,
            app_ids: selected_app_ids,
            status: RunStatus::Running,
            final_response: None,
            tool_calls: Vec::new(),
            error: None,
            created_at: now,
            completed_at: None,
        };
        let run = self.repo.create_run(&initial_run).await?;

        let max_steps = input.max_steps.unwrap_or(self.config.llm.max_steps).max(1);
        let model = input
            .model
            .filter(|m| !m.trim().is_empty())
            .unwrap_or_else(|| self.config.llm.model.clone());

        Ok(PreparedRun {
            run,
            session_id: session.id,
            messages,
            new_messages: vec![user_message],
            llm_tools,
            tool_map,
            max_steps,
            model,
        })
    }

    async fn execute_prepared_run(
        &self,
        mut prepared: PreparedRun,
        tx: Option<mpsc::Sender<AppResult<AgentEvent>>>,
    ) -> AppResult<AgentRun> {
        let run_id = prepared.run.id.clone();
        let session_id = prepared.session_id.clone();

        emit_event(
            &tx,
            AgentEvent::RunStarted {
                run_id: run_id.clone(),
                session_id: session_id.clone(),
                timestamp: prepared.run.created_at,
            },
        )
        .await;

        for step in 1..=prepared.max_steps {
            emit_event(
                &tx,
                AgentEvent::Thinking {
                    run_id: run_id.clone(),
                    session_id: session_id.clone(),
                    step: step as u32,
                    message: None,
                    timestamp: Utc::now(),
                },
            )
            .await;

            let llm_req = LlmChatRequest {
                model: prepared.model.clone(),
                messages: prepared.messages.clone(),
                tools: prepared.llm_tools.clone(),
                temperature: self.config.llm.temperature,
            };

            let llm_resp = match self.llm.chat_completion(llm_req).await {
                Ok(resp) => resp,
                Err(err) => {
                    let err_msg = err.to_string();
                    prepared.run.status = RunStatus::Failed;
                    prepared.run.error = Some(err_msg.clone());
                    prepared.run.completed_at = Some(Utc::now());
                    if let Err(db_err) = self.repo.update_run(&prepared.run).await {
                        tracing::warn!(run_id = %run_id, error = %db_err, "failed to persist failed run");
                    }
                    emit_event(
                        &tx,
                        AgentEvent::Failed {
                            run_id,
                            session_id,
                            error: err_msg,
                            timestamp: Utc::now(),
                        },
                    )
                    .await;
                    return Err(err);
                }
            };

            if llm_resp.tool_calls.is_empty() {
                let final_response = llm_resp.content.unwrap_or_default();
                let assistant_msg = ChatMessage {
                    role: ChatRole::Assistant,
                    content: Some(final_response.clone()),
                    tool_calls: Vec::new(),
                    tool_call_id: None,
                    name: None,
                };
                prepared.messages.push(assistant_msg.clone());
                prepared.new_messages.push(assistant_msg);

                let completed_at = Utc::now();
                prepared.run.status = RunStatus::Completed;
                prepared.run.final_response = Some(final_response.clone());
                prepared.run.completed_at = Some(completed_at);

                let saved_run = self.repo.update_run(&prepared.run).await?;
                self.repo
                    .append_session_messages(&session_id, &prepared.new_messages)
                    .await?;

                emit_event(
                    &tx,
                    AgentEvent::Completed {
                        run_id,
                        session_id,
                        final_response,
                        timestamp: completed_at,
                    },
                )
                .await;

                return Ok(saved_run);
            }

            let assistant_msg = ChatMessage {
                role: ChatRole::Assistant,
                content: llm_resp.content,
                tool_calls: llm_resp.tool_calls.clone(),
                tool_call_id: None,
                name: None,
            };
            prepared.messages.push(assistant_msg.clone());
            prepared.new_messages.push(assistant_msg);

            for tc in llm_resp.tool_calls {
                let parsed_args = parse_tool_arguments(&tc.arguments);
                let display_args = match &parsed_args {
                    Ok(v) => v.clone(),
                    Err(_) => Value::String(tc.arguments.clone()),
                };

                let target = prepared.tool_map.get(&tc.name);
                let (app_id, app_slug, tool_name, protocol) = match target {
                    Some((tool, app)) => (
                        app.id.clone(),
                        app.slug.clone(),
                        tool.name.clone(),
                        tool.protocol,
                    ),
                    None => (
                        String::new(),
                        String::new(),
                        tc.name.clone(),
                        Protocol::Http,
                    ),
                };

                emit_event(
                    &tx,
                    AgentEvent::ToolCallStarted {
                        run_id: run_id.clone(),
                        session_id: session_id.clone(),
                        call_id: tc.id.clone(),
                        app_id: app_id.clone(),
                        app_slug: app_slug.clone(),
                        tool_name: tool_name.clone(),
                        protocol,
                        arguments: display_args.clone(),
                        timestamp: Utc::now(),
                    },
                )
                .await;

                let start = Instant::now();
                let (output, error, success, llm_content) = match (parsed_args, target) {
                    (Err(parse_err), _) => {
                        let msg =
                            format!("invalid JSON arguments for tool '{}': {parse_err}", tc.name);
                        let content = json!({ "error": msg }).to_string();
                        (None, Some(msg), false, content)
                    }
                    (Ok(_), None) => {
                        let msg = format!("unknown tool '{}'", tc.name);
                        let content = json!({ "error": msg }).to_string();
                        (None, Some(msg), false, content)
                    }
                    (Ok(args), Some((tool, app))) => {
                        match self
                            .invoke_with_progress(
                                app,
                                tool,
                                args,
                                &tx,
                                &run_id,
                                &session_id,
                                &tc.id,
                                start,
                            )
                            .await
                        {
                            Ok(res) if !res.is_error => {
                                let raw_text = format_value(&res.output);
                                let content = truncate_utf8(&raw_text, MAX_TOOL_OUTPUT_BYTES);
                                (Some(res.output), None, true, content)
                            }
                            Ok(res) => {
                                let msg = res
                                    .error
                                    .clone()
                                    .unwrap_or_else(|| format_value(&res.output));
                                let raw_text =
                                    json!({ "error": msg, "output": res.output }).to_string();
                                let content = truncate_utf8(&raw_text, MAX_TOOL_OUTPUT_BYTES);
                                (Some(res.output), Some(msg), false, content)
                            }
                            Err(err) => {
                                let msg = err.to_string();
                                let raw_text = json!({ "error": msg }).to_string();
                                let content = truncate_utf8(&raw_text, MAX_TOOL_OUTPUT_BYTES);
                                (None, Some(msg), false, content)
                            }
                        }
                    }
                };

                let duration_ms = start.elapsed().as_millis() as u64;
                let record_ts = Utc::now();

                let record = ToolCallRecord {
                    call_id: tc.id.clone(),
                    app_id: app_id.clone(),
                    app_slug: app_slug.clone(),
                    tool_name: tool_name.clone(),
                    protocol,
                    arguments: display_args,
                    output: output.clone(),
                    error: error.clone(),
                    success,
                    duration_ms,
                    timestamp: record_ts,
                };
                prepared.run.tool_calls.push(record);
                if let Err(db_err) = self.repo.update_run(&prepared.run).await {
                    tracing::warn!(run_id = %run_id, error = %db_err, "failed to persist intermediate tool call");
                }

                let tool_msg = ChatMessage {
                    role: ChatRole::Tool,
                    content: Some(llm_content),
                    tool_calls: Vec::new(),
                    tool_call_id: Some(tc.id.clone()),
                    name: Some(tc.name.clone()),
                };
                prepared.messages.push(tool_msg.clone());
                prepared.new_messages.push(tool_msg);

                emit_event(
                    &tx,
                    AgentEvent::ToolCallCompleted {
                        run_id: run_id.clone(),
                        session_id: session_id.clone(),
                        call_id: tc.id,
                        app_id,
                        app_slug,
                        tool_name,
                        protocol,
                        output,
                        error,
                        success,
                        duration_ms,
                        timestamp: record_ts,
                    },
                )
                .await;
            }
        }

        let err_msg = format!(
            "agent reached maximum step limit ({}) without completing",
            prepared.max_steps
        );
        let failed_at = Utc::now();
        prepared.run.status = RunStatus::Failed;
        prepared.run.error = Some(err_msg.clone());
        prepared.run.completed_at = Some(failed_at);
        if let Err(db_err) = self.repo.update_run(&prepared.run).await {
            tracing::warn!(run_id = %run_id, error = %db_err, "failed to persist max-steps failed run");
        }

        emit_event(
            &tx,
            AgentEvent::Failed {
                run_id,
                session_id,
                error: err_msg,
                timestamp: failed_at,
            },
        )
        .await;

        Ok(prepared.run)
    }

    #[allow(clippy::too_many_arguments)]
    async fn invoke_with_progress(
        &self,
        app: &ManagedApp,
        tool: &DiscoveredTool,
        args: Value,
        tx: &Option<mpsc::Sender<AppResult<AgentEvent>>>,
        run_id: &str,
        session_id: &str,
        call_id: &str,
        start: Instant,
    ) -> AppResult<ToolExecutionResult> {
        // Skip heartbeat overhead when there is no active stream listener.
        if tx.as_ref().is_none_or(mpsc::Sender::is_closed) {
            return self.dispatcher.invoke(app, tool, args).await;
        }

        let invoke_fut = self.dispatcher.invoke(app, tool, args);
        tokio::pin!(invoke_fut);

        let interval_dur = self.tool_progress_interval.max(Duration::from_millis(1));
        let mut ticker = tokio::time::interval(interval_dur);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate first tick so progress events start after one interval.
        ticker.tick().await;

        loop {
            tokio::select! {
                res = &mut invoke_fut => return res,
                _ = ticker.tick() => {
                    let Some(sender) = tx else {
                        return invoke_fut.await;
                    };
                    if sender.is_closed() {
                        return invoke_fut.await;
                    }
                    let elapsed = start.elapsed();
                    let elapsed_ms = elapsed.as_millis() as u64;
                    let secs = elapsed.as_secs();
                    let event = AgentEvent::ToolCallProgress {
                        run_id: run_id.to_string(),
                        session_id: session_id.to_string(),
                        call_id: call_id.to_string(),
                        app_id: app.id.clone(),
                        app_slug: app.slug.clone(),
                        tool_name: tool.name.clone(),
                        elapsed_ms,
                        message: format!(
                            "Running {}/{} ({secs}s elapsed)...",
                            app.slug, tool.name
                        ),
                        timestamp: Utc::now(),
                    };
                    match sender.try_send(Ok(event)) {
                        Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => {}
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            return invoke_fut.await;
                        }
                    }
                }
            }
        }
    }
}

struct PreparedRun {
    run: AgentRun,
    session_id: String,
    messages: Vec<ChatMessage>,
    new_messages: Vec<ChatMessage>,
    llm_tools: Vec<LlmToolDef>,
    tool_map: HashMap<String, (DiscoveredTool, ManagedApp)>,
    max_steps: usize,
    model: String,
}

#[async_trait]
impl AgentService for AgentOrchestrator {
    async fn run_agent(&self, input: RunAgentInput) -> AppResult<AgentRun> {
        let prepared = self.prepare_run(input).await?;
        self.execute_prepared_run(prepared, None).await
    }

    async fn stream_agent(&self, input: RunAgentInput) -> AppResult<AgentEventStream> {
        let prepared = self.prepare_run(input).await?;
        let orchestrator = self.clone();
        let (tx, rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);

        tokio::spawn(async move {
            if let Err(err) = orchestrator.execute_prepared_run(prepared, Some(tx)).await {
                tracing::debug!(error = %err, "streaming agent run terminated with error");
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    async fn register_app(&self, input: CreateAppInput) -> AppResult<ManagedApp> {
        validate_slug(&input.slug)?;
        let name = input.name.trim();
        if name.is_empty() {
            return Err(AppError::BadRequest(
                "app name must not be empty".to_string(),
            ));
        }

        if self.repo.get_app(&input.slug).await?.is_some() {
            return Err(AppError::Conflict(format!(
                "app with slug '{}' already exists",
                input.slug
            )));
        }

        let now = Utc::now();
        let app = ManagedApp {
            id: Uuid::new_v4().to_string(),
            slug: input.slug,
            name: name.to_string(),
            description: input.description,
            protocol: input.config.protocol(),
            config: input.config,
            enabled: input.enabled,
            created_at: now,
            updated_at: now,
        };

        let saved = self.repo.create_app(&app).await?;
        if let Err(err) = self.discover_and_save_tools(&saved).await {
            tracing::warn!(
                app_id = %saved.id,
                app_slug = %saved.slug,
                error = %err,
                "initial tool discovery failed during app registration"
            );
        }

        Ok(saved.redacted())
    }

    async fn get_app(&self, id_or_slug: &str) -> AppResult<ManagedApp> {
        Ok(self.fetch_app_unredacted(id_or_slug).await?.redacted())
    }

    async fn list_apps(
        &self,
        protocol: Option<Protocol>,
        enabled_only: bool,
    ) -> AppResult<Vec<ManagedApp>> {
        let apps = self.repo.list_apps(protocol, enabled_only).await?;
        Ok(apps.into_iter().map(|a| a.redacted()).collect())
    }

    async fn update_app(&self, id_or_slug: &str, input: UpdateAppInput) -> AppResult<ManagedApp> {
        let mut app = self.fetch_app_unredacted(id_or_slug).await?;
        validate_slug(&app.slug)?;

        if let Some(name) = input.name {
            let trimmed = name.trim();
            if trimmed.is_empty() {
                return Err(AppError::BadRequest(
                    "app name must not be empty".to_string(),
                ));
            }
            app.name = trimmed.to_string();
        }
        if let Some(description) = input.description {
            app.description = description;
        }
        if let Some(config) = input.config {
            app.protocol = config.protocol();
            app.config = config;
        }
        if let Some(enabled) = input.enabled {
            app.enabled = enabled;
        }
        app.updated_at = Utc::now();

        let updated = self.repo.update_app(&app).await?;
        Ok(updated.redacted())
    }

    async fn delete_app(&self, id_or_slug: &str) -> AppResult<String> {
        self.repo
            .delete_app(id_or_slug)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("app '{id_or_slug}' not found")))
    }

    async fn discover_app_tools(&self, id_or_slug: &str) -> AppResult<Vec<DiscoveredTool>> {
        let app = self.fetch_app_unredacted(id_or_slug).await?;
        self.discover_and_save_tools(&app).await
    }

    async fn list_tools(&self, protocol: Option<Protocol>) -> AppResult<Vec<DiscoveredTool>> {
        self.repo.list_all_tools(protocol).await
    }

    async fn list_app_tools(&self, id_or_slug: &str) -> AppResult<Vec<DiscoveredTool>> {
        let app = self.fetch_app_unredacted(id_or_slug).await?;
        self.repo.list_app_tools(&app.id).await
    }

    async fn get_run(&self, id: &str) -> AppResult<AgentRun> {
        self.repo
            .get_run(id)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("run '{id}' not found")))
    }

    async fn list_runs(
        &self,
        session_id: Option<&str>,
        limit: Option<usize>,
    ) -> AppResult<Vec<AgentRun>> {
        self.repo.list_runs(session_id, limit).await
    }

    async fn get_session(&self, id: &str) -> AppResult<AgentSession> {
        self.repo
            .get_session(id)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("session '{id}' not found")))
    }

    async fn list_sessions(&self, limit: Option<usize>) -> AppResult<Vec<AgentSession>> {
        self.repo.list_sessions(limit).await
    }

    async fn delete_session(&self, id: &str) -> AppResult<bool> {
        self.repo.delete_session(id).await
    }
}

async fn emit_event(tx: &Option<mpsc::Sender<AppResult<AgentEvent>>>, event: AgentEvent) {
    if let Some(sender) = tx
        && !sender.is_closed()
    {
        let _ = sender.send(Ok(event)).await;
    }
}

fn validate_slug(slug: &str) -> AppResult<()> {
    if slug.is_empty()
        || !slug
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
    {
        return Err(AppError::BadRequest(format!(
            "invalid app slug '{slug}': must be non-empty and match [a-z0-9_-]+"
        )));
    }
    Ok(())
}

fn sanitize_name_component(raw: &str) -> String {
    let sanitized: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() {
        "tool".to_string()
    } else {
        sanitized
    }
}

fn is_valid_tool_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn make_unique_qualified_name(
    app_slug: &str,
    tool_name: &str,
    used: &mut HashSet<String>,
) -> String {
    let safe_slug = sanitize_name_component(app_slug);
    let safe_tool = sanitize_name_component(tool_name);
    let mut base = format!("{safe_slug}__{safe_tool}");
    if base.len() > MAX_QUALIFIED_TOOL_NAME_LEN {
        base.truncate(MAX_QUALIFIED_TOOL_NAME_LEN);
    }

    if used.insert(base.clone()) {
        return base;
    }

    let mut counter: usize = 2;
    loop {
        let suffix = format!("_{counter}");
        let prefix_len = MAX_QUALIFIED_TOOL_NAME_LEN.saturating_sub(suffix.len());
        let prefix = if base.len() > prefix_len {
            &base[..prefix_len]
        } else {
            &base
        };
        let candidate = format!("{prefix}{suffix}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        counter += 1;
    }
}

fn ensure_object_schema(schema: Value) -> Value {
    match schema {
        Value::Object(map) if map.contains_key("type") => Value::Object(map),
        Value::Object(mut map) => {
            map.insert("type".to_string(), Value::String("object".to_string()));
            map.entry("properties".to_string())
                .or_insert_with(|| json!({}));
            Value::Object(map)
        }
        _ => json!({ "type": "object", "properties": {} }),
    }
}

fn build_tool_description(app: &ManagedApp, tool: &DiscoveredTool) -> String {
    if tool.description.trim().is_empty() {
        format!("[{} / {}] {}", app.slug, tool.protocol.as_str(), tool.name)
    } else {
        format!(
            "[{} / {}] {}",
            app.slug,
            tool.protocol.as_str(),
            tool.description.trim()
        )
    }
}

fn build_system_prompt(apps: &[(ManagedApp, usize)], extra_system_prompt: Option<&str>) -> String {
    let mut prompt = String::from(
        "You are an autonomous API management agent. You accomplish user requests by calling tools exposed by registered managed applications across HTTP, gRPC, and MCP protocols.\n\
         Use the provided tools accurately, inspect any errors returned by tools, and recover when possible. Only report actions as completed after confirming tool outputs.",
    );

    if apps.is_empty() {
        prompt.push_str("\n\nNo managed applications are currently enabled for this request.");
    } else {
        prompt.push_str("\n\nAvailable managed applications:");
        for (app, tool_count) in apps {
            prompt.push_str(&format!(
                "\n- {} (slug: {}, protocol: {}, tools: {})",
                app.name,
                app.slug,
                app.protocol.as_str(),
                tool_count
            ));
            if !app.description.trim().is_empty() {
                prompt.push_str(&format!(": {}", app.description.trim()));
            }
        }
    }

    if let Some(extra) = extra_system_prompt.map(str::trim).filter(|s| !s.is_empty()) {
        prompt.push_str("\n\n");
        prompt.push_str(extra);
    }

    prompt
}

fn derive_session_title(prompt: &str) -> Option<String> {
    let line = prompt.lines().map(str::trim).find(|l| !l.is_empty())?;
    let title: String = line.chars().take(MAX_SESSION_TITLE_CHARS).collect();
    if line.chars().count() > MAX_SESSION_TITLE_CHARS {
        Some(format!("{title}..."))
    } else {
        Some(title)
    }
}

fn parse_tool_arguments(raw: &str) -> Result<Value, serde_json::Error> {
    if raw.trim().is_empty() {
        Ok(json!({}))
    } else {
        serde_json::from_str(raw)
    }
}

fn format_value(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let omitted = s.len() - end;
    format!(
        "{}\n...[TRUNCATED: omitted {omitted} bytes of {} total bytes]",
        &s[..end],
        s.len()
    )
}
