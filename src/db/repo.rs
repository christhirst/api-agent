use std::path::Path;
use std::str::FromStr;

use async_trait::async_trait;
use chrono::Utc;
use serde::{Serialize, de::DeserializeOwned};
use surrealdb::Surreal;
use surrealdb::engine::any::{self, Any};
use surrealdb::opt::auth::Root;
use surrealdb::types::{Datetime, RecordId, SurrealValue};

use crate::config::AppConfig;
use crate::db::schema::{
    TABLE_AGENT_RUN, TABLE_AGENT_SESSION, TABLE_DISCOVERED_TOOL, TABLE_MANAGED_APP, init_schema,
};
use crate::domain::{
    AgentRun, AgentSession, AppProtocolConfig, ChatMessage, DiscoveredTool, ManagedApp, Protocol,
    RunStatus, ToolCallRecord, ToolMetadata,
};
use crate::error::{AppError, AppResult};
use crate::traits::Repository;

#[derive(Clone)]
pub struct SurrealRepository {
    db: Surreal<Any>,
}

impl SurrealRepository {
    /// Connects using `AppConfig` (`surreal.effective_surreal_url()`, namespace, database, auth).
    pub async fn connect(config: &AppConfig) -> AppResult<Self> {
        let url = config.surreal.effective_surreal_url();
        Self::connect_url(
            &url,
            &config.surreal.namespace,
            &config.surreal.database,
            config.surreal.username.as_deref(),
            config.surreal.password.as_deref(),
        )
        .await
    }

    /// Connects to a SurrealDB endpoint (`ws://`, `wss://`, `http://`, `https://`,
    /// `surrealkv://<path>`, or `mem://`), signs in with root credentials when provided,
    /// selects the namespace and database, and runs idempotent schema initialization.
    pub async fn connect_url(
        url: &str,
        ns: &str,
        db: &str,
        user: Option<&str>,
        pass: Option<&str>,
    ) -> AppResult<Self> {
        ensure_surrealkv_parent_dir(url)?;

        let client = any::connect(url)
            .await
            .map_err(|e| map_db_err("connect", e))?;

        match (user.filter(|s| !s.is_empty()), pass) {
            (Some(username), Some(password)) => {
                client
                    .signin(Root {
                        username: username.to_string(),
                        password: password.to_string(),
                    })
                    .await
                    .map_err(|e| map_db_err("signin", e))?;
            }
            (Some(_), None) => {
                return Err(AppError::Database(
                    "surrealdb username provided without password".to_string(),
                ));
            }
            (None, _) => {}
        }

        client
            .use_ns(ns)
            .use_db(db)
            .await
            .map_err(|e| map_db_err("use_ns/use_db", e))?;

        init_schema(&client).await?;

        Ok(Self { db: client })
    }

    /// Returns a reference to the underlying SurrealDB client handle.
    pub fn client(&self) -> &Surreal<Any> {
        &self.db
    }

    /// Gracefully shuts down the underlying SurrealDB engine and waits for its
    /// router task to exit (required before reopening an embedded `surrealkv://`
    /// directory in the same process).
    pub async fn shutdown(&self) -> AppResult<()> {
        self.db
            .shutdown()
            .await
            .map_err(|e| map_db_err("shutdown", e))
    }
}

fn ensure_surrealkv_parent_dir(url: &str) -> AppResult<()> {
    let Some(rest) = url.strip_prefix("surrealkv://") else {
        return Ok(());
    };
    let raw_path = rest.split_once('?').map_or(rest, |(p, _)| p);
    if raw_path.is_empty() {
        return Ok(());
    }
    let path = Path::new(raw_path);
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| {
            AppError::Database(format!(
                "failed to create surrealkv parent directory '{}': {e}",
                parent.display()
            ))
        })?;
    }
    Ok(())
}

fn map_db_err(context: &str, err: surrealdb::Error) -> AppError {
    if err.is_already_exists() || is_unique_violation(&err) {
        AppError::Conflict(format!("{context}: {err}"))
    } else {
        AppError::Database(format!("{context}: {err}"))
    }
}

fn is_unique_violation(err: &surrealdb::Error) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("already contains") || msg.contains("already exists") || msg.contains("unique")
}

fn to_json<T: Serialize>(value: &T, label: &str) -> AppResult<String> {
    serde_json::to_string(value)
        .map_err(|e| AppError::Database(format!("failed to serialize {label}: {e}")))
}

fn from_json<T: DeserializeOwned>(raw: &str, label: &str) -> AppResult<T> {
    serde_json::from_str(raw)
        .map_err(|e| AppError::Database(format!("failed to deserialize {label}: {e}")))
}

fn parse_run_status(raw: &str) -> AppResult<RunStatus> {
    match raw {
        "running" => Ok(RunStatus::Running),
        "completed" => Ok(RunStatus::Completed),
        "failed" => Ok(RunStatus::Failed),
        other => Err(AppError::Database(format!("invalid run status '{other}'"))),
    }
}

fn require_non_empty(value: &str, field: &str) -> AppResult<()> {
    if value.trim().is_empty() {
        return Err(AppError::BadRequest(format!("{field} must not be empty")));
    }
    Ok(())
}

fn app_record_id(id: &str) -> RecordId {
    RecordId::new(TABLE_MANAGED_APP, id)
}

fn tool_record_id(id: &str) -> RecordId {
    RecordId::new(TABLE_DISCOVERED_TOOL, id)
}

fn session_record_id(id: &str) -> RecordId {
    RecordId::new(TABLE_AGENT_SESSION, id)
}

fn run_record_id(id: &str) -> RecordId {
    RecordId::new(TABLE_AGENT_RUN, id)
}

#[derive(Debug, Clone, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct AppRow {
    app_id: String,
    slug: String,
    name: String,
    description: String,
    protocol: String,
    config_json: String,
    enabled: bool,
    created_at: Datetime,
    updated_at: Datetime,
}

impl AppRow {
    fn from_domain(app: &ManagedApp) -> AppResult<Self> {
        let config_json = to_json(&app.config, "app config")?;
        Ok(Self {
            app_id: app.id.clone(),
            slug: app.slug.clone(),
            name: app.name.clone(),
            description: app.description.clone(),
            protocol: app.protocol.as_str().to_string(),
            config_json,
            enabled: app.enabled,
            created_at: Datetime::from(app.created_at),
            updated_at: Datetime::from(app.updated_at),
        })
    }

    fn into_domain(self) -> AppResult<ManagedApp> {
        let protocol = Protocol::from_str(&self.protocol)
            .map_err(|e| AppError::Database(format!("invalid app protocol: {e}")))?;
        let config: AppProtocolConfig = from_json(&self.config_json, "app config")?;
        Ok(ManagedApp {
            id: self.app_id,
            slug: self.slug,
            name: self.name,
            description: self.description,
            protocol,
            config,
            enabled: self.enabled,
            created_at: self.created_at.into_inner(),
            updated_at: self.updated_at.into_inner(),
        })
    }
}

#[derive(Debug, Clone, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct ToolRow {
    tool_id: String,
    app_id: String,
    app_slug: String,
    name: String,
    qualified_name: String,
    description: String,
    protocol: String,
    input_schema_json: String,
    metadata_json: String,
    updated_at: Datetime,
}

impl ToolRow {
    fn from_domain(app_id: &str, tool: &DiscoveredTool) -> AppResult<Self> {
        Ok(Self {
            tool_id: tool.id.clone(),
            app_id: app_id.to_string(),
            app_slug: tool.app_slug.clone(),
            name: tool.name.clone(),
            qualified_name: tool.qualified_name.clone(),
            description: tool.description.clone(),
            protocol: tool.protocol.as_str().to_string(),
            input_schema_json: to_json(&tool.input_schema, "tool input_schema")?,
            metadata_json: to_json(&tool.metadata, "tool metadata")?,
            updated_at: Datetime::from(tool.updated_at),
        })
    }

    fn into_domain(self) -> AppResult<DiscoveredTool> {
        let protocol = Protocol::from_str(&self.protocol)
            .map_err(|e| AppError::Database(format!("invalid tool protocol: {e}")))?;
        let input_schema: serde_json::Value =
            from_json(&self.input_schema_json, "tool input_schema")?;
        let metadata: ToolMetadata = from_json(&self.metadata_json, "tool metadata")?;
        Ok(DiscoveredTool {
            id: self.tool_id,
            app_id: self.app_id,
            app_slug: self.app_slug,
            name: self.name,
            qualified_name: self.qualified_name,
            description: self.description,
            protocol,
            input_schema,
            metadata,
            updated_at: self.updated_at.into_inner(),
        })
    }
}

#[derive(Debug, Clone, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct SessionRow {
    session_id: String,
    title: Option<String>,
    app_ids: Vec<String>,
    messages_json: String,
    created_at: Datetime,
    updated_at: Datetime,
}

impl SessionRow {
    fn from_domain(session: &AgentSession) -> AppResult<Self> {
        Ok(Self {
            session_id: session.id.clone(),
            title: session.title.clone(),
            app_ids: session.app_ids.clone(),
            messages_json: to_json(&session.messages, "session messages")?,
            created_at: Datetime::from(session.created_at),
            updated_at: Datetime::from(session.updated_at),
        })
    }

    fn into_domain(self) -> AppResult<AgentSession> {
        let messages: Vec<ChatMessage> = from_json(&self.messages_json, "session messages")?;
        Ok(AgentSession {
            id: self.session_id,
            title: self.title,
            app_ids: self.app_ids,
            messages,
            created_at: self.created_at.into_inner(),
            updated_at: self.updated_at.into_inner(),
        })
    }
}

#[derive(Debug, Clone, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct RunRow {
    run_id: String,
    session_id: String,
    prompt: String,
    app_ids: Vec<String>,
    status: String,
    final_response: Option<String>,
    tool_calls_json: String,
    error: Option<String>,
    created_at: Datetime,
    completed_at: Option<Datetime>,
}

impl RunRow {
    fn from_domain(run: &AgentRun) -> AppResult<Self> {
        Ok(Self {
            run_id: run.id.clone(),
            session_id: run.session_id.clone(),
            prompt: run.prompt.clone(),
            app_ids: run.app_ids.clone(),
            status: run.status.as_str().to_string(),
            final_response: run.final_response.clone(),
            tool_calls_json: to_json(&run.tool_calls, "run tool_calls")?,
            error: run.error.clone(),
            created_at: Datetime::from(run.created_at),
            completed_at: run.completed_at.map(Datetime::from),
        })
    }

    fn into_domain(self) -> AppResult<AgentRun> {
        let status = parse_run_status(&self.status)?;
        let tool_calls: Vec<ToolCallRecord> = from_json(&self.tool_calls_json, "run tool_calls")?;
        Ok(AgentRun {
            id: self.run_id,
            session_id: self.session_id,
            prompt: self.prompt,
            app_ids: self.app_ids,
            status,
            final_response: self.final_response,
            tool_calls,
            error: self.error,
            created_at: self.created_at.into_inner(),
            completed_at: self.completed_at.map(Datetime::into_inner),
        })
    }
}

#[async_trait]
impl Repository for SurrealRepository {
    async fn create_app(&self, app: &ManagedApp) -> AppResult<ManagedApp> {
        require_non_empty(&app.id, "app.id")?;
        require_non_empty(&app.slug, "app.slug")?;

        let row = AppRow::from_domain(app)?;
        let rid = app_record_id(&app.id);
        let created: Option<AppRow> = self
            .db
            .create(rid)
            .content(row)
            .await
            .map_err(|e| map_db_err("create_app", e))?;

        match created {
            Some(saved) => saved.into_domain(),
            None => Err(AppError::Database(format!(
                "create_app returned no record for '{}'",
                app.id
            ))),
        }
    }

    async fn get_app(&self, id_or_slug: &str) -> AppResult<Option<ManagedApp>> {
        if id_or_slug.trim().is_empty() {
            return Ok(None);
        }

        let by_id: Option<AppRow> = self
            .db
            .select(app_record_id(id_or_slug))
            .await
            .map_err(|e| map_db_err("get_app by id", e))?;
        if let Some(row) = by_id {
            return row.into_domain().map(Some);
        }

        let mut response = self
            .db
            .query("SELECT * FROM managed_app WHERE slug = $slug LIMIT 1")
            .bind(("slug", id_or_slug.to_string()))
            .await
            .map_err(|e| map_db_err("get_app by slug", e))?
            .check()
            .map_err(|e| map_db_err("get_app by slug check", e))?;

        let rows: Vec<AppRow> = response
            .take(0)
            .map_err(|e| map_db_err("get_app by slug take", e))?;
        rows.into_iter().next().map(AppRow::into_domain).transpose()
    }

    async fn list_apps(
        &self,
        protocol: Option<Protocol>,
        enabled_only: bool,
    ) -> AppResult<Vec<ManagedApp>> {
        let mut clauses = Vec::new();
        if protocol.is_some() {
            clauses.push("protocol = $protocol");
        }
        if enabled_only {
            clauses.push("enabled = true");
        }

        let mut sql = String::from("SELECT * FROM managed_app");
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY created_at ASC, slug ASC");

        let mut query = self.db.query(sql);
        if let Some(proto) = protocol {
            query = query.bind(("protocol", proto.as_str().to_string()));
        }

        let mut response = query
            .await
            .map_err(|e| map_db_err("list_apps", e))?
            .check()
            .map_err(|e| map_db_err("list_apps check", e))?;

        let rows: Vec<AppRow> = response
            .take(0)
            .map_err(|e| map_db_err("list_apps take", e))?;
        rows.into_iter().map(AppRow::into_domain).collect()
    }

    async fn update_app(&self, app: &ManagedApp) -> AppResult<ManagedApp> {
        require_non_empty(&app.id, "app.id")?;
        require_non_empty(&app.slug, "app.slug")?;

        let row = AppRow::from_domain(app)?;
        let rid = app_record_id(&app.id);
        let updated: Option<AppRow> = self
            .db
            .update(rid)
            .content(row)
            .await
            .map_err(|e| map_db_err("update_app", e))?;

        match updated {
            Some(saved) => saved.into_domain(),
            None => Err(AppError::NotFound(format!("app '{}'", app.id))),
        }
    }

    async fn delete_app(&self, id_or_slug: &str) -> AppResult<Option<String>> {
        let Some(existing) = self.get_app(id_or_slug).await? else {
            return Ok(None);
        };

        let rid = app_record_id(&existing.id);
        self.db
            .query(
                "BEGIN TRANSACTION; \
                 DELETE discovered_tool WHERE app_id = $app_id; \
                 DELETE $rid; \
                 COMMIT TRANSACTION;",
            )
            .bind(("app_id", existing.id.clone()))
            .bind(("rid", rid))
            .await
            .map_err(|e| map_db_err("delete_app", e))?
            .check()
            .map_err(|e| map_db_err("delete_app check", e))?;

        Ok(Some(existing.id))
    }

    async fn replace_app_tools(
        &self,
        app_id: &str,
        tools: &[DiscoveredTool],
    ) -> AppResult<Vec<DiscoveredTool>> {
        require_non_empty(app_id, "app_id")?;

        let mut rows = Vec::with_capacity(tools.len());
        let mut expected = Vec::with_capacity(tools.len());
        for tool in tools {
            require_non_empty(&tool.id, "tool.id")?;
            let row = ToolRow::from_domain(app_id, tool)?;
            let mut normalized = tool.clone();
            normalized.app_id = app_id.to_string();
            rows.push((tool_record_id(&tool.id), row));
            expected.push(normalized);
        }

        let mut sql =
            String::from("BEGIN TRANSACTION; DELETE discovered_tool WHERE app_id = $app_id;");
        for idx in 0..rows.len() {
            sql.push_str(&format!(" CREATE $rid_{idx} CONTENT $row_{idx};"));
        }
        sql.push_str(" COMMIT TRANSACTION;");

        let mut query = self.db.query(sql).bind(("app_id", app_id.to_string()));
        for (idx, (rid, row)) in rows.into_iter().enumerate() {
            query = query
                .bind((format!("rid_{idx}"), rid))
                .bind((format!("row_{idx}"), row));
        }

        query
            .await
            .map_err(|e| map_db_err("replace_app_tools", e))?
            .check()
            .map_err(|e| map_db_err("replace_app_tools check", e))?;

        Ok(expected)
    }

    async fn list_app_tools(&self, app_id: &str) -> AppResult<Vec<DiscoveredTool>> {
        let mut response = self
            .db
            .query(
                "SELECT * FROM discovered_tool WHERE app_id = $app_id ORDER BY qualified_name ASC",
            )
            .bind(("app_id", app_id.to_string()))
            .await
            .map_err(|e| map_db_err("list_app_tools", e))?
            .check()
            .map_err(|e| map_db_err("list_app_tools check", e))?;

        let rows: Vec<ToolRow> = response
            .take(0)
            .map_err(|e| map_db_err("list_app_tools take", e))?;
        rows.into_iter().map(ToolRow::into_domain).collect()
    }

    async fn list_all_tools(&self, protocol: Option<Protocol>) -> AppResult<Vec<DiscoveredTool>> {
        let sql = if protocol.is_some() {
            "SELECT * FROM discovered_tool WHERE protocol = $protocol ORDER BY qualified_name ASC"
        } else {
            "SELECT * FROM discovered_tool ORDER BY qualified_name ASC"
        };

        let mut query = self.db.query(sql);
        if let Some(proto) = protocol {
            query = query.bind(("protocol", proto.as_str().to_string()));
        }

        let mut response = query
            .await
            .map_err(|e| map_db_err("list_all_tools", e))?
            .check()
            .map_err(|e| map_db_err("list_all_tools check", e))?;

        let rows: Vec<ToolRow> = response
            .take(0)
            .map_err(|e| map_db_err("list_all_tools take", e))?;
        rows.into_iter().map(ToolRow::into_domain).collect()
    }

    async fn create_session(&self, session: &AgentSession) -> AppResult<AgentSession> {
        require_non_empty(&session.id, "session.id")?;

        let row = SessionRow::from_domain(session)?;
        let rid = session_record_id(&session.id);
        let created: Option<SessionRow> = self
            .db
            .create(rid)
            .content(row)
            .await
            .map_err(|e| map_db_err("create_session", e))?;

        match created {
            Some(saved) => saved.into_domain(),
            None => Err(AppError::Database(format!(
                "create_session returned no record for '{}'",
                session.id
            ))),
        }
    }

    async fn get_session(&self, id: &str) -> AppResult<Option<AgentSession>> {
        if id.trim().is_empty() {
            return Ok(None);
        }

        let row: Option<SessionRow> = self
            .db
            .select(session_record_id(id))
            .await
            .map_err(|e| map_db_err("get_session", e))?;
        row.map(SessionRow::into_domain).transpose()
    }

    async fn list_sessions(&self, limit: Option<usize>) -> AppResult<Vec<AgentSession>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }

        let mut sql =
            String::from("SELECT * FROM agent_session ORDER BY updated_at DESC, created_at DESC");
        if let Some(n) = limit {
            sql.push_str(&format!(" LIMIT {n}"));
        }

        let mut response = self
            .db
            .query(sql)
            .await
            .map_err(|e| map_db_err("list_sessions", e))?
            .check()
            .map_err(|e| map_db_err("list_sessions check", e))?;

        let rows: Vec<SessionRow> = response
            .take(0)
            .map_err(|e| map_db_err("list_sessions take", e))?;
        rows.into_iter().map(SessionRow::into_domain).collect()
    }

    async fn update_session(&self, session: &AgentSession) -> AppResult<AgentSession> {
        require_non_empty(&session.id, "session.id")?;

        let row = SessionRow::from_domain(session)?;
        let rid = session_record_id(&session.id);
        let updated: Option<SessionRow> = self
            .db
            .update(rid)
            .content(row)
            .await
            .map_err(|e| map_db_err("update_session", e))?;

        match updated {
            Some(saved) => saved.into_domain(),
            None => Err(AppError::NotFound(format!("session '{}'", session.id))),
        }
    }

    async fn append_session_messages(
        &self,
        session_id: &str,
        messages: &[ChatMessage],
    ) -> AppResult<AgentSession> {
        let mut session = self
            .get_session(session_id)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("session '{session_id}'")))?;

        session.messages.extend(messages.iter().cloned());
        let now = Utc::now();
        session.updated_at = if now > session.updated_at {
            now
        } else {
            session.updated_at
        };
        self.update_session(&session).await
    }

    async fn delete_session(&self, id: &str) -> AppResult<bool> {
        if id.trim().is_empty() {
            return Ok(false);
        }

        let deleted: Option<SessionRow> = self
            .db
            .delete(session_record_id(id))
            .await
            .map_err(|e| map_db_err("delete_session", e))?;
        Ok(deleted.is_some())
    }

    async fn create_run(&self, run: &AgentRun) -> AppResult<AgentRun> {
        require_non_empty(&run.id, "run.id")?;

        let row = RunRow::from_domain(run)?;
        let rid = run_record_id(&run.id);
        let created: Option<RunRow> = self
            .db
            .create(rid)
            .content(row)
            .await
            .map_err(|e| map_db_err("create_run", e))?;

        match created {
            Some(saved) => saved.into_domain(),
            None => Err(AppError::Database(format!(
                "create_run returned no record for '{}'",
                run.id
            ))),
        }
    }

    async fn update_run(&self, run: &AgentRun) -> AppResult<AgentRun> {
        require_non_empty(&run.id, "run.id")?;

        let row = RunRow::from_domain(run)?;
        let rid = run_record_id(&run.id);
        let updated: Option<RunRow> = self
            .db
            .update(rid)
            .content(row)
            .await
            .map_err(|e| map_db_err("update_run", e))?;

        match updated {
            Some(saved) => saved.into_domain(),
            None => Err(AppError::NotFound(format!("run '{}'", run.id))),
        }
    }

    async fn get_run(&self, id: &str) -> AppResult<Option<AgentRun>> {
        if id.trim().is_empty() {
            return Ok(None);
        }

        let row: Option<RunRow> = self
            .db
            .select(run_record_id(id))
            .await
            .map_err(|e| map_db_err("get_run", e))?;
        row.map(RunRow::into_domain).transpose()
    }

    async fn list_runs(
        &self,
        session_id: Option<&str>,
        limit: Option<usize>,
    ) -> AppResult<Vec<AgentRun>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }

        let mut sql = String::from("SELECT * FROM agent_run");
        if session_id.is_some() {
            sql.push_str(" WHERE session_id = $session_id");
        }
        sql.push_str(" ORDER BY created_at DESC");
        if let Some(n) = limit {
            sql.push_str(&format!(" LIMIT {n}"));
        }

        let mut query = self.db.query(sql);
        if let Some(sid) = session_id {
            query = query.bind(("session_id", sid.to_string()));
        }

        let mut response = query
            .await
            .map_err(|e| map_db_err("list_runs", e))?
            .check()
            .map_err(|e| map_db_err("list_runs check", e))?;

        let rows: Vec<RunRow> = response
            .take(0)
            .map_err(|e| map_db_err("list_runs take", e))?;
        rows.into_iter().map(RunRow::into_domain).collect()
    }
}
