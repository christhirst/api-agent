use surrealdb::Surreal;
use surrealdb::engine::any::Any;

use crate::error::{AppError, AppResult};

pub const TABLE_MANAGED_APP: &str = "managed_app";
pub const TABLE_DISCOVERED_TOOL: &str = "discovered_tool";
pub const TABLE_AGENT_SESSION: &str = "agent_session";
pub const TABLE_AGENT_RUN: &str = "agent_run";

/// Idempotent SurrealQL schema definition for `api-agent` (SurrealDB 4.x).
///
/// Dynamic JSON payloads (`config_json`, `input_schema_json`, `metadata_json`,
/// `messages_json`, `tool_calls_json`) are stored as serialized JSON strings so
/// arbitrary `serde_json::Value` trees (including large unsigned integers,
/// nested enums, and `null` vs absent fields) round-trip losslessly.
pub const SCHEMA_SURREALQL: &str = r#"
DEFINE TABLE IF NOT EXISTS managed_app SCHEMAFULL;
DEFINE FIELD IF NOT EXISTS app_id ON TABLE managed_app TYPE string;
DEFINE FIELD IF NOT EXISTS slug ON TABLE managed_app TYPE string;
DEFINE FIELD IF NOT EXISTS name ON TABLE managed_app TYPE string;
DEFINE FIELD IF NOT EXISTS description ON TABLE managed_app TYPE string;
DEFINE FIELD IF NOT EXISTS protocol ON TABLE managed_app TYPE string;
DEFINE FIELD IF NOT EXISTS config_json ON TABLE managed_app TYPE string;
DEFINE FIELD IF NOT EXISTS enabled ON TABLE managed_app TYPE bool;
DEFINE FIELD IF NOT EXISTS created_at ON TABLE managed_app TYPE datetime;
DEFINE FIELD IF NOT EXISTS updated_at ON TABLE managed_app TYPE datetime;
DEFINE INDEX IF NOT EXISTS idx_managed_app_slug ON TABLE managed_app COLUMNS slug UNIQUE;
DEFINE INDEX IF NOT EXISTS idx_managed_app_protocol ON TABLE managed_app COLUMNS protocol;
DEFINE INDEX IF NOT EXISTS idx_managed_app_enabled ON TABLE managed_app COLUMNS enabled;

DEFINE TABLE IF NOT EXISTS discovered_tool SCHEMAFULL;
DEFINE FIELD IF NOT EXISTS tool_id ON TABLE discovered_tool TYPE string;
DEFINE FIELD IF NOT EXISTS app_id ON TABLE discovered_tool TYPE string;
DEFINE FIELD IF NOT EXISTS app_slug ON TABLE discovered_tool TYPE string;
DEFINE FIELD IF NOT EXISTS name ON TABLE discovered_tool TYPE string;
DEFINE FIELD IF NOT EXISTS qualified_name ON TABLE discovered_tool TYPE string;
DEFINE FIELD IF NOT EXISTS description ON TABLE discovered_tool TYPE string;
DEFINE FIELD IF NOT EXISTS protocol ON TABLE discovered_tool TYPE string;
DEFINE FIELD IF NOT EXISTS input_schema_json ON TABLE discovered_tool TYPE string;
DEFINE FIELD IF NOT EXISTS metadata_json ON TABLE discovered_tool TYPE string;
DEFINE FIELD IF NOT EXISTS updated_at ON TABLE discovered_tool TYPE datetime;
DEFINE INDEX IF NOT EXISTS idx_discovered_tool_app_id ON TABLE discovered_tool COLUMNS app_id;
DEFINE INDEX IF NOT EXISTS idx_discovered_tool_protocol ON TABLE discovered_tool COLUMNS protocol;
DEFINE INDEX IF NOT EXISTS idx_discovered_tool_qualified_name ON TABLE discovered_tool COLUMNS qualified_name;

DEFINE TABLE IF NOT EXISTS agent_session SCHEMAFULL;
DEFINE FIELD IF NOT EXISTS session_id ON TABLE agent_session TYPE string;
DEFINE FIELD IF NOT EXISTS title ON TABLE agent_session TYPE option<string>;
DEFINE FIELD IF NOT EXISTS app_ids ON TABLE agent_session TYPE array<string>;
DEFINE FIELD IF NOT EXISTS messages_json ON TABLE agent_session TYPE string;
DEFINE FIELD IF NOT EXISTS created_at ON TABLE agent_session TYPE datetime;
DEFINE FIELD IF NOT EXISTS updated_at ON TABLE agent_session TYPE datetime;
DEFINE INDEX IF NOT EXISTS idx_agent_session_updated_at ON TABLE agent_session COLUMNS updated_at;

DEFINE TABLE IF NOT EXISTS agent_run SCHEMAFULL;
DEFINE FIELD IF NOT EXISTS run_id ON TABLE agent_run TYPE string;
DEFINE FIELD IF NOT EXISTS session_id ON TABLE agent_run TYPE string;
DEFINE FIELD IF NOT EXISTS prompt ON TABLE agent_run TYPE string;
DEFINE FIELD IF NOT EXISTS app_ids ON TABLE agent_run TYPE array<string>;
DEFINE FIELD IF NOT EXISTS status ON TABLE agent_run TYPE string;
DEFINE FIELD IF NOT EXISTS final_response ON TABLE agent_run TYPE option<string>;
DEFINE FIELD IF NOT EXISTS tool_calls_json ON TABLE agent_run TYPE string;
DEFINE FIELD IF NOT EXISTS error ON TABLE agent_run TYPE option<string>;
DEFINE FIELD IF NOT EXISTS created_at ON TABLE agent_run TYPE datetime;
DEFINE FIELD IF NOT EXISTS completed_at ON TABLE agent_run TYPE option<datetime>;
DEFINE INDEX IF NOT EXISTS idx_agent_run_session_id ON TABLE agent_run COLUMNS session_id;
DEFINE INDEX IF NOT EXISTS idx_agent_run_created_at ON TABLE agent_run COLUMNS created_at;
"#;

/// Applies the idempotent schema definitions against the selected namespace and database.
pub async fn init_schema(db: &Surreal<Any>) -> AppResult<()> {
    db.query(SCHEMA_SURREALQL)
        .await
        .map_err(|e| AppError::Database(format!("failed to execute schema init: {e}")))?
        .check()
        .map_err(|e| AppError::Database(format!("schema init statement failed: {e}")))?;
    Ok(())
}
