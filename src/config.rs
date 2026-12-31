use std::net::SocketAddr;
use std::path::Path;

use clap::{Parser, ValueEnum};
use config::{Config, ConfigError, Environment, File};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
#[value(rename_all = "lowercase")]
pub enum StorageMode {
    #[default]
    Remote,
    Embedded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub http_addr: SocketAddr,
    pub grpc_addr: SocketAddr,
    pub cors_origins: String,
    pub mcp_stdio: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_addr: "0.0.0.0:8080".parse().expect("valid default http_addr"),
            grpc_addr: "0.0.0.0:50051".parse().expect("valid default grpc_addr"),
            cors_origins: "*".to_string(),
            mcp_stdio: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SurrealConfig {
    pub url: String,
    pub storage: StorageMode,
    pub data_dir: String,
    pub namespace: String,
    pub database: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl Default for SurrealConfig {
    fn default() -> Self {
        Self {
            url: "ws://127.0.0.1:8000".to_string(),
            storage: StorageMode::Remote,
            data_dir: "./data/api-agent.db".to_string(),
            namespace: "api_agent".to_string(),
            database: "api_agent".to_string(),
            username: None,
            password: None,
        }
    }
}

impl SurrealConfig {
    /// Returns the effective SurrealDB endpoint URL for the configured storage mode.
    pub fn effective_surreal_url(&self) -> String {
        match self.storage {
            StorageMode::Embedded => {
                if self.data_dir.starts_with("surrealkv://") || self.data_dir.starts_with("mem://")
                {
                    self.data_dir.clone()
                } else {
                    format!("surrealkv://{}", self.data_dir)
                }
            }
            StorageMode::Remote => self.url.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LlmConfig {
    pub base_url: String,
    pub api_key: Option<String>,
    pub model: String,
    pub max_steps: usize,
    pub temperature: Option<f32>,
    pub timeout_secs: u64,
}

impl Default for LlmConfig {
    fn default() -> Self {
        Self {
            base_url: "https://api.openai.com/v1".to_string(),
            api_key: None,
            model: "gpt-4o-mini".to_string(),
            max_steps: 20,
            temperature: None,
            timeout_secs: 180,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub server: ServerConfig,
    pub surreal: SurrealConfig,
    pub llm: LlmConfig,
}

#[derive(Debug, Clone, Default, Parser)]
#[command(
    name = "api-agent",
    version,
    about = "LLM-powered agent service for managing external HTTP, gRPC, and MCP apps"
)]
pub struct CliArgs {
    /// Directory containing config TOML files (default.toml, <env>.toml, local.toml)
    #[arg(long, env = "CONFIG_DIR", default_value = "config")]
    pub config_dir: String,

    /// Optional config profile overlay (loads <config_dir>/<env>.toml)
    #[arg(long, env = "API_AGENT_ENV")]
    pub env: Option<String>,

    /// HTTP/JSON REST + MCP Streamable HTTP bind address
    #[arg(long, env = "HTTP_ADDR")]
    pub http_addr: Option<SocketAddr>,

    /// gRPC (with gRPC-Web & Server Reflection) bind address
    #[arg(long, env = "GRPC_ADDR")]
    pub grpc_addr: Option<SocketAddr>,

    /// SurrealDB connection URL (ws://, wss://, http://, https://, surrealkv://..., mem://)
    #[arg(long, env = "SURREAL_URL")]
    pub surreal_url: Option<String>,

    /// Storage mode override: remote (uses surreal.url) or embedded (uses surrealkv://<data_dir>)
    #[arg(long, env = "SURREAL_STORAGE", value_enum)]
    pub storage: Option<StorageMode>,

    /// Data directory/path used when storage=embedded
    #[arg(long, env = "SURREAL_DATA_DIR")]
    pub data_dir: Option<String>,

    /// SurrealDB namespace
    #[arg(long, env = "SURREAL_NS")]
    pub surreal_ns: Option<String>,

    /// SurrealDB database
    #[arg(long, env = "SURREAL_DB")]
    pub surreal_db: Option<String>,

    /// SurrealDB root username
    #[arg(long, env = "SURREAL_USER")]
    pub surreal_user: Option<String>,

    /// SurrealDB root password
    #[arg(long, env = "SURREAL_PASS")]
    pub surreal_pass: Option<String>,

    /// OpenAI-compatible LLM API base URL
    #[arg(long, env = "LLM_BASE_URL")]
    pub llm_base_url: Option<String>,

    /// LLM API key
    #[arg(long, env = "LLM_API_KEY")]
    pub llm_api_key: Option<String>,

    /// Default LLM model name
    #[arg(long, env = "LLM_MODEL")]
    pub llm_model: Option<String>,

    /// Default maximum tool-calling loop iterations per run
    #[arg(long, env = "LLM_MAX_STEPS")]
    pub llm_max_steps: Option<usize>,

    /// Optional default sampling temperature
    #[arg(long, env = "LLM_TEMPERATURE")]
    pub llm_temperature: Option<f32>,

    /// HTTP request timeout in seconds for LLM chat completions
    #[arg(long, env = "LLM_TIMEOUT_SECS")]
    pub llm_timeout_secs: Option<u64>,

    /// Allowed CORS origins (comma-separated, or "*" for any)
    #[arg(long, env = "CORS_ORIGINS")]
    pub cors_origins: Option<String>,

    /// Run MCP server over stdio instead of starting HTTP/gRPC listeners
    #[arg(long, env = "MCP_STDIO", num_args = 0..=1, default_missing_value = "true")]
    pub mcp_stdio: Option<bool>,
}

impl AppConfig {
    /// Load configuration using the default `config/` directory and `API_AGENT_ENV` / `RUN_MODE`.
    pub fn load() -> Result<Self, ConfigError> {
        let env_name = std::env::var("API_AGENT_ENV")
            .or_else(|_| std::env::var("RUN_MODE"))
            .ok();
        Self::load_from_dir("config", env_name.as_deref())
    }

    /// Load layered configuration from `config_dir`:
    /// 1. Built-in defaults (`AppConfig::default()`)
    /// 2. `<config_dir>/default` (optional)
    /// 3. `<config_dir>/<env_name>` (optional, if `env_name` is `Some` and non-empty)
    /// 4. `<config_dir>/local` (optional, gitignored)
    /// 5. Environment variables `API_AGENT__*` (using `__` as nested separator)
    pub fn load_from_dir(
        config_dir: impl AsRef<Path>,
        env_name: Option<&str>,
    ) -> Result<Self, ConfigError> {
        Self::build_from_dir(
            config_dir,
            env_name,
            Environment::with_prefix("API_AGENT")
                .separator("__")
                .try_parsing(true),
        )
    }

    fn build_from_dir(
        config_dir: impl AsRef<Path>,
        env_name: Option<&str>,
        env_source: Environment,
    ) -> Result<Self, ConfigError> {
        let dir = config_dir.as_ref();
        let mut builder = Config::builder()
            .add_source(Config::try_from(&AppConfig::default())?)
            .add_source(File::from(dir.join("default")).required(false));

        if let Some(env) = env_name.map(str::trim).filter(|s| !s.is_empty()) {
            builder = builder.add_source(File::from(dir.join(env)).required(false));
        }

        builder = builder
            .add_source(File::from(dir.join("local")).required(false))
            .add_source(env_source);

        builder.build()?.try_deserialize()
    }

    /// Load layered configuration from disk/environment and apply any CLI overrides.
    pub fn load_with_cli(cli: &CliArgs) -> Result<Self, ConfigError> {
        let env_name = cli.env.clone().or_else(|| std::env::var("RUN_MODE").ok());
        let mut cfg = Self::load_from_dir(&cli.config_dir, env_name.as_deref())?;
        cfg.apply_cli(cli);
        Ok(cfg)
    }

    /// Apply explicit CLI (or short env var) overrides on top of this config.
    pub fn apply_cli(&mut self, cli: &CliArgs) {
        if let Some(v) = cli.http_addr {
            self.server.http_addr = v;
        }
        if let Some(v) = cli.grpc_addr {
            self.server.grpc_addr = v;
        }
        if let Some(ref v) = cli.cors_origins {
            self.server.cors_origins = v.clone();
        }
        if let Some(v) = cli.mcp_stdio {
            self.server.mcp_stdio = v;
        }

        if let Some(ref v) = cli.surreal_url {
            self.surreal.url = v.clone();
        }
        if let Some(v) = cli.storage {
            self.surreal.storage = v;
        }
        if let Some(ref v) = cli.data_dir {
            self.surreal.data_dir = v.clone();
        }
        if let Some(ref v) = cli.surreal_ns {
            self.surreal.namespace = v.clone();
        }
        if let Some(ref v) = cli.surreal_db {
            self.surreal.database = v.clone();
        }
        if let Some(ref v) = cli.surreal_user {
            self.surreal.username = Some(v.clone());
        }
        if let Some(ref v) = cli.surreal_pass {
            self.surreal.password = Some(v.clone());
        }

        if let Some(ref v) = cli.llm_base_url {
            self.llm.base_url = v.clone();
        }
        if let Some(ref v) = cli.llm_api_key {
            self.llm.api_key = Some(v.clone());
        }
        if let Some(ref v) = cli.llm_model {
            self.llm.model = v.clone();
        }
        if let Some(v) = cli.llm_max_steps {
            self.llm.max_steps = v;
        }
        if let Some(v) = cli.llm_temperature {
            self.llm.temperature = Some(v);
        }
        if let Some(v) = cli.llm_timeout_secs {
            self.llm.timeout_secs = v;
        }
    }

    /// Returns the effective SurrealDB endpoint URL after applying `surreal.storage`.
    pub fn effective_surreal_url(&self) -> String {
        self.surreal.effective_surreal_url()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;

    use super::*;

    fn empty_env() -> Environment {
        Environment::with_prefix("API_AGENT")
            .separator("__")
            .try_parsing(true)
            .source(Some(HashMap::new()))
    }

    #[test]
    fn loads_defaults_when_dir_absent() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = AppConfig::build_from_dir(dir.path(), None, empty_env()).unwrap();
        assert_eq!(cfg, AppConfig::default());
        assert_eq!(cfg.effective_surreal_url(), "ws://127.0.0.1:8000");
    }

    #[test]
    fn loads_repo_default_toml() {
        let cfg = AppConfig::build_from_dir("config", None, empty_env()).unwrap();
        assert_eq!(cfg.server.http_addr.to_string(), "0.0.0.0:8080");
        assert_eq!(cfg.server.grpc_addr.to_string(), "0.0.0.0:50051");
        assert_eq!(cfg.server.cors_origins, "*");
        assert!(!cfg.server.mcp_stdio);
        assert_eq!(cfg.surreal.url, "ws://127.0.0.1:8000");
        assert_eq!(cfg.surreal.storage, StorageMode::Remote);
        assert_eq!(cfg.surreal.data_dir, "./data/api-agent.db");
        assert_eq!(cfg.surreal.namespace, "api_agent");
        assert_eq!(cfg.surreal.database, "api_agent");
        assert_eq!(cfg.surreal.username, None);
        assert_eq!(cfg.surreal.password, None);
        assert_eq!(cfg.llm.base_url, "https://api.openai.com/v1");
        assert_eq!(cfg.llm.model, "gpt-4o-mini");
        assert_eq!(cfg.llm.max_steps, 20);
        assert_eq!(cfg.llm.timeout_secs, 180);
        assert_eq!(cfg.llm.api_key, None);
        assert_eq!(cfg.llm.temperature, None);
    }

    #[test]
    fn loads_repo_embedded_overlay() {
        let cfg = AppConfig::build_from_dir("config", Some("embedded"), empty_env()).unwrap();
        assert_eq!(cfg.surreal.storage, StorageMode::Embedded);
        assert_eq!(
            cfg.effective_surreal_url(),
            "surrealkv://./data/api-agent.db"
        );
    }

    #[test]
    fn local_toml_overrides_default_and_profile() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("default.toml"),
            r#"
[surreal]
storage = "remote"
url = "ws://default:8000"

[llm]
model = "default-model"
max_steps = 5
"#,
        )
        .unwrap();
        fs::write(
            dir.path().join("embedded.toml"),
            r#"
[surreal]
storage = "embedded"
data_dir = "/tmp/test.db"

[llm]
model = "profile-model"
"#,
        )
        .unwrap();
        fs::write(
            dir.path().join("local.toml"),
            r#"
[llm]
api_key = "sk-local"
model = "local-model"
temperature = 0.5
"#,
        )
        .unwrap();

        let cfg = AppConfig::build_from_dir(dir.path(), Some("embedded"), empty_env()).unwrap();
        assert_eq!(cfg.surreal.storage, StorageMode::Embedded);
        assert_eq!(cfg.effective_surreal_url(), "surrealkv:///tmp/test.db");
        assert_eq!(cfg.llm.api_key.as_deref(), Some("sk-local"));
        assert_eq!(cfg.llm.model, "local-model");
        assert_eq!(cfg.llm.max_steps, 5);
        assert_eq!(cfg.llm.temperature, Some(0.5));
    }

    #[test]
    fn env_and_cli_override_files() {
        let mut map = HashMap::new();
        map.insert(
            "API_AGENT__SERVER__HTTP_ADDR".to_string(),
            "127.0.0.1:9090".to_string(),
        );
        map.insert(
            "API_AGENT__SERVER__MCP_STDIO".to_string(),
            "true".to_string(),
        );
        map.insert(
            "API_AGENT__SURREAL__URL".to_string(),
            "ws://env:8000".to_string(),
        );
        map.insert("API_AGENT__LLM__API_KEY".to_string(), "sk-env".to_string());
        map.insert("API_AGENT__LLM__MAX_STEPS".to_string(), "25".to_string());
        map.insert(
            "API_AGENT__LLM__TIMEOUT_SECS".to_string(),
            "240".to_string(),
        );
        let env_source = Environment::with_prefix("API_AGENT")
            .separator("__")
            .try_parsing(true)
            .source(Some(map));

        let mut cfg = AppConfig::build_from_dir("config", None, env_source).unwrap();
        assert_eq!(cfg.server.http_addr.to_string(), "127.0.0.1:9090");
        assert!(cfg.server.mcp_stdio);
        assert_eq!(cfg.surreal.url, "ws://env:8000");
        assert_eq!(cfg.llm.api_key.as_deref(), Some("sk-env"));
        assert_eq!(cfg.llm.max_steps, 25);
        assert_eq!(cfg.llm.timeout_secs, 240);

        let cli = CliArgs {
            surreal_url: Some("mem://".to_string()),
            storage: Some(StorageMode::Remote),
            llm_model: Some("cli-model".to_string()),
            llm_timeout_secs: Some(300),
            mcp_stdio: Some(false),
            ..CliArgs::default()
        };
        cfg.apply_cli(&cli);
        assert_eq!(cfg.effective_surreal_url(), "mem://");
        assert_eq!(cfg.llm.model, "cli-model");
        assert_eq!(cfg.llm.timeout_secs, 300);
        assert!(!cfg.server.mcp_stdio);
        assert_eq!(cfg.llm.api_key.as_deref(), Some("sk-env"));
    }

    #[test]
    fn embedded_effective_url_does_not_double_prefix() {
        let mut cfg = AppConfig::default();
        cfg.surreal.storage = StorageMode::Embedded;
        cfg.surreal.data_dir = "surrealkv:///var/data/db".to_string();
        assert_eq!(cfg.effective_surreal_url(), "surrealkv:///var/data/db");

        cfg.surreal.data_dir = "mem://".to_string();
        assert_eq!(cfg.effective_surreal_url(), "mem://");
    }

    #[test]
    fn cli_parses_llm_timeout_secs() {
        let cli = CliArgs::try_parse_from([
            "api-agent",
            "--llm-timeout-secs",
            "300",
            "--llm-max-steps",
            "25",
        ])
        .unwrap();
        assert_eq!(cli.llm_timeout_secs, Some(300));
        assert_eq!(cli.llm_max_steps, Some(25));

        let mut cfg = AppConfig::default();
        assert_eq!(cfg.llm.max_steps, 20);
        assert_eq!(cfg.llm.timeout_secs, 180);
        cfg.apply_cli(&cli);
        assert_eq!(cfg.llm.max_steps, 25);
        assert_eq!(cfg.llm.timeout_secs, 300);
    }
}
