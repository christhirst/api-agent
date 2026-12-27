# api-agent

An LLM-powered agent service written in Rust that discovers and invokes tools across external **HTTP/OpenAPI**, **gRPC** (Server Reflection & inline descriptors), and **MCP** (Streamable HTTP & stdio) applications, persists state in **SurrealDB 4.x**, and exposes **HTTP/JSON REST (with HTML form-submit, SSE streaming, CORS, and OpenAPI JSON)**, **gRPC (with gRPC-Web & Server Reflection v1/v1alpha)**, and an **MCP Server** (Streamable HTTP at `/mcp` and `--mcp-stdio`).

## Architecture

```text
Inbound APIs                       Core                         Outbound Connectors
───────────────────────────────    ─────────────────────────    ─────────────────────────────
HTTP/REST + Form + SSE (/api/v1)   AgentOrchestrator            HttpConnector (OpenAPI 3.x + raw)
OpenAPI 3.0.3 (/openapi.json)  ──► OpenAiCompatClient (LLM) ──► GrpcConnector (Reflection v1/v1alpha)
gRPC + gRPC-Web + Reflection       SurrealRepository (4.x)      McpConnector (Streamable HTTP / stdio)
MCP Server (/mcp & --mcp-stdio)
```

- **Secret redaction**: `AuthConfig` credentials (`Bearer`, `ApiKey`, `Basic`) and sensitive header/env keys are redacted in all API responses and logs.
- **Persistence**: `managed_app`, `discovered_tool`, `agent_session`, and `agent_run` tables stored in SurrealDB 4.x with transactional cascade delete on apps and atomic tool replacement.

## Configuration (`config-rs`)

Configuration is loaded from `config/` in layered precedence (later overrides earlier):

1. Built-in defaults (`AppConfig::default()`)
2. `<config_dir>/default.toml`
3. `<config_dir>/<env>.toml` (selected via `--env`, `API_AGENT_ENV`, or `RUN_MODE`)
4. `<config_dir>/local.toml` (gitignored — copy from `config/local.toml.example`)
5. Environment variables prefixed with `API_AGENT__` using `__` for nested keys (e.g., `API_AGENT__LLM__API_KEY`, `API_AGENT__SURREAL__URL`, `API_AGENT__SERVER__HTTP_ADDR`)
6. CLI flags (and their short env bindings: `CONFIG_DIR`, `HTTP_ADDR`, `GRPC_ADDR`, `CORS_ORIGINS`, `MCP_STDIO`, `SURREAL_URL`, `SURREAL_STORAGE`, `SURREAL_DATA_DIR`, `SURREAL_NS`, `SURREAL_DB`, `SURREAL_USER`, `SURREAL_PASS`, `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`, `LLM_MAX_STEPS`, `LLM_TEMPERATURE`)

Files included in `config/`:
- `config/default.toml` — remote SurrealDB (`ws://127.0.0.1:8000`), HTTP `:8080`, gRPC `:50051`, OpenAI defaults
- `config/embedded.toml` — embedded file-backed SurrealKV (`surrealkv://./data/api-agent.db`)
- `config/local.toml.example` — template for local overrides and secrets

## Running

### With remote SurrealDB 4.x (default)

```bash
export LLM_API_KEY="sk-..."
export SURREAL_USER="root"
export SURREAL_PASS="root"
cargo run
```

### With embedded SurrealKV (no external DB needed)

```bash
export LLM_API_KEY="sk-..."
cargo run -- --env embedded
# or explicitly:
cargo run -- --storage embedded --data-dir ./data/api-agent.db
```

### OpenAI-compatible LLM providers

| Provider | `LLM_BASE_URL` | `LLM_MODEL` | `LLM_API_KEY` |
| --- | --- | --- | --- |
| OpenAI | `https://api.openai.com/v1` | `gpt-4o-mini` | `sk-...` |
| Ollama | `http://127.0.0.1:11434/v1` | `llama3.1` | *(omit)* |
| OpenRouter | `https://openrouter.ai/api/v1` | `openai/gpt-4o-mini` | `sk-or-...` |
| vLLM | `http://127.0.0.1:8000/v1` | `<served-model>` | *(optional)* |
| Gemini (OpenAI-compat) | `https://generativelanguage.googleapis.com/v1beta/openai` | `gemini-2.5-flash` | `<gemini-key>` |

## Usage Examples

### Register an app (HTTP/OpenAPI, gRPC, or MCP)

```bash
# HTTP / OpenAPI app
curl -sS -X POST http://127.0.0.1:8080/api/v1/apps \
  -H 'Content-Type: application/json' \
  -d '{
    "slug": "users",
    "name": "User Service",
    "protocol": "http",
    "config": {
      "base_url": "http://127.0.0.1:9000",
      "openapi_url": "http://127.0.0.1:9000/openapi.json",
      "auth": { "type": "bearer", "token": "my-token" }
    }
  }'

# gRPC app (live reflection v1 with v1alpha fallback)
curl -sS -X POST http://127.0.0.1:8080/api/v1/apps \
  -H 'Content-Type: application/json' \
  -d '{
    "slug": "resources",
    "name": "Resource Service",
    "protocol": "grpc",
    "config": {
      "endpoint": "http://127.0.0.1:9001",
      "use_tls": false,
      "use_reflection": true
    }
  }'

# MCP Streamable HTTP app
curl -sS -X POST http://127.0.0.1:8080/api/v1/apps \
  -H 'Content-Type: application/json' \
  -d '{
    "slug": "audit",
    "name": "Audit MCP",
    "protocol": "mcp",
    "config": {
      "transport": {
        "type": "streamable_http",
        "url": "http://127.0.0.1:9002/mcp"
      }
    }
  }'
```

### Run agent (JSON)

```bash
curl -sS -X POST http://127.0.0.1:8080/api/v1/agent/run \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Create user Alice and record an audit entry","app_ids":["users","audit"]}'
```

### Run agent (form-urlencoded & HTML `<form>`)

```bash
curl -sS -X POST http://127.0.0.1:8080/api/v1/agent/run \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  --data-urlencode 'prompt=List available users' \
  --data-urlencode 'app_ids=users,audit'
```

```html
<form action="http://127.0.0.1:8080/api/v1/agent/run" method="post">
  <label>Prompt: <input type="text" name="prompt" required /></label>
  <label>Session ID (optional): <input type="text" name="session_id" /></label>
  <label>App IDs (comma-separated): <input type="text" name="app_ids" /></label>
  <button type="submit">Run Agent</button>
</form>
```

### Stream agent events (SSE)

```bash
curl -N -X POST http://127.0.0.1:8080/api/v1/agent/stream \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Create user Alice"}'
```

OpenAPI specification is served at `GET http://127.0.0.1:8080/openapi.json` and health check at `GET http://127.0.0.1:8080/health`.

### gRPC (`grpcurl`)

```bash
grpcurl -plaintext 127.0.0.1:50051 list
grpcurl -plaintext -d '{"prompt":"Create user Alice"}' \
  127.0.0.1:50051 api_agent.v1.ApiAgentService/RunAgent
grpcurl -plaintext -d '{"prompt":"Create user Alice"}' \
  127.0.0.1:50051 api_agent.v1.ApiAgentService/StreamAgent
```

### MCP Server

**Streamable HTTP** (mounted on the HTTP server at `/mcp`):

```json
{
  "mcpServers": {
    "api-agent": {
      "type": "http",
      "url": "http://127.0.0.1:8080/mcp"
    }
  }
}
```

**stdio mode** (logs automatically route to `stderr` so `stdout` stays pure JSON-RPC):

```json
{
  "mcpServers": {
    "api-agent": {
      "command": "/path/to/api-agent",
      "args": ["--mcp-stdio", "--env", "embedded"],
      "env": {
        "LLM_API_KEY": "sk-..."
      }
    }
  }
}
```

## Development

```bash
cargo fmt --all
cargo clippy --all-targets
cargo test --all-targets
```
