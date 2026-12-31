use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use serde_json::json;

use api_agent::config::{AppConfig, StorageMode};
use api_agent::db::SurrealRepository;
use api_agent::domain::{
    AgentRun, AgentSession, AppProtocolConfig, AuthConfig, ChatMessage, ChatRole, DiscoveredTool,
    GrpcAppConfig, HttpAppConfig, HttpOperationDef, ManagedApp, McpAppConfig, McpTransport,
    Protocol, RunStatus, ToolCallRecord, ToolCallSpec, ToolMetadata,
};
use api_agent::error::AppError;
use api_agent::traits::Repository;

fn ts(offset_secs: i64) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-06-01T12:00:00.123456789Z")
        .unwrap()
        .with_timezone(&Utc)
        + Duration::seconds(offset_secs)
}

fn sample_http_app(id: &str, slug: &str, enabled: bool, offset_secs: i64) -> ManagedApp {
    let mut headers = BTreeMap::new();
    headers.insert("x-tenant".to_string(), "acme".to_string());
    ManagedApp {
        id: id.to_string(),
        slug: slug.to_string(),
        name: format!("App {slug}"),
        description: "HTTP sample app".to_string(),
        protocol: Protocol::Http,
        config: AppProtocolConfig::Http(HttpAppConfig {
            base_url: "https://api.example.com".to_string(),
            openapi_url: Some("https://api.example.com/openapi.json".to_string()),
            openapi_spec: Some(json!({
                "openapi": "3.1.0",
                "x-big-uint": u64::MAX,
                "nested": { "flag": true, "empty": null, "ratio": 1.25 }
            })),
            operations: vec![HttpOperationDef {
                name: "get_item".to_string(),
                description: "Get item by id".to_string(),
                method: "GET".to_string(),
                path_template: "/items/{id}".to_string(),
                input_schema: json!({
                    "type": "object",
                    "properties": { "id": { "type": "string" } },
                    "required": ["id"]
                }),
            }],
            allow_raw_request: true,
            default_headers: headers,
            auth: Some(AuthConfig::Bearer {
                token: "super-secret-token".to_string(),
            }),
            timeout_secs: Some(30),
        }),
        enabled,
        created_at: ts(offset_secs),
        updated_at: ts(offset_secs + 5),
    }
}

fn sample_grpc_app(id: &str, slug: &str, offset_secs: i64) -> ManagedApp {
    let mut metadata = BTreeMap::new();
    metadata.insert("x-env".to_string(), "prod".to_string());
    ManagedApp {
        id: id.to_string(),
        slug: slug.to_string(),
        name: format!("gRPC {slug}"),
        description: "gRPC sample app".to_string(),
        protocol: Protocol::Grpc,
        config: AppProtocolConfig::Grpc(GrpcAppConfig {
            endpoint: "http://127.0.0.1:50051".to_string(),
            use_tls: false,
            use_reflection: true,
            descriptor_set_base64: None,
            default_metadata: metadata,
            auth: Some(AuthConfig::ApiKey {
                header: "x-api-key".to_string(),
                key: "secret-key".to_string(),
                prefix: None,
            }),
            timeout_secs: Some(15),
        }),
        enabled: true,
        created_at: ts(offset_secs),
        updated_at: ts(offset_secs),
    }
}

fn sample_mcp_app(id: &str, slug: &str, offset_secs: i64) -> ManagedApp {
    let mut env = BTreeMap::new();
    env.insert("LOG_LEVEL".to_string(), "info".to_string());
    ManagedApp {
        id: id.to_string(),
        slug: slug.to_string(),
        name: format!("MCP {slug}"),
        description: "MCP sample app".to_string(),
        protocol: Protocol::Mcp,
        config: AppProtocolConfig::Mcp(McpAppConfig {
            transport: McpTransport::Stdio {
                command: "npx".to_string(),
                args: vec!["-y".to_string(), "example-mcp".to_string()],
                env,
            },
            timeout_secs: Some(20),
        }),
        enabled: true,
        created_at: ts(offset_secs),
        updated_at: ts(offset_secs),
    }
}

fn sample_http_tool(id: &str, app: &ManagedApp, name: &str) -> DiscoveredTool {
    DiscoveredTool {
        id: id.to_string(),
        app_id: app.id.clone(),
        app_slug: app.slug.clone(),
        name: name.to_string(),
        qualified_name: format!("{}__{name}", app.slug),
        description: format!("Tool {name}"),
        protocol: Protocol::Http,
        input_schema: json!({
            "type": "object",
            "properties": {
                "id": { "type": "string" },
                "count": { "type": "integer", "maximum": u64::MAX }
            },
            "required": ["id"]
        }),
        metadata: ToolMetadata::Http {
            method: "GET".to_string(),
            path_template: "/items/{id}".to_string(),
            path_params: vec!["id".to_string()],
            query_params: vec!["count".to_string()],
            has_body: false,
            is_raw: false,
        },
        updated_at: ts(100),
    }
}

fn sample_grpc_tool(id: &str, app: &ManagedApp, name: &str) -> DiscoveredTool {
    DiscoveredTool {
        id: id.to_string(),
        app_id: app.id.clone(),
        app_slug: app.slug.clone(),
        name: name.to_string(),
        qualified_name: format!("{}__{name}", app.slug),
        description: format!("gRPC {name}"),
        protocol: Protocol::Grpc,
        input_schema: json!({ "type": "object", "properties": {} }),
        metadata: ToolMetadata::Grpc {
            service: "pkg.Service".to_string(),
            method: name.to_string(),
            input_type: "pkg.Req".to_string(),
            output_type: "pkg.Resp".to_string(),
            is_server_streaming: false,
        },
        updated_at: ts(101),
    }
}

async fn mem_repo() -> SurrealRepository {
    SurrealRepository::connect_url("mem://", "test_ns", "test_db", None, None)
        .await
        .expect("connect mem:// surrealdb")
}

#[tokio::test]
async fn apps_crud_slug_lookup_conflict_and_filters() {
    let repo = mem_repo().await;

    let http_app = sample_http_app("app-1", "orders-api", true, 10);
    let created = repo.create_app(&http_app).await.unwrap();
    assert_eq!(created, http_app);

    // Lookup by id and by slug both return lossless record
    assert_eq!(repo.get_app("app-1").await.unwrap(), Some(http_app.clone()));
    assert_eq!(
        repo.get_app("orders-api").await.unwrap(),
        Some(http_app.clone())
    );
    assert_eq!(repo.get_app("missing").await.unwrap(), None);

    // Duplicate slug returns Conflict
    let dup_slug = sample_http_app("app-dup", "orders-api", true, 20);
    let err = repo.create_app(&dup_slug).await.unwrap_err();
    assert!(
        matches!(err, AppError::Conflict(_)),
        "expected Conflict for duplicate slug, got {err:?}"
    );

    // Duplicate id returns Conflict
    let dup_id = sample_http_app("app-1", "other-slug", true, 20);
    let err = repo.create_app(&dup_id).await.unwrap_err();
    assert!(
        matches!(err, AppError::Conflict(_)),
        "expected Conflict for duplicate id, got {err:?}"
    );

    // Additional apps for filtering
    let disabled_http = sample_http_app("app-2", "legacy-api", false, 20);
    let grpc_app = sample_grpc_app("app-3", "billing-grpc", 30);
    let mcp_app = sample_mcp_app("app-4", "docs-mcp", 40);
    repo.create_app(&disabled_http).await.unwrap();
    repo.create_app(&grpc_app).await.unwrap();
    repo.create_app(&mcp_app).await.unwrap();

    assert_eq!(repo.list_apps(None, false).await.unwrap().len(), 4);
    assert_eq!(repo.list_apps(None, true).await.unwrap().len(), 3);
    assert_eq!(
        repo.list_apps(Some(Protocol::Http), false)
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        repo.list_apps(Some(Protocol::Http), true)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        repo.list_apps(Some(Protocol::Grpc), true)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        repo.list_apps(Some(Protocol::Mcp), true)
            .await
            .unwrap()
            .len(),
        1
    );

    // Update app
    let mut updated_input = http_app.clone();
    updated_input.name = "Orders API v2".to_string();
    updated_input.enabled = false;
    updated_input.updated_at = ts(50);
    let updated = repo.update_app(&updated_input).await.unwrap();
    assert_eq!(updated, updated_input);
    assert_eq!(
        repo.get_app("orders-api").await.unwrap(),
        Some(updated_input)
    );

    // Updating slug to collide with another app returns Conflict
    let mut colliding = grpc_app.clone();
    colliding.slug = "legacy-api".to_string();
    let err = repo.update_app(&colliding).await.unwrap_err();
    assert!(
        matches!(err, AppError::Conflict(_)),
        "expected Conflict on colliding slug update, got {err:?}"
    );

    // Updating nonexistent app returns NotFound
    let missing = sample_http_app("nope", "nope", true, 60);
    let err = repo.update_app(&missing).await.unwrap_err();
    assert!(matches!(err, AppError::NotFound(_)));
}

#[tokio::test]
async fn tools_replace_filter_and_cascade_delete_with_app() {
    let repo = mem_repo().await;

    let http_app = repo
        .create_app(&sample_http_app("app-http", "orders", true, 1))
        .await
        .unwrap();
    let grpc_app = repo
        .create_app(&sample_grpc_app("app-grpc", "billing", 2))
        .await
        .unwrap();

    let t1 = sample_http_tool("tool-1", &http_app, "get_order");
    let t2 = sample_http_tool("tool-2", &http_app, "cancel_order");
    let tg = sample_grpc_tool("tool-3", &grpc_app, "Charge");

    let saved = repo
        .replace_app_tools(&http_app.id, &[t1.clone(), t2.clone()])
        .await
        .unwrap();
    assert_eq!(saved.len(), 2);
    repo.replace_app_tools(&grpc_app.id, std::slice::from_ref(&tg))
        .await
        .unwrap();

    let http_tools = repo.list_app_tools(&http_app.id).await.unwrap();
    assert_eq!(http_tools, vec![t2.clone(), t1.clone()]); // ordered by qualified_name

    assert_eq!(repo.list_all_tools(None).await.unwrap().len(), 3);
    assert_eq!(
        repo.list_all_tools(Some(Protocol::Http))
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        repo.list_all_tools(Some(Protocol::Grpc)).await.unwrap(),
        vec![tg.clone()]
    );

    // Replace removes old tools for that app without touching other apps
    let t_new = sample_http_tool("tool-4", &http_app, "list_orders");
    repo.replace_app_tools(&http_app.id, std::slice::from_ref(&t_new))
        .await
        .unwrap();
    assert_eq!(
        repo.list_app_tools(&http_app.id).await.unwrap(),
        vec![t_new.clone()]
    );
    assert_eq!(
        repo.list_app_tools(&grpc_app.id).await.unwrap(),
        vec![tg.clone()]
    );

    // Replace with empty list clears tools for that app only
    assert!(
        repo.replace_app_tools(&http_app.id, &[])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(repo.list_app_tools(&http_app.id).await.unwrap().is_empty());
    assert_eq!(
        repo.list_app_tools(&grpc_app.id).await.unwrap(),
        vec![tg.clone()]
    );

    // Re-populate then delete app by slug to verify cascade delete
    repo.replace_app_tools(&http_app.id, std::slice::from_ref(&t_new))
        .await
        .unwrap();
    assert_eq!(
        repo.delete_app("orders").await.unwrap(),
        Some(http_app.id.clone())
    );
    assert_eq!(repo.get_app(&http_app.id).await.unwrap(), None);
    assert!(repo.list_app_tools(&http_app.id).await.unwrap().is_empty());
    assert_eq!(repo.list_all_tools(None).await.unwrap(), vec![tg]);

    // Deleting missing app returns None
    assert_eq!(repo.delete_app("orders").await.unwrap(), None);
}

#[tokio::test]
async fn sessions_crud_messages_ordering_and_delete() {
    let repo = mem_repo().await;

    let s1 = AgentSession {
        id: "sess-1".to_string(),
        title: Some("First session".to_string()),
        app_ids: vec!["app-1".to_string()],
        messages: vec![ChatMessage {
            role: ChatRole::User,
            content: Some("hello".to_string()),
            tool_calls: vec![],
            tool_call_id: None,
            name: None,
        }],
        created_at: ts(10),
        updated_at: ts(10),
    };
    let s2 = AgentSession {
        id: "sess-2".to_string(),
        title: None,
        app_ids: vec![],
        messages: vec![],
        created_at: ts(20),
        updated_at: ts(20),
    };

    assert_eq!(repo.create_session(&s1).await.unwrap(), s1);
    assert_eq!(repo.create_session(&s2).await.unwrap(), s2);
    assert_eq!(repo.get_session("sess-1").await.unwrap(), Some(s1.clone()));
    assert_eq!(repo.get_session("missing").await.unwrap(), None);

    // Newest-first ordering
    let listed = repo.list_sessions(None).await.unwrap();
    assert_eq!(
        listed.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
        vec!["sess-2", "sess-1"]
    );
    assert_eq!(repo.list_sessions(Some(1)).await.unwrap().len(), 1);
    assert!(repo.list_sessions(Some(0)).await.unwrap().is_empty());

    // Appending messages updates messages and bumps updated_at
    let new_msgs = vec![
        ChatMessage {
            role: ChatRole::Assistant,
            content: None,
            tool_calls: vec![ToolCallSpec {
                id: "call-1".to_string(),
                name: "orders__get_order".to_string(),
                arguments: r#"{"id":"42"}"#.to_string(),
            }],
            tool_call_id: None,
            name: None,
        },
        ChatMessage {
            role: ChatRole::Tool,
            content: Some(r#"{"status":"shipped"}"#.to_string()),
            tool_calls: vec![],
            tool_call_id: Some("call-1".to_string()),
            name: Some("orders__get_order".to_string()),
        },
    ];
    let appended = repo
        .append_session_messages("sess-1", &new_msgs)
        .await
        .unwrap();
    assert_eq!(appended.messages.len(), 3);
    assert_eq!(appended.messages[1..], new_msgs[..]);
    assert!(appended.updated_at >= s1.updated_at);

    // After appending to sess-1, sess-1 is now newest
    let reordered = repo.list_sessions(None).await.unwrap();
    assert_eq!(
        reordered.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
        vec!["sess-1", "sess-2"]
    );

    // Explicit update_session
    let mut edited = appended.clone();
    edited.title = Some("Renamed session".to_string());
    edited.updated_at = ts(300);
    assert_eq!(repo.update_session(&edited).await.unwrap(), edited);
    assert_eq!(repo.get_session("sess-1").await.unwrap(), Some(edited));

    // Delete session
    assert!(repo.delete_session("sess-2").await.unwrap());
    assert!(!repo.delete_session("sess-2").await.unwrap());
    assert_eq!(repo.get_session("sess-2").await.unwrap(), None);
}

#[tokio::test]
async fn runs_create_update_filter_and_newest_first_ordering() {
    let repo = mem_repo().await;

    let r1 = AgentRun {
        id: "run-1".to_string(),
        session_id: "sess-a".to_string(),
        prompt: "first prompt".to_string(),
        app_ids: vec!["app-1".to_string()],
        status: RunStatus::Running,
        final_response: None,
        tool_calls: vec![],
        error: None,
        created_at: ts(10),
        completed_at: None,
    };
    let r2 = AgentRun {
        id: "run-2".to_string(),
        session_id: "sess-a".to_string(),
        prompt: "second prompt".to_string(),
        app_ids: vec!["app-1".to_string()],
        status: RunStatus::Failed,
        final_response: None,
        tool_calls: vec![],
        error: Some("upstream timeout".to_string()),
        created_at: ts(20),
        completed_at: Some(ts(25)),
    };
    let r3 = AgentRun {
        id: "run-3".to_string(),
        session_id: "sess-b".to_string(),
        prompt: "third prompt".to_string(),
        app_ids: vec![],
        status: RunStatus::Completed,
        final_response: Some("all good".to_string()),
        tool_calls: vec![],
        error: None,
        created_at: ts(30),
        completed_at: Some(ts(31)),
    };

    assert_eq!(repo.create_run(&r1).await.unwrap(), r1);
    assert_eq!(repo.create_run(&r2).await.unwrap(), r2);
    assert_eq!(repo.create_run(&r3).await.unwrap(), r3);

    // Update r1 with tool call record including big u64 and nested JSON
    let mut r1_done = r1.clone();
    r1_done.status = RunStatus::Completed;
    r1_done.final_response = Some("Order #42 is shipped".to_string());
    r1_done.tool_calls = vec![ToolCallRecord {
        call_id: "call-1".to_string(),
        app_id: "app-1".to_string(),
        app_slug: "orders".to_string(),
        tool_name: "get_order".to_string(),
        protocol: Protocol::Http,
        arguments: json!({ "id": "42", "nonce": u64::MAX }),
        output: Some(json!({ "status": "shipped", "total": 99.5 })),
        error: None,
        success: true,
        duration_ms: 123,
        timestamp: ts(15),
    }];
    r1_done.completed_at = Some(ts(16));
    assert_eq!(repo.update_run(&r1_done).await.unwrap(), r1_done);
    assert_eq!(repo.get_run("run-1").await.unwrap(), Some(r1_done));
    assert_eq!(repo.get_run("missing").await.unwrap(), None);

    // Newest-first ordering globally and per session
    let all = repo.list_runs(None, None).await.unwrap();
    assert_eq!(
        all.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        vec!["run-3", "run-2", "run-1"]
    );
    let sess_a = repo.list_runs(Some("sess-a"), None).await.unwrap();
    assert_eq!(
        sess_a.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        vec!["run-2", "run-1"]
    );
    let limited = repo.list_runs(None, Some(2)).await.unwrap();
    assert_eq!(
        limited.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        vec!["run-3", "run-2"]
    );
    assert!(repo.list_runs(None, Some(0)).await.unwrap().is_empty());
}

#[tokio::test]
async fn surrealkv_persists_all_entities_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nested").join("api-agent.db");

    let mut cfg = AppConfig::default();
    cfg.surreal.storage = StorageMode::Embedded;
    cfg.surreal.data_dir = db_path.to_string_lossy().into_owned();
    cfg.surreal.namespace = "persist_ns".to_string();
    cfg.surreal.database = "persist_db".to_string();

    let app = sample_http_app("persist-app-1", "persist-orders", true, 100);
    let tool = sample_http_tool("persist-tool-1", &app, "get_order");
    let session = AgentSession {
        id: "persist-sess-1".to_string(),
        title: Some("Persisted Session".to_string()),
        app_ids: vec![app.id.clone()],
        messages: vec![
            ChatMessage {
                role: ChatRole::User,
                content: Some("check order 7".to_string()),
                tool_calls: vec![],
                tool_call_id: None,
                name: None,
            },
            ChatMessage {
                role: ChatRole::Assistant,
                content: Some("Order 7 is delivered".to_string()),
                tool_calls: vec![],
                tool_call_id: None,
                name: None,
            },
        ],
        created_at: ts(200),
        updated_at: ts(210),
    };
    let run = AgentRun {
        id: "persist-run-1".to_string(),
        session_id: session.id.clone(),
        prompt: "check order 7".to_string(),
        app_ids: vec![app.id.clone()],
        status: RunStatus::Completed,
        final_response: Some("Order 7 is delivered".to_string()),
        tool_calls: vec![ToolCallRecord {
            call_id: "persist-call-1".to_string(),
            app_id: app.id.clone(),
            app_slug: app.slug.clone(),
            tool_name: tool.name.clone(),
            protocol: Protocol::Http,
            arguments: json!({ "id": "7", "large": u64::MAX }),
            output: Some(json!({ "status": "delivered", "items": [1, 2, 3] })),
            error: None,
            success: true,
            duration_ms: 42,
            timestamp: ts(205),
        }],
        error: None,
        created_at: ts(201),
        completed_at: Some(ts(209)),
    };

    {
        let repo = SurrealRepository::connect(&cfg).await.unwrap();
        repo.create_app(&app).await.unwrap();
        repo.replace_app_tools(&app.id, std::slice::from_ref(&tool))
            .await
            .unwrap();
        repo.create_session(&session).await.unwrap();
        repo.create_run(&run).await.unwrap();
        // Shut down and drop to release the embedded SurrealKV LOCK before reopening.
        repo.shutdown().await.unwrap();
        drop(repo);
    }

    let reopened = SurrealRepository::connect(&cfg).await.unwrap();
    assert_eq!(reopened.get_app(&app.id).await.unwrap(), Some(app.clone()));
    assert_eq!(
        reopened.get_app(&app.slug).await.unwrap(),
        Some(app.clone())
    );
    assert_eq!(reopened.list_app_tools(&app.id).await.unwrap(), vec![tool]);
    assert_eq!(
        reopened.get_session(&session.id).await.unwrap(),
        Some(session)
    );
    assert_eq!(reopened.get_run(&run.id).await.unwrap(), Some(run));
    reopened.shutdown().await.unwrap();
}

#[test]
fn grpc_tool_metadata_deserializes_legacy_rows_without_is_server_streaming() {
    let legacy_json = r#"{
        "kind": "grpc",
        "service": "pkg.Service",
        "method": "GetItem",
        "input_type": "pkg.GetItemRequest",
        "output_type": "pkg.GetItemResponse"
    }"#;
    let parsed: ToolMetadata = serde_json::from_str(legacy_json).unwrap();
    assert_eq!(
        parsed,
        ToolMetadata::Grpc {
            service: "pkg.Service".to_string(),
            method: "GetItem".to_string(),
            input_type: "pkg.GetItemRequest".to_string(),
            output_type: "pkg.GetItemResponse".to_string(),
            is_server_streaming: false,
        }
    );
}
