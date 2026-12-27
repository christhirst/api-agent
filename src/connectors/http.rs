//! HTTP / OpenAPI 3.x connector.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, RequestBuilder};
use serde_json::{Map, Value, json};

use crate::domain::{
    AppProtocolConfig, AuthConfig, DiscoveredTool, HttpAppConfig, HttpOperationDef, ManagedApp,
    Protocol, ToolExecutionResult, ToolMetadata,
};
use crate::error::{AppError, AppResult};
use crate::traits::Connector;

const DEFAULT_TIMEOUT_SECS: u64 = 30;
const MAX_REF_DEPTH: usize = 16;

#[derive(Clone)]
pub struct HttpConnector {
    client: reqwest::Client,
}

impl Default for HttpConnector {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpConnector {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self { client }
    }

    fn http_config(app: &ManagedApp) -> AppResult<&HttpAppConfig> {
        match &app.config {
            AppProtocolConfig::Http(cfg) => Ok(cfg),
            other => Err(AppError::BadRequest(format!(
                "expected http app config for '{}', got {}",
                app.slug,
                other.protocol()
            ))),
        }
    }

    fn timeout_duration(cfg: &HttpAppConfig) -> Duration {
        Duration::from_secs(cfg.timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS))
    }

    fn apply_auth_and_headers(
        mut req: RequestBuilder,
        auth: Option<&AuthConfig>,
        headers: &BTreeMap<String, String>,
    ) -> AppResult<RequestBuilder> {
        let mut header_map = HeaderMap::new();
        for (k, v) in headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| AppError::BadRequest(format!("invalid header name '{k}': {e}")))?;
            let value = HeaderValue::from_str(v).map_err(|e| {
                AppError::BadRequest(format!("invalid header value for '{k}': {e}"))
            })?;
            header_map.insert(name, value);
        }

        if let Some(auth) = auth {
            match auth {
                AuthConfig::Bearer { token } => {
                    let val = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|e| {
                        AppError::BadRequest(format!("invalid bearer token header: {e}"))
                    })?;
                    header_map.insert(AUTHORIZATION, val);
                }
                AuthConfig::ApiKey {
                    header,
                    key,
                    prefix,
                } => {
                    let name = HeaderName::from_bytes(header.as_bytes()).map_err(|e| {
                        AppError::BadRequest(format!("invalid api_key header name '{header}': {e}"))
                    })?;
                    let raw = match prefix.as_deref().map(str::trim).filter(|p| !p.is_empty()) {
                        Some(p) => format!("{p} {key}"),
                        None => key.clone(),
                    };
                    let val = HeaderValue::from_str(&raw).map_err(|e| {
                        AppError::BadRequest(format!(
                            "invalid api_key header value for '{header}': {e}"
                        ))
                    })?;
                    header_map.insert(name, val);
                }
                AuthConfig::Basic { username, password } => {
                    req = req.basic_auth(username, Some(password));
                }
            }
        }

        Ok(req.headers(header_map))
    }

    async fn fetch_openapi_spec(&self, cfg: &HttpAppConfig, url: &str) -> AppResult<Value> {
        let resolved_url = if url.starts_with("http://") || url.starts_with("https://") {
            url.to_string()
        } else {
            join_url(&cfg.base_url, url)
        };

        let req = self
            .client
            .get(&resolved_url)
            .timeout(Self::timeout_duration(cfg));
        let req = Self::apply_auth_and_headers(req, cfg.auth.as_ref(), &cfg.default_headers)?;

        let resp = req.send().await.map_err(|e| {
            AppError::Connector(format!(
                "failed to fetch OpenAPI spec from '{resolved_url}': {e}"
            ))
        })?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| {
            AppError::Connector(format!(
                "failed to read OpenAPI spec body from '{resolved_url}': {e}"
            ))
        })?;

        if !status.is_success() {
            return Err(AppError::Connector(format!(
                "OpenAPI spec request to '{resolved_url}' returned HTTP {status}: {}",
                truncate(&text, 256)
            )));
        }

        serde_json::from_str(&text).map_err(|e| {
            AppError::Connector(format!(
                "failed to parse OpenAPI JSON from '{resolved_url}': {e}"
            ))
        })
    }

    fn raw_request_tool(app: &ManagedApp) -> DiscoveredTool {
        let name = "http_request".to_string();
        DiscoveredTool {
            id: format!("{}:{name}", app.id),
            app_id: app.id.clone(),
            app_slug: app.slug.clone(),
            name: name.clone(),
            qualified_name: format!("{}__{name}", app.slug),
            description: "Send a raw HTTP request to this application's base URL.".to_string(),
            protocol: Protocol::Http,
            input_schema: json!({
                "type": "object",
                "properties": {
                    "method": {
                        "type": "string",
                        "description": "HTTP method (GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS)",
                        "default": "GET"
                    },
                    "path": {
                        "type": "string",
                        "description": "Request path relative to base_url (e.g. /users/123)",
                        "default": "/"
                    },
                    "query": {
                        "type": "object",
                        "description": "Optional query parameters",
                        "additionalProperties": true
                    },
                    "headers": {
                        "type": "object",
                        "description": "Optional per-request headers",
                        "additionalProperties": { "type": "string" }
                    },
                    "body": {
                        "description": "Optional JSON request body"
                    }
                },
                "required": ["method", "path"]
            }),
            metadata: ToolMetadata::Http {
                method: "ANY".to_string(),
                path_template: "/".to_string(),
                path_params: Vec::new(),
                query_params: Vec::new(),
                has_body: true,
                is_raw: true,
            },
            updated_at: Utc::now(),
        }
    }

    fn manual_op_tool(
        app: &ManagedApp,
        op: &HttpOperationDef,
        seen_names: &mut HashSet<String>,
    ) -> DiscoveredTool {
        let base_name = sanitize_identifier(&op.name);
        let name = unique_name(
            if base_name.is_empty() {
                "operation"
            } else {
                &base_name
            },
            seen_names,
        );
        let method = op.method.trim().to_ascii_uppercase();
        let path_params = extract_path_placeholders(&op.path_template);
        let path_set: HashSet<&str> = path_params.iter().map(String::as_str).collect();
        let has_body = matches!(method.as_str(), "POST" | "PUT" | "PATCH");

        let query_params = if !has_body {
            op.input_schema
                .get("properties")
                .and_then(Value::as_object)
                .map(|props| {
                    props
                        .keys()
                        .filter(|k| !path_set.contains(k.as_str()))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };

        DiscoveredTool {
            id: format!("{}:{name}", app.id),
            app_id: app.id.clone(),
            app_slug: app.slug.clone(),
            name: name.clone(),
            qualified_name: format!("{}__{name}", app.slug),
            description: op.description.clone(),
            protocol: Protocol::Http,
            input_schema: op.input_schema.clone(),
            metadata: ToolMetadata::Http {
                method,
                path_template: op.path_template.clone(),
                path_params,
                query_params,
                has_body,
                is_raw: false,
            },
            updated_at: Utc::now(),
        }
    }
}

#[async_trait]
impl Connector for HttpConnector {
    fn protocol(&self) -> Protocol {
        Protocol::Http
    }

    async fn discover_tools(&self, app: &ManagedApp) -> AppResult<Vec<DiscoveredTool>> {
        let cfg = Self::http_config(app)?;
        let mut tools = Vec::new();
        let mut seen_names = HashSet::new();

        if let Some(openapi_url) = cfg.openapi_url.as_deref().filter(|s| !s.trim().is_empty()) {
            let spec = self.fetch_openapi_spec(cfg, openapi_url).await?;
            tools.extend(parse_openapi_tools(app, &spec, &mut seen_names)?);
        }

        if let Some(spec) = &cfg.openapi_spec {
            tools.extend(parse_openapi_tools(app, spec, &mut seen_names)?);
        }

        for op in &cfg.operations {
            tools.push(Self::manual_op_tool(app, op, &mut seen_names));
        }

        if cfg.allow_raw_request || tools.is_empty() {
            let raw = Self::raw_request_tool(app);
            if seen_names.insert(raw.name.clone()) {
                tools.push(raw);
            }
        }

        Ok(tools)
    }

    async fn invoke(
        &self,
        app: &ManagedApp,
        tool: &DiscoveredTool,
        arguments: Value,
    ) -> AppResult<ToolExecutionResult> {
        let cfg = Self::http_config(app)?;
        let args = match arguments {
            Value::Null => Map::new(),
            Value::Object(m) => m,
            other => {
                return Err(AppError::BadRequest(format!(
                    "HTTP tool '{}' expects a JSON object argument, got {}",
                    tool.name, other
                )));
            }
        };

        let ToolMetadata::Http {
            method,
            path_template,
            path_params,
            query_params,
            has_body,
            is_raw,
        } = &tool.metadata
        else {
            return Err(AppError::BadRequest(format!(
                "tool '{}' does not have HTTP metadata",
                tool.name
            )));
        };

        let mut merged_headers = cfg.default_headers.clone();
        let (http_method, url, query_pairs, json_body) = if *is_raw {
            let m_str = args
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or("GET")
                .trim()
                .to_ascii_uppercase();
            let http_method = Method::from_bytes(m_str.as_bytes())
                .map_err(|e| AppError::BadRequest(format!("invalid HTTP method '{m_str}': {e}")))?;
            let path = args.get("path").and_then(Value::as_str).unwrap_or("/");
            let url = join_url(&cfg.base_url, path);

            let mut qp = Vec::new();
            if let Some(qobj) = args.get("query").and_then(Value::as_object) {
                for (k, v) in qobj {
                    push_query_value(&mut qp, k, v);
                }
            }
            if let Some(hobj) = args.get("headers").and_then(Value::as_object) {
                for (k, v) in hobj {
                    if let Some(s) = v.as_str() {
                        merged_headers.insert(k.clone(), s.to_string());
                    }
                }
            }
            let body = args.get("body").cloned().filter(|v| !v.is_null());
            (http_method, url, qp, body)
        } else {
            let http_method = Method::from_bytes(method.as_bytes()).map_err(|e| {
                AppError::BadRequest(format!("invalid HTTP method '{method}': {e}"))
            })?;

            // Substitute path parameters with percent-encoding.
            let mut resolved_path = path_template.clone();
            let mut all_path_params: Vec<String> = path_params.clone();
            for p in extract_path_placeholders(path_template) {
                if !all_path_params.contains(&p) {
                    all_path_params.push(p);
                }
            }
            for param in &all_path_params {
                let placeholder = format!("{{{param}}}");
                if resolved_path.contains(&placeholder) {
                    let val = args.get(param).ok_or_else(|| {
                        AppError::BadRequest(format!(
                            "missing required path parameter '{param}' for tool '{}'",
                            tool.name
                        ))
                    })?;
                    let encoded = encode_path_segment(&value_to_string(val));
                    resolved_path = resolved_path.replace(&placeholder, &encoded);
                }
            }

            let url = join_url(&cfg.base_url, &resolved_path);

            let mut qp = Vec::new();
            for q in query_params {
                if let Some(val) = args.get(q) {
                    push_query_value(&mut qp, q, val);
                }
            }

            let body = if *has_body {
                let path_set: HashSet<&str> = all_path_params.iter().map(String::as_str).collect();
                let query_set: HashSet<&str> = query_params.iter().map(String::as_str).collect();

                let mut remaining = Map::new();
                for (k, v) in &args {
                    if !path_set.contains(k.as_str()) && !query_set.contains(k.as_str()) {
                        remaining.insert(k.clone(), v.clone());
                    }
                }

                // If caller passed `{ "body": <value> }` and "body" isn't a declared top-level
                // body field property, unwrap it cleanly.
                let body_is_declared = tool
                    .input_schema
                    .get("properties")
                    .and_then(Value::as_object)
                    .map(|props| props.contains_key("body") && props.len() > 1)
                    .unwrap_or(false);

                if remaining.is_empty() {
                    None
                } else if remaining.len() == 1
                    && remaining.contains_key("body")
                    && !body_is_declared
                {
                    remaining.remove("body").filter(|v| !v.is_null())
                } else {
                    Some(Value::Object(remaining))
                }
            } else {
                None
            };

            (http_method, url, qp, body)
        };

        let final_url = if query_pairs.is_empty() {
            url
        } else {
            let encoded = serde_urlencoded::to_string(&query_pairs).map_err(|e| {
                AppError::BadRequest(format!("failed to encode query parameters: {e}"))
            })?;
            let sep = if url.contains('?') { '&' } else { '?' };
            format!("{url}{sep}{encoded}")
        };

        let mut req = self
            .client
            .request(http_method, &final_url)
            .timeout(Self::timeout_duration(cfg));
        if let Some(body) = json_body {
            req = req.json(&body);
        }
        req = Self::apply_auth_and_headers(req, cfg.auth.as_ref(), &merged_headers)?;

        let resp = req.send().await.map_err(|e| {
            AppError::Connector(format!("HTTP request to '{final_url}' failed: {e}"))
        })?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| {
            AppError::Connector(format!(
                "failed to read HTTP response from '{final_url}': {e}"
            ))
        })?;

        let parsed_body = if text.trim().is_empty() {
            Value::Null
        } else {
            serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text))
        };

        let is_error = !status.is_success();
        let error = if is_error {
            Some(match status.canonical_reason() {
                Some(reason) => format!("HTTP {} {reason}", status.as_u16()),
                None => format!("HTTP {}", status.as_u16()),
            })
        } else {
            None
        };

        Ok(ToolExecutionResult {
            output: json!({
                "status": status.as_u16(),
                "ok": status.is_success(),
                "body": parsed_body,
            }),
            is_error,
            error,
        })
    }
}

fn parse_openapi_tools(
    app: &ManagedApp,
    root: &Value,
    seen_names: &mut HashSet<String>,
) -> AppResult<Vec<DiscoveredTool>> {
    let Some(paths) = root.get("paths").and_then(Value::as_object) else {
        return Ok(Vec::new());
    };

    let mut tools = Vec::new();
    let http_methods = ["get", "post", "put", "patch", "delete", "head", "options"];

    for (path_template, raw_path_item) in paths {
        let mut visiting = HashSet::new();
        let path_item = resolve_ref(root, raw_path_item, &mut visiting, 0);
        let Some(path_obj) = path_item.as_object() else {
            continue;
        };

        let path_level_params = path_obj
            .get("parameters")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        for method in http_methods {
            let Some(op_val) = path_obj.get(method) else {
                continue;
            };
            let Some(op_obj) = op_val.as_object() else {
                continue;
            };

            let raw_name = op_obj
                .get("operationId")
                .and_then(Value::as_str)
                .map(sanitize_identifier)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| sanitize_identifier(&format!("{method}_{path_template}")));
            let name = unique_name(&raw_name, seen_names);

            let summary = op_obj.get("summary").and_then(Value::as_str).unwrap_or("");
            let desc = op_obj
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("");
            let description = match (summary.trim(), desc.trim()) {
                ("", "") => format!("{} {path_template}", method.to_ascii_uppercase()),
                (s, "") => s.to_string(),
                ("", d) => d.to_string(),
                (s, d) if s == d => s.to_string(),
                (s, d) => format!("{s} — {d}"),
            };

            // Merge path-level and operation-level parameters (operation overrides by (in, name)).
            let mut merged_params: Vec<Value> = Vec::new();
            let mut param_positions: BTreeMap<(String, String), usize> = BTreeMap::new();
            let op_params = op_obj
                .get("parameters")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for p in path_level_params.iter().chain(op_params.iter()) {
                let mut pv = HashSet::new();
                let resolved = resolve_ref(root, p, &mut pv, 0);
                let Some(pobj) = resolved.as_object() else {
                    continue;
                };
                let (Some(pin), Some(pname)) = (
                    pobj.get("in").and_then(Value::as_str),
                    pobj.get("name").and_then(Value::as_str),
                ) else {
                    continue;
                };
                let key = (pin.to_string(), pname.to_string());
                if let Some(&idx) = param_positions.get(&key) {
                    merged_params[idx] = resolved;
                } else {
                    param_positions.insert(key, merged_params.len());
                    merged_params.push(resolved);
                }
            }

            let mut properties = Map::new();
            let mut required: Vec<String> = Vec::new();
            let mut path_params: Vec<String> = extract_path_placeholders(path_template);
            let mut query_params: Vec<String> = Vec::new();

            for param in &merged_params {
                let Some(pobj) = param.as_object() else {
                    continue;
                };
                let pin = pobj.get("in").and_then(Value::as_str).unwrap_or("");
                let Some(pname) = pobj.get("name").and_then(Value::as_str) else {
                    continue;
                };
                if pin != "path" && pin != "query" {
                    continue;
                }

                let mut schema = pobj
                    .get("schema")
                    .map(|s| {
                        let mut v = HashSet::new();
                        resolve_schema(root, s, &mut v, 0)
                    })
                    .unwrap_or_else(|| json!({ "type": "string" }));
                if let (Some(pdesc), Some(sobj)) = (
                    pobj.get("description").and_then(Value::as_str),
                    schema.as_object_mut(),
                ) {
                    sobj.entry("description")
                        .or_insert_with(|| Value::String(pdesc.to_string()));
                }

                let is_req = pin == "path"
                    || pobj
                        .get("required")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);

                if pin == "path" {
                    if !path_params.contains(&pname.to_string()) {
                        path_params.push(pname.to_string());
                    }
                } else if !query_params.contains(&pname.to_string()) {
                    query_params.push(pname.to_string());
                }

                properties.insert(pname.to_string(), schema);
                if is_req && !required.contains(&pname.to_string()) {
                    required.push(pname.to_string());
                }
            }

            // Ensure any `{param}` in the template is present in the schema.
            for p in &path_params {
                if !properties.contains_key(p) {
                    properties.insert(p.clone(), json!({ "type": "string" }));
                }
                if !required.contains(p) {
                    required.push(p.clone());
                }
            }

            // Parse requestBody schema if present.
            let mut has_body = matches!(method, "post" | "put" | "patch");
            if let Some(raw_rb) = op_obj.get("requestBody") {
                has_body = true;
                let mut rb_visit = HashSet::new();
                let rb = resolve_ref(root, raw_rb, &mut rb_visit, 0);
                if let Some(content) = rb.get("content").and_then(Value::as_object) {
                    let media = content
                        .get("application/json")
                        .or_else(|| {
                            content
                                .iter()
                                .find(|(k, _)| k.contains("json"))
                                .map(|(_, v)| v)
                        })
                        .or_else(|| content.values().next());
                    if let Some(raw_schema) = media.and_then(|m| m.get("schema")) {
                        let mut sv = HashSet::new();
                        let body_schema = resolve_schema(root, raw_schema, &mut sv, 0);
                        let rb_required =
                            rb.get("required").and_then(Value::as_bool).unwrap_or(false);

                        let can_flatten = body_schema
                            .get("properties")
                            .and_then(Value::as_object)
                            .map(|bprops| {
                                !bprops.is_empty()
                                    && bprops.keys().all(|k| !properties.contains_key(k))
                            })
                            .unwrap_or(false);

                        if can_flatten {
                            if let Some(bprops) =
                                body_schema.get("properties").and_then(Value::as_object)
                            {
                                for (k, v) in bprops {
                                    properties.insert(k.clone(), v.clone());
                                }
                            }
                            if let Some(breq) =
                                body_schema.get("required").and_then(Value::as_array)
                            {
                                for r in breq.iter().filter_map(Value::as_str) {
                                    if !required.contains(&r.to_string()) {
                                        required.push(r.to_string());
                                    }
                                }
                            }
                        } else {
                            properties.insert("body".to_string(), body_schema);
                            if rb_required && !required.contains(&"body".to_string()) {
                                required.push("body".to_string());
                            }
                        }
                    }
                }
            }

            let mut input_schema = Map::new();
            input_schema.insert("type".to_string(), Value::String("object".to_string()));
            input_schema.insert("properties".to_string(), Value::Object(properties));
            if !required.is_empty() {
                input_schema.insert(
                    "required".to_string(),
                    Value::Array(required.into_iter().map(Value::String).collect()),
                );
            }

            tools.push(DiscoveredTool {
                id: format!("{}:{name}", app.id),
                app_id: app.id.clone(),
                app_slug: app.slug.clone(),
                name: name.clone(),
                qualified_name: format!("{}__{name}", app.slug),
                description,
                protocol: Protocol::Http,
                input_schema: Value::Object(input_schema),
                metadata: ToolMetadata::Http {
                    method: method.to_ascii_uppercase(),
                    path_template: path_template.clone(),
                    path_params,
                    query_params,
                    has_body,
                    is_raw: false,
                },
                updated_at: Utc::now(),
            });
        }
    }

    Ok(tools)
}

fn lookup_json_pointer<'a>(root: &'a Value, pointer: &str) -> Option<&'a Value> {
    let path = pointer.strip_prefix("#/")?;
    let mut curr = root;
    for raw_seg in path.split('/') {
        let seg = raw_seg.replace("~1", "/").replace("~0", "~");
        curr = curr.get(&seg)?;
    }
    Some(curr)
}

fn resolve_ref(root: &Value, value: &Value, visiting: &mut HashSet<String>, depth: usize) -> Value {
    if depth >= MAX_REF_DEPTH {
        return json!({ "type": "object" });
    }
    let Some(ref_str) = value.get("$ref").and_then(Value::as_str) else {
        return value.clone();
    };
    if !visiting.insert(ref_str.to_string()) {
        return json!({ "type": "object" });
    }
    let resolved = match lookup_json_pointer(root, ref_str) {
        Some(target) => resolve_ref(root, target, visiting, depth + 1),
        None => json!({ "type": "object" }),
    };
    visiting.remove(ref_str);
    resolved
}

fn resolve_schema(
    root: &Value,
    value: &Value,
    visiting: &mut HashSet<String>,
    depth: usize,
) -> Value {
    if depth >= MAX_REF_DEPTH {
        return json!({ "type": "object" });
    }

    if let Some(ref_str) = value.get("$ref").and_then(Value::as_str) {
        if !visiting.insert(ref_str.to_string()) {
            return json!({ "type": "object" });
        }
        let resolved = match lookup_json_pointer(root, ref_str) {
            Some(target) => resolve_schema(root, target, visiting, depth + 1),
            None => json!({ "type": "object" }),
        };
        visiting.remove(ref_str);
        return resolved;
    }

    let Some(obj) = value.as_object() else {
        return value.clone();
    };

    // Merge `allOf` subschemas into a single object schema when possible.
    if let Some(all_of) = obj.get("allOf").and_then(Value::as_array) {
        let mut merged_props = Map::new();
        let mut merged_req: Vec<String> = Vec::new();
        let mut description = obj
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string);
        for sub in all_of {
            let rs = resolve_schema(root, sub, visiting, depth + 1);
            if description.is_none() {
                description = rs
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
            if let Some(props) = rs.get("properties").and_then(Value::as_object) {
                for (k, v) in props {
                    merged_props.insert(k.clone(), v.clone());
                }
            }
            if let Some(req) = rs.get("required").and_then(Value::as_array) {
                for r in req.iter().filter_map(Value::as_str) {
                    if !merged_req.contains(&r.to_string()) {
                        merged_req.push(r.to_string());
                    }
                }
            }
        }
        let mut out = Map::new();
        out.insert("type".to_string(), Value::String("object".to_string()));
        out.insert("properties".to_string(), Value::Object(merged_props));
        if !merged_req.is_empty() {
            out.insert(
                "required".to_string(),
                Value::Array(merged_req.into_iter().map(Value::String).collect()),
            );
        }
        if let Some(d) = description {
            out.insert("description".to_string(), Value::String(d));
        }
        return Value::Object(out);
    }

    let mut out = Map::new();
    for (k, v) in obj {
        let new_v = match k.as_str() {
            "properties" => {
                if let Some(props) = v.as_object() {
                    let mut m = Map::new();
                    for (pk, pv) in props {
                        m.insert(pk.clone(), resolve_schema(root, pv, visiting, depth + 1));
                    }
                    Value::Object(m)
                } else {
                    v.clone()
                }
            }
            "items" => resolve_schema(root, v, visiting, depth + 1),
            "additionalProperties" if v.is_object() => resolve_schema(root, v, visiting, depth + 1),
            "oneOf" | "anyOf" => {
                if let Some(arr) = v.as_array() {
                    Value::Array(
                        arr.iter()
                            .map(|sub| resolve_schema(root, sub, visiting, depth + 1))
                            .collect(),
                    )
                } else {
                    v.clone()
                }
            }
            _ => v.clone(),
        };
        out.insert(k.clone(), new_v);
    }
    Value::Object(out)
}

fn extract_path_placeholders(template: &str) -> Vec<String> {
    let mut params = Vec::new();
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        let after = &rest[start + 1..];
        let Some(end) = after.find('}') else {
            break;
        };
        let name = after[..end].trim();
        if !name.is_empty() && !params.contains(&name.to_string()) {
            params.push(name.to_string());
        }
        rest = &after[end + 1..];
    }
    params
}

fn join_url(base: &str, path: &str) -> String {
    let base = base.trim_end_matches('/');
    if path.is_empty() {
        return base.to_string();
    }
    if path.starts_with('/') {
        format!("{base}{path}")
    } else {
        format!("{base}/{path}")
    }
}

fn encode_path_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(hex_upper(byte >> 4));
            out.push(hex_upper(byte & 0x0f));
        }
    }
    out
}

fn hex_upper(n: u8) -> char {
    match n {
        0..=9 => (b'0' + n) as char,
        10..=15 => (b'A' + (n - 10)) as char,
        _ => '0',
    }
}

fn value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn push_query_value(pairs: &mut Vec<(String, String)>, key: &str, val: &Value) {
    match val {
        Value::Null => {}
        Value::Array(items) => {
            for item in items {
                if !item.is_null() {
                    pairs.push((key.to_string(), value_to_string(item)));
                }
            }
        }
        other => pairs.push((key.to_string(), value_to_string(other))),
    }
}

fn sanitize_identifier(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_us = false;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_us = false;
        } else if ch == '-' || ch == '_' {
            if !prev_us && !out.is_empty() {
                out.push('_');
                prev_us = true;
            }
        } else if !prev_us && !out.is_empty() {
            out.push('_');
            prev_us = true;
        }
    }
    out.trim_matches('_').to_string()
}

fn unique_name(base: &str, seen: &mut HashSet<String>) -> String {
    let base = if base.is_empty() { "operation" } else { base };
    if seen.insert(base.to_string()) {
        return base.to_string();
    }
    let mut idx = 2usize;
    loop {
        let candidate = format!("{base}_{idx}");
        if seen.insert(candidate.clone()) {
            return candidate;
        }
        idx += 1;
    }
}

fn truncate(s: &str, max_len: usize) -> &str {
    if s.len() <= max_len {
        return s;
    }
    let mut end = max_len;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}
