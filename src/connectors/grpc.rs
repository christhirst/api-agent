//! gRPC dynamic connector supporting Server Reflection (v1 with v1alpha fallback)
//! and inline FileDescriptorSet descriptors.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use prost::Message as _;
use prost_reflect::{
    DescriptorPool, DynamicMessage, FieldDescriptor, Kind, MessageDescriptor, SerializeOptions,
};
use prost_types::FileDescriptorProto;
use serde_json::{Map, Value, json};
use tokio::sync::{RwLock, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::client::Grpc;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::metadata::{Ascii, MetadataKey, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status};
use tonic_reflection::pb::v1::server_reflection_client::ServerReflectionClient as ReflectionV1Client;
use tonic_reflection::pb::v1::{
    ServerReflectionRequest as V1Req, server_reflection_request::MessageRequest as V1MsgReq,
    server_reflection_response::MessageResponse as V1MsgResp,
};
use tonic_reflection::pb::v1alpha::server_reflection_client::ServerReflectionClient as ReflectionV1AlphaClient;
use tonic_reflection::pb::v1alpha::{
    ServerReflectionRequest as V1AlphaReq,
    server_reflection_request::MessageRequest as V1AlphaMsgReq,
    server_reflection_response::MessageResponse as V1AlphaMsgResp,
};

use crate::domain::{
    AppProtocolConfig, AuthConfig, DiscoveredTool, GrpcAppConfig, ManagedApp, Protocol,
    ToolExecutionResult, ToolMetadata,
};
use crate::error::{AppError, AppResult};
use crate::traits::Connector;

const DEFAULT_TIMEOUT_SECS: u64 = 30;
const MAX_CONNECT_TIMEOUT_SECS: u64 = 15;
const MAX_SCHEMA_DEPTH: usize = 8;
const MAX_SERVER_STREAM_FRAMES: usize = 200;
const MAX_GRPC_DECODING_MESSAGE_SIZE: usize = 16 * 1024 * 1024;

#[derive(Clone, Default)]
pub struct GrpcConnector {
    pool_cache: Arc<RwLock<HashMap<String, DescriptorPool>>>,
}

impl GrpcConnector {
    pub fn new() -> Self {
        Self::default()
    }

    fn grpc_config(app: &ManagedApp) -> AppResult<&GrpcAppConfig> {
        match &app.config {
            AppProtocolConfig::Grpc(cfg) => Ok(cfg),
            other => Err(AppError::BadRequest(format!(
                "expected grpc app config for '{}', got {}",
                app.slug,
                other.protocol()
            ))),
        }
    }

    fn cache_key(app: &ManagedApp, cfg: &GrpcAppConfig) -> String {
        format!(
            "{}|{}|{}",
            app.id,
            cfg.endpoint,
            cfg.descriptor_set_base64.as_deref().unwrap_or("")
        )
    }

    fn timeout_duration(cfg: &GrpcAppConfig) -> Duration {
        Duration::from_secs(cfg.timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS))
    }

    fn connect_timeout_duration(cfg: &GrpcAppConfig) -> Duration {
        Duration::from_secs(MAX_CONNECT_TIMEOUT_SECS).min(Self::timeout_duration(cfg))
    }

    async fn connect_channel(cfg: &GrpcAppConfig) -> AppResult<Channel> {
        let uri = normalize_endpoint(&cfg.endpoint, cfg.use_tls);
        let timeout = Self::timeout_duration(cfg);
        let connect_timeout = Self::connect_timeout_duration(cfg);
        let mut endpoint = Endpoint::from_shared(uri.clone())
            .map_err(|e| AppError::BadRequest(format!("invalid gRPC endpoint '{uri}': {e}")))?
            .connect_timeout(connect_timeout)
            .timeout(timeout);

        if cfg.use_tls || uri.starts_with("https://") {
            let tls = ClientTlsConfig::new().with_webpki_roots();
            endpoint = endpoint.tls_config(tls).map_err(|e| {
                AppError::Connector(format!("failed to configure TLS for '{uri}': {e}"))
            })?;
        }

        endpoint.connect().await.map_err(|e| {
            AppError::Connector(format!("failed to connect to gRPC endpoint '{uri}': {e}"))
        })
    }

    fn apply_metadata<T>(req: &mut Request<T>, cfg: &GrpcAppConfig) -> AppResult<()> {
        let meta = req.metadata_mut();
        for (k, v) in &cfg.default_metadata {
            let key_lower = k.trim().to_ascii_lowercase();
            let key = MetadataKey::<Ascii>::from_bytes(key_lower.as_bytes()).map_err(|e| {
                AppError::BadRequest(format!("invalid gRPC metadata key '{k}': {e}"))
            })?;
            let val = MetadataValue::try_from(v.as_str()).map_err(|e| {
                AppError::BadRequest(format!("invalid gRPC metadata value for '{k}': {e}"))
            })?;
            meta.insert(key, val);
        }

        if let Some(auth) = &cfg.auth {
            match auth {
                AuthConfig::Bearer { token } => {
                    let val = MetadataValue::try_from(format!("Bearer {token}").as_str()).map_err(
                        |e| AppError::BadRequest(format!("invalid bearer metadata value: {e}")),
                    )?;
                    meta.insert("authorization", val);
                }
                AuthConfig::ApiKey {
                    header,
                    key,
                    prefix,
                } => {
                    let key_lower = header.trim().to_ascii_lowercase();
                    let mkey =
                        MetadataKey::<Ascii>::from_bytes(key_lower.as_bytes()).map_err(|e| {
                            AppError::BadRequest(format!(
                                "invalid gRPC api_key metadata key '{header}': {e}"
                            ))
                        })?;
                    let raw = match prefix.as_deref().map(str::trim).filter(|p| !p.is_empty()) {
                        Some(p) => format!("{p} {key}"),
                        None => key.clone(),
                    };
                    let val = MetadataValue::try_from(raw.as_str()).map_err(|e| {
                        AppError::BadRequest(format!(
                            "invalid gRPC api_key metadata value for '{header}': {e}"
                        ))
                    })?;
                    meta.insert(mkey, val);
                }
                AuthConfig::Basic { username, password } => {
                    let encoded = BASE64.encode(format!("{username}:{password}"));
                    let val = MetadataValue::try_from(format!("Basic {encoded}").as_str())
                        .map_err(|e| {
                            AppError::BadRequest(format!("invalid basic auth metadata value: {e}"))
                        })?;
                    meta.insert("authorization", val);
                }
            }
        }

        Ok(())
    }

    async fn load_pool(&self, app: &ManagedApp, cfg: &GrpcAppConfig) -> AppResult<DescriptorPool> {
        let pool = if let Some(b64) = cfg
            .descriptor_set_base64
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let bytes = BASE64
                .decode(b64)
                .map_err(|e| AppError::BadRequest(format!("invalid descriptor_set_base64: {e}")))?;
            DescriptorPool::decode(bytes.as_slice()).map_err(|e| {
                AppError::BadRequest(format!("failed to decode FileDescriptorSet: {e}"))
            })?
        } else if cfg.use_reflection {
            let channel = Self::connect_channel(cfg).await?;
            fetch_reflection_pool(channel, cfg).await?
        } else {
            return Err(AppError::BadRequest(format!(
                "gRPC app '{}' requires either descriptor_set_base64 or use_reflection=true",
                app.slug
            )));
        };

        let key = Self::cache_key(app, cfg);
        self.pool_cache.write().await.insert(key, pool.clone());
        Ok(pool)
    }

    async fn get_or_load_pool(
        &self,
        app: &ManagedApp,
        cfg: &GrpcAppConfig,
    ) -> AppResult<DescriptorPool> {
        let key = Self::cache_key(app, cfg);
        if let Some(pool) = self.pool_cache.read().await.get(&key).cloned() {
            return Ok(pool);
        }
        self.load_pool(app, cfg).await
    }
}

#[async_trait]
impl Connector for GrpcConnector {
    fn protocol(&self) -> Protocol {
        Protocol::Grpc
    }

    async fn discover_tools(&self, app: &ManagedApp) -> AppResult<Vec<DiscoveredTool>> {
        let cfg = Self::grpc_config(app)?;
        let pool = self.load_pool(app, cfg).await?;
        let comments = ProtoCommentMap::from_pool(&pool);

        // Detect short service name collisions so tool names stay unambiguous.
        let mut short_counts: HashMap<String, usize> = HashMap::new();
        for service in pool.services() {
            if is_reflection_service(service.full_name()) {
                continue;
            }
            *short_counts.entry(service.name().to_string()).or_insert(0) += 1;
        }

        let mut tools = Vec::new();
        for service in pool.services() {
            let full_service = service.full_name();
            if is_reflection_service(full_service) {
                continue;
            }
            let service_label = if short_counts.get(service.name()).copied().unwrap_or(0) > 1 {
                full_service.replace('.', "_")
            } else {
                service.name().to_string()
            };
            let service_comment = comments.get(service.parent_file().name(), service.path());

            for method in service.methods() {
                // Expose unary and server-streaming RPCs; skip client-streaming and bidi-streaming.
                if method.is_client_streaming() {
                    continue;
                }
                let is_server_streaming = method.is_server_streaming();

                let input_desc = method.input();
                let output_desc = method.output();
                let mut ancestors = HashSet::new();
                let input_schema =
                    message_to_json_schema(&input_desc, &comments, &mut ancestors, 0);

                let rpc_kind = if is_server_streaming {
                    "server-streaming"
                } else {
                    "unary"
                };
                let return_sig = if is_server_streaming {
                    format!("stream {}", output_desc.full_name())
                } else {
                    output_desc.full_name().to_string()
                };
                let fallback_desc = format!(
                    "gRPC {rpc_kind} RPC {full_service}/{} ({} -> {return_sig})",
                    method.name(),
                    input_desc.full_name(),
                );
                let method_comment = comments.get(method.parent_file().name(), method.path());
                let description = match (method_comment, service_comment) {
                    (Some(mc), _) => {
                        format!(
                            "{mc} (gRPC {rpc_kind} RPC {full_service}/{})",
                            method.name()
                        )
                    }
                    (None, Some(sc)) => format!("{sc} — {fallback_desc}"),
                    (None, None) => fallback_desc,
                };

                let name = format!("{service_label}_{}", method.name());
                tools.push(DiscoveredTool {
                    id: format!("{}:{name}", app.id),
                    app_id: app.id.clone(),
                    app_slug: app.slug.clone(),
                    name: name.clone(),
                    qualified_name: format!("{}__{name}", app.slug),
                    description,
                    protocol: Protocol::Grpc,
                    input_schema,
                    metadata: ToolMetadata::Grpc {
                        service: full_service.to_string(),
                        method: method.name().to_string(),
                        input_type: input_desc.full_name().to_string(),
                        output_type: output_desc.full_name().to_string(),
                        is_server_streaming,
                    },
                    updated_at: Utc::now(),
                });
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
        let cfg = Self::grpc_config(app)?;
        let ToolMetadata::Grpc {
            service: service_name,
            method: method_name,
            is_server_streaming: metadata_server_streaming,
            ..
        } = &tool.metadata
        else {
            return Err(AppError::BadRequest(format!(
                "tool '{}' does not have gRPC metadata",
                tool.name
            )));
        };

        let mut pool = self.get_or_load_pool(app, cfg).await?;
        let method_desc = match pool
            .get_service_by_name(service_name)
            .and_then(|s| s.methods().find(|m| m.name() == method_name))
        {
            Some(m) => m,
            None => {
                // Refresh cache once in case the remote schema changed.
                pool = self.load_pool(app, cfg).await?;
                pool.get_service_by_name(service_name)
                    .and_then(|s| s.methods().find(|m| m.name() == method_name))
                    .ok_or_else(|| {
                        AppError::NotFound(format!(
                            "gRPC method '{service_name}/{method_name}' not found in descriptors"
                        ))
                    })?
            }
        };

        if method_desc.is_client_streaming() {
            return Err(AppError::BadRequest(format!(
                "gRPC method '{service_name}/{method_name}' uses client streaming, which is not supported"
            )));
        }

        let is_server_streaming = *metadata_server_streaming || method_desc.is_server_streaming();

        let input_desc = method_desc.input();
        let output_desc = method_desc.output();

        let args_value = if arguments.is_null() {
            json!({})
        } else {
            arguments
        };
        let req_msg = DynamicMessage::deserialize(input_desc, args_value).map_err(|e| {
            AppError::BadRequest(format!(
                "failed to encode JSON arguments for gRPC '{service_name}/{method_name}': {e}"
            ))
        })?;

        let channel = Self::connect_channel(cfg).await?;
        let mut client =
            Grpc::new(channel).max_decoding_message_size(MAX_GRPC_DECODING_MESSAGE_SIZE);
        client.ready().await.map_err(|e| {
            AppError::Connector(format!(
                "gRPC channel not ready for '{}': {e}",
                cfg.endpoint
            ))
        })?;

        let path_str = format!("/{service_name}/{method_name}");
        let path = tonic::codegen::http::uri::PathAndQuery::from_str(&path_str).map_err(|e| {
            AppError::BadRequest(format!("invalid gRPC method path '{path_str}': {e}"))
        })?;

        let mut req = Request::new(req_msg);
        req.set_timeout(Self::timeout_duration(cfg));
        Self::apply_metadata(&mut req, cfg)?;

        let codec = DynamicCodec {
            response_desc: output_desc,
        };

        if is_server_streaming {
            match client.server_streaming(req, path, codec).await {
                Ok(resp) => {
                    let mut stream = resp.into_inner();
                    let mut items: Vec<Value> = Vec::new();
                    let mut truncated = false;
                    let mut stream_err: Option<Status> = None;

                    loop {
                        match stream.message().await {
                            Ok(Some(msg)) => {
                                if items.len() >= MAX_SERVER_STREAM_FRAMES {
                                    truncated = true;
                                    break;
                                }
                                items.push(serialize_dynamic_message(
                                    &msg,
                                    service_name,
                                    method_name,
                                )?);
                            }
                            Ok(None) => break,
                            Err(status) => {
                                stream_err = Some(status);
                                break;
                            }
                        }
                    }

                    let total_items = items.len();
                    let last_item = items.last().cloned().unwrap_or(Value::Null);

                    if let Some(status) = stream_err {
                        Ok(ToolExecutionResult {
                            output: json!({
                                "code": status.code() as i32,
                                "status": format!("{:?}", status.code()),
                                "message": status.message(),
                                "stream_items": items,
                                "total_items": total_items,
                                "truncated": truncated,
                                "last_item": last_item,
                            }),
                            is_error: true,
                            error: Some(format!("gRPC {:?}: {}", status.code(), status.message())),
                        })
                    } else {
                        Ok(ToolExecutionResult {
                            output: json!({
                                "stream_items": items,
                                "total_items": total_items,
                                "truncated": truncated,
                                "last_item": last_item,
                            }),
                            is_error: false,
                            error: None,
                        })
                    }
                }
                Err(status) => Ok(ToolExecutionResult {
                    output: json!({
                        "code": status.code() as i32,
                        "status": format!("{:?}", status.code()),
                        "message": status.message(),
                    }),
                    is_error: true,
                    error: Some(format!("gRPC {:?}: {}", status.code(), status.message())),
                }),
            }
        } else {
            match client.unary(req, path, codec).await {
                Ok(resp) => {
                    let msg = resp.into_inner();
                    let value = serialize_dynamic_message(&msg, service_name, method_name)?;
                    Ok(ToolExecutionResult {
                        output: value,
                        is_error: false,
                        error: None,
                    })
                }
                Err(status) => Ok(ToolExecutionResult {
                    output: json!({
                        "code": status.code() as i32,
                        "status": format!("{:?}", status.code()),
                        "message": status.message(),
                    }),
                    is_error: true,
                    error: Some(format!("gRPC {:?}: {}", status.code(), status.message())),
                }),
            }
        }
    }
}

fn serialize_dynamic_message(
    msg: &DynamicMessage,
    service_name: &str,
    method_name: &str,
) -> AppResult<Value> {
    // Keep `.skip_default_fields(false)` so proto3 implicit-presence scalars
    // (`success: false`, `records_count: 0`, `is_public: false`, `""`) are preserved
    // while unset `optional` fields remain omitted.
    let opts = SerializeOptions::new()
        .use_proto_field_name(true)
        .skip_default_fields(false)
        .stringify_64_bit_integers(false);
    let mut buf = Vec::new();
    let mut serializer = serde_json::Serializer::new(&mut buf);
    msg.serialize_with_options(&mut serializer, &opts)
        .map_err(|e| {
            AppError::Connector(format!(
                "failed to serialize gRPC response for '{service_name}/{method_name}': {e}"
            ))
        })?;
    serde_json::from_slice(&buf)
        .map_err(|e| AppError::Connector(format!("failed to parse serialized gRPC response: {e}")))
}

struct DynamicCodec {
    response_desc: MessageDescriptor,
}

impl Codec for DynamicCodec {
    type Encode = DynamicMessage;
    type Decode = DynamicMessage;
    type Encoder = DynamicEncoder;
    type Decoder = DynamicDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        DynamicEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        DynamicDecoder {
            response_desc: self.response_desc.clone(),
        }
    }
}

struct DynamicEncoder;

impl Encoder for DynamicEncoder {
    type Item = DynamicMessage;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        item.encode(dst)
            .map_err(|e| Status::internal(format!("failed to encode DynamicMessage: {e}")))
    }
}

struct DynamicDecoder {
    response_desc: MessageDescriptor,
}

impl Decoder for DynamicDecoder {
    type Item = DynamicMessage;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let msg = DynamicMessage::decode(self.response_desc.clone(), src)
            .map_err(|e| Status::internal(format!("failed to decode DynamicMessage: {e}")))?;
        Ok(Some(msg))
    }
}

async fn fetch_reflection_pool(channel: Channel, cfg: &GrpcAppConfig) -> AppResult<DescriptorPool> {
    match fetch_reflection_v1(channel.clone(), cfg).await {
        Ok(pool) => Ok(pool),
        Err(v1_err) => {
            if v1_err.should_fallback {
                tracing::debug!(
                    endpoint = %cfg.endpoint,
                    error = %v1_err.err,
                    "gRPC reflection v1 unavailable, falling back to v1alpha"
                );
                fetch_reflection_v1alpha(channel, cfg).await
            } else {
                Err(v1_err.err)
            }
        }
    }
}

struct ReflectionError {
    err: AppError,
    should_fallback: bool,
}

async fn fetch_reflection_v1(
    channel: Channel,
    cfg: &GrpcAppConfig,
) -> Result<DescriptorPool, ReflectionError> {
    let mut client =
        ReflectionV1Client::new(channel).max_decoding_message_size(MAX_GRPC_DECODING_MESSAGE_SIZE);
    let (tx, rx) = mpsc::channel::<V1Req>(16);
    let mut req = Request::new(ReceiverStream::new(rx));
    req.set_timeout(GrpcConnector::timeout_duration(cfg));
    GrpcConnector::apply_metadata(&mut req, cfg).map_err(|err| ReflectionError {
        err,
        should_fallback: false,
    })?;

    tx.send(V1Req {
        host: String::new(),
        message_request: Some(V1MsgReq::ListServices(String::new())),
    })
    .await
    .map_err(|e| ReflectionError {
        err: AppError::Connector(format!("reflection v1 send failed: {e}")),
        should_fallback: false,
    })?;

    let mut stream = client
        .server_reflection_info(req)
        .await
        .map_err(|status| ReflectionError {
            should_fallback: status.code() == Code::Unimplemented,
            err: AppError::Connector(format!("reflection v1 failed: {status}")),
        })?
        .into_inner();

    let first = stream
        .message()
        .await
        .map_err(|status| ReflectionError {
            should_fallback: status.code() == Code::Unimplemented,
            err: AppError::Connector(format!("reflection v1 stream error: {status}")),
        })?
        .ok_or_else(|| ReflectionError {
            err: AppError::Connector("reflection v1 returned empty stream".to_string()),
            should_fallback: false,
        })?;

    let services = match first.message_response {
        Some(V1MsgResp::ListServicesResponse(list)) => list
            .service
            .into_iter()
            .map(|s| s.name)
            .filter(|n| !is_reflection_service(n))
            .collect::<Vec<_>>(),
        Some(V1MsgResp::ErrorResponse(err)) => {
            return Err(ReflectionError {
                should_fallback: err.error_code == Code::Unimplemented as i32,
                err: AppError::Connector(format!(
                    "reflection v1 list_services error ({}): {}",
                    err.error_code, err.error_message
                )),
            });
        }
        other => {
            return Err(ReflectionError {
                err: AppError::Connector(format!(
                    "unexpected reflection v1 response to list_services: {other:?}"
                )),
                should_fallback: false,
            });
        }
    };

    let mut files: BTreeMap<String, FileDescriptorProto> = BTreeMap::new();
    let mut requested_files: HashSet<String> = HashSet::new();
    let mut pending_deps: VecDeque<String> = VecDeque::new();

    for svc in services {
        tx.send(V1Req {
            host: String::new(),
            message_request: Some(V1MsgReq::FileContainingSymbol(svc.clone())),
        })
        .await
        .map_err(|e| ReflectionError {
            err: AppError::Connector(format!("reflection v1 send symbol '{svc}' failed: {e}")),
            should_fallback: false,
        })?;

        let resp = stream
            .message()
            .await
            .map_err(|status| ReflectionError {
                err: AppError::Connector(format!(
                    "reflection v1 error fetching symbol '{svc}': {status}"
                )),
                should_fallback: false,
            })?
            .ok_or_else(|| ReflectionError {
                err: AppError::Connector(format!(
                    "reflection v1 closed while fetching symbol '{svc}'"
                )),
                should_fallback: false,
            })?;

        match resp.message_response {
            Some(V1MsgResp::FileDescriptorResponse(fdr)) => {
                ingest_file_descriptors(
                    fdr.file_descriptor_proto,
                    &mut files,
                    &mut requested_files,
                    &mut pending_deps,
                )
                .map_err(|err| ReflectionError {
                    err,
                    should_fallback: false,
                })?;
            }
            Some(V1MsgResp::ErrorResponse(err)) => {
                return Err(ReflectionError {
                    err: AppError::Connector(format!(
                        "reflection v1 error for symbol '{svc}' ({}): {}",
                        err.error_code, err.error_message
                    )),
                    should_fallback: false,
                });
            }
            _ => {}
        }
    }

    while let Some(dep) = pending_deps.pop_front() {
        if files.contains_key(&dep) || !requested_files.insert(dep.clone()) {
            continue;
        }
        tx.send(V1Req {
            host: String::new(),
            message_request: Some(V1MsgReq::FileByFilename(dep.clone())),
        })
        .await
        .map_err(|e| ReflectionError {
            err: AppError::Connector(format!("reflection v1 send file '{dep}' failed: {e}")),
            should_fallback: false,
        })?;

        let resp = stream
            .message()
            .await
            .map_err(|status| ReflectionError {
                err: AppError::Connector(format!(
                    "reflection v1 error fetching file '{dep}': {status}"
                )),
                should_fallback: false,
            })?
            .ok_or_else(|| ReflectionError {
                err: AppError::Connector(format!(
                    "reflection v1 closed while fetching file '{dep}'"
                )),
                should_fallback: false,
            })?;

        if let Some(V1MsgResp::FileDescriptorResponse(fdr)) = resp.message_response {
            ingest_file_descriptors(
                fdr.file_descriptor_proto,
                &mut files,
                &mut requested_files,
                &mut pending_deps,
            )
            .map_err(|err| ReflectionError {
                err,
                should_fallback: false,
            })?;
        }
    }

    drop(tx);
    build_pool_from_protos(files).map_err(|err| ReflectionError {
        err,
        should_fallback: false,
    })
}

async fn fetch_reflection_v1alpha(
    channel: Channel,
    cfg: &GrpcAppConfig,
) -> AppResult<DescriptorPool> {
    let mut client = ReflectionV1AlphaClient::new(channel)
        .max_decoding_message_size(MAX_GRPC_DECODING_MESSAGE_SIZE);
    let (tx, rx) = mpsc::channel::<V1AlphaReq>(16);
    let mut req = Request::new(ReceiverStream::new(rx));
    req.set_timeout(GrpcConnector::timeout_duration(cfg));
    GrpcConnector::apply_metadata(&mut req, cfg)?;

    tx.send(V1AlphaReq {
        host: String::new(),
        message_request: Some(V1AlphaMsgReq::ListServices(String::new())),
    })
    .await
    .map_err(|e| AppError::Connector(format!("reflection v1alpha send failed: {e}")))?;

    let mut stream = client
        .server_reflection_info(req)
        .await
        .map_err(|status| AppError::Connector(format!("reflection v1alpha failed: {status}")))?
        .into_inner();

    let first = stream
        .message()
        .await
        .map_err(|status| {
            AppError::Connector(format!("reflection v1alpha stream error: {status}"))
        })?
        .ok_or_else(|| {
            AppError::Connector("reflection v1alpha returned empty stream".to_string())
        })?;

    let services = match first.message_response {
        Some(V1AlphaMsgResp::ListServicesResponse(list)) => list
            .service
            .into_iter()
            .map(|s| s.name)
            .filter(|n| !is_reflection_service(n))
            .collect::<Vec<_>>(),
        Some(V1AlphaMsgResp::ErrorResponse(err)) => {
            return Err(AppError::Connector(format!(
                "reflection v1alpha list_services error ({}): {}",
                err.error_code, err.error_message
            )));
        }
        other => {
            return Err(AppError::Connector(format!(
                "unexpected reflection v1alpha response to list_services: {other:?}"
            )));
        }
    };

    let mut files: BTreeMap<String, FileDescriptorProto> = BTreeMap::new();
    let mut requested_files: HashSet<String> = HashSet::new();
    let mut pending_deps: VecDeque<String> = VecDeque::new();

    for svc in services {
        tx.send(V1AlphaReq {
            host: String::new(),
            message_request: Some(V1AlphaMsgReq::FileContainingSymbol(svc.clone())),
        })
        .await
        .map_err(|e| {
            AppError::Connector(format!(
                "reflection v1alpha send symbol '{svc}' failed: {e}"
            ))
        })?;

        let resp = stream
            .message()
            .await
            .map_err(|status| {
                AppError::Connector(format!(
                    "reflection v1alpha error fetching symbol '{svc}': {status}"
                ))
            })?
            .ok_or_else(|| {
                AppError::Connector(format!(
                    "reflection v1alpha closed while fetching symbol '{svc}'"
                ))
            })?;

        match resp.message_response {
            Some(V1AlphaMsgResp::FileDescriptorResponse(fdr)) => {
                ingest_file_descriptors(
                    fdr.file_descriptor_proto,
                    &mut files,
                    &mut requested_files,
                    &mut pending_deps,
                )?;
            }
            Some(V1AlphaMsgResp::ErrorResponse(err)) => {
                return Err(AppError::Connector(format!(
                    "reflection v1alpha error for symbol '{svc}' ({}): {}",
                    err.error_code, err.error_message
                )));
            }
            _ => {}
        }
    }

    while let Some(dep) = pending_deps.pop_front() {
        if files.contains_key(&dep) || !requested_files.insert(dep.clone()) {
            continue;
        }
        tx.send(V1AlphaReq {
            host: String::new(),
            message_request: Some(V1AlphaMsgReq::FileByFilename(dep.clone())),
        })
        .await
        .map_err(|e| {
            AppError::Connector(format!("reflection v1alpha send file '{dep}' failed: {e}"))
        })?;

        let resp = stream
            .message()
            .await
            .map_err(|status| {
                AppError::Connector(format!(
                    "reflection v1alpha error fetching file '{dep}': {status}"
                ))
            })?
            .ok_or_else(|| {
                AppError::Connector(format!(
                    "reflection v1alpha closed while fetching file '{dep}'"
                ))
            })?;

        if let Some(V1AlphaMsgResp::FileDescriptorResponse(fdr)) = resp.message_response {
            ingest_file_descriptors(
                fdr.file_descriptor_proto,
                &mut files,
                &mut requested_files,
                &mut pending_deps,
            )?;
        }
    }

    drop(tx);
    build_pool_from_protos(files)
}

fn ingest_file_descriptors(
    raw_protos: Vec<Vec<u8>>,
    files: &mut BTreeMap<String, FileDescriptorProto>,
    requested_files: &mut HashSet<String>,
    pending_deps: &mut VecDeque<String>,
) -> AppResult<()> {
    for raw in raw_protos {
        let fdp = FileDescriptorProto::decode(raw.as_slice()).map_err(|e| {
            AppError::Connector(format!("failed to decode FileDescriptorProto: {e}"))
        })?;
        let name = fdp.name.clone().unwrap_or_default();
        if name.is_empty() || files.contains_key(&name) {
            continue;
        }
        requested_files.insert(name.clone());
        for dep in &fdp.dependency {
            if !files.contains_key(dep) && !requested_files.contains(dep) {
                pending_deps.push_back(dep.clone());
            }
        }
        files.insert(name, fdp);
    }
    Ok(())
}

fn build_pool_from_protos(
    files: BTreeMap<String, FileDescriptorProto>,
) -> AppResult<DescriptorPool> {
    let mut pool = DescriptorPool::new();
    pool.add_file_descriptor_protos(files.into_values())
        .map_err(|e| {
            AppError::Connector(format!(
                "failed to build DescriptorPool from reflection: {e}"
            ))
        })?;
    Ok(pool)
}

fn is_reflection_service(name: &str) -> bool {
    name.starts_with("grpc.reflection.")
}

fn normalize_endpoint(endpoint: &str, use_tls: bool) -> String {
    let trimmed = endpoint.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else if use_tls {
        format!("https://{trimmed}")
    } else {
        format!("http://{trimmed}")
    }
}

struct ProtoCommentMap {
    by_file: HashMap<String, HashMap<Vec<i32>, String>>,
}

impl ProtoCommentMap {
    fn from_pool(pool: &DescriptorPool) -> Self {
        let mut by_file: HashMap<String, HashMap<Vec<i32>, String>> = HashMap::new();
        for file in pool.files() {
            let fdp = file.file_descriptor_proto();
            let Some(sci) = &fdp.source_code_info else {
                continue;
            };
            let file_map = by_file.entry(file.name().to_string()).or_default();
            for loc in &sci.location {
                if let Some(comment) = format_location_comment(loc) {
                    file_map.entry(loc.path.clone()).or_insert(comment);
                }
            }
        }
        Self { by_file }
    }

    fn get(&self, file_name: &str, path: &[i32]) -> Option<&str> {
        self.by_file
            .get(file_name)
            .and_then(|file_map| file_map.get(path))
            .map(String::as_str)
    }
}

fn clean_proto_comment(raw: &str) -> Option<String> {
    let lines: Vec<&str> = raw
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    if lines.is_empty() {
        None
    } else {
        Some(lines.join("\n"))
    }
}

fn format_location_comment(loc: &prost_types::source_code_info::Location) -> Option<String> {
    let leading = loc
        .leading_comments
        .as_deref()
        .and_then(clean_proto_comment);
    let trailing = loc
        .trailing_comments
        .as_deref()
        .and_then(clean_proto_comment);
    match (leading, trailing) {
        (Some(l), Some(t)) => Some(format!("{l}\n{t}")),
        (Some(l), None) => Some(l),
        (None, Some(t)) => Some(t),
        (None, None) => None,
    }
}

fn attach_description(schema: &mut Value, comment: Option<&str>) {
    let Some(comment) = comment.map(str::trim).filter(|c| !c.is_empty()) else {
        return;
    };
    if let Value::Object(map) = schema {
        match map.get("description").and_then(Value::as_str) {
            Some(existing) if !existing.is_empty() && existing != comment => {
                let combined = format!("{comment} ({existing})");
                map.insert("description".to_string(), Value::String(combined));
            }
            _ => {
                map.insert(
                    "description".to_string(),
                    Value::String(comment.to_string()),
                );
            }
        }
    }
}

fn message_to_json_schema(
    desc: &MessageDescriptor,
    comments: &ProtoCommentMap,
    ancestors: &mut HashSet<String>,
    depth: usize,
) -> Value {
    let full_name = desc.full_name();
    match full_name {
        "google.protobuf.Timestamp" => {
            return json!({ "type": "string", "format": "date-time" });
        }
        "google.protobuf.Duration" => {
            return json!({ "type": "string", "description": "Protobuf duration (e.g. 1.5s)" });
        }
        "google.protobuf.FieldMask" => {
            return json!({ "type": "string" });
        }
        "google.protobuf.Struct" => {
            return json!({ "type": "object", "additionalProperties": true });
        }
        "google.protobuf.Value" => {
            return json!({});
        }
        "google.protobuf.ListValue" => {
            return json!({ "type": "array" });
        }
        "google.protobuf.Any" => {
            return json!({ "type": "object", "additionalProperties": true });
        }
        "google.protobuf.Empty" => {
            return json!({ "type": "object", "properties": {} });
        }
        "google.protobuf.StringValue" => return json!({ "type": "string" }),
        "google.protobuf.BytesValue" => return json!({ "type": "string", "format": "byte" }),
        "google.protobuf.BoolValue" => return json!({ "type": "boolean" }),
        "google.protobuf.FloatValue" | "google.protobuf.DoubleValue" => {
            return json!({ "type": "number" });
        }
        "google.protobuf.Int32Value"
        | "google.protobuf.UInt32Value"
        | "google.protobuf.Int64Value"
        | "google.protobuf.UInt64Value" => return json!({ "type": "integer" }),
        _ => {}
    }

    if depth >= MAX_SCHEMA_DEPTH || !ancestors.insert(full_name.to_string()) {
        return json!({ "type": "object", "description": full_name });
    }

    let mut properties = Map::new();
    for field in desc.fields() {
        let field_schema = field_to_json_schema(&field, comments, ancestors, depth + 1);
        properties.insert(field.name().to_string(), field_schema);
    }

    ancestors.remove(full_name);

    let mut schema = json!({
        "type": "object",
        "properties": properties,
    });
    attach_description(
        &mut schema,
        comments.get(desc.parent_file().name(), desc.path()),
    );
    schema
}

fn field_to_json_schema(
    field: &FieldDescriptor,
    comments: &ProtoCommentMap,
    ancestors: &mut HashSet<String>,
    depth: usize,
) -> Value {
    let field_comment = comments.get(field.parent_file().name(), field.path());

    if field.is_map()
        && let Kind::Message(entry_desc) = field.kind()
    {
        let value_schema = entry_desc
            .get_field_by_name("value")
            .map(|vf| kind_to_json_schema(vf.kind(), comments, ancestors, depth + 1))
            .unwrap_or_else(|| json!({}));
        let mut schema = json!({
            "type": "object",
            "additionalProperties": value_schema,
        });
        attach_description(&mut schema, field_comment);
        return schema;
    }

    let inner = kind_to_json_schema(field.kind(), comments, ancestors, depth);
    let mut schema = if field.is_list() {
        json!({
            "type": "array",
            "items": inner,
        })
    } else {
        inner
    };
    attach_description(&mut schema, field_comment);
    schema
}

fn kind_to_json_schema(
    kind: Kind,
    comments: &ProtoCommentMap,
    ancestors: &mut HashSet<String>,
    depth: usize,
) -> Value {
    match kind {
        Kind::Double | Kind::Float => json!({ "type": "number" }),
        Kind::Int32
        | Kind::Int64
        | Kind::Uint32
        | Kind::Uint64
        | Kind::Sint32
        | Kind::Sint64
        | Kind::Fixed32
        | Kind::Fixed64
        | Kind::Sfixed32
        | Kind::Sfixed64 => json!({ "type": "integer" }),
        Kind::Bool => json!({ "type": "boolean" }),
        Kind::String => json!({ "type": "string" }),
        Kind::Bytes => json!({ "type": "string", "format": "byte" }),
        Kind::Enum(enum_desc) => {
            let values: Vec<Value> = enum_desc
                .values()
                .map(|v| Value::String(v.name().to_string()))
                .collect();
            let mut schema = json!({
                "type": "string",
                "enum": values,
            });
            attach_description(
                &mut schema,
                comments.get(enum_desc.parent_file().name(), enum_desc.path()),
            );
            schema
        }
        Kind::Message(msg_desc) => message_to_json_schema(&msg_desc, comments, ancestors, depth),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_with_timeout(timeout_secs: Option<u64>) -> GrpcAppConfig {
        GrpcAppConfig {
            endpoint: "http://127.0.0.1:50051".to_string(),
            use_tls: false,
            use_reflection: false,
            descriptor_set_base64: None,
            default_metadata: BTreeMap::new(),
            auth: None,
            timeout_secs,
        }
    }

    #[test]
    fn connect_timeout_is_capped_separately_from_rpc_timeout() {
        let default_cfg = cfg_with_timeout(None);
        assert_eq!(
            GrpcConnector::timeout_duration(&default_cfg),
            Duration::from_secs(30)
        );
        assert_eq!(
            GrpcConnector::connect_timeout_duration(&default_cfg),
            Duration::from_secs(15)
        );

        let long_cfg = cfg_with_timeout(Some(600));
        assert_eq!(
            GrpcConnector::timeout_duration(&long_cfg),
            Duration::from_secs(600)
        );
        assert_eq!(
            GrpcConnector::connect_timeout_duration(&long_cfg),
            Duration::from_secs(15)
        );

        let short_cfg = cfg_with_timeout(Some(5));
        assert_eq!(
            GrpcConnector::timeout_duration(&short_cfg),
            Duration::from_secs(5)
        );
        assert_eq!(
            GrpcConnector::connect_timeout_duration(&short_cfg),
            Duration::from_secs(5)
        );
    }

    #[test]
    fn serialize_dynamic_message_preserves_proto3_defaults_and_omits_unset_optionals() {
        let pool = DescriptorPool::decode(crate::proto::FILE_DESCRIPTOR_SET).unwrap();

        // ManagedAppProto has non-optional `bool enabled`, `string description`, etc.
        let app_desc = pool
            .get_message_by_name("api_agent.v1.ManagedAppProto")
            .unwrap();
        let app_msg = DynamicMessage::new(app_desc);
        let app_val =
            serialize_dynamic_message(&app_msg, "api_agent.v1.ApiAgentService", "GetApp").unwrap();
        assert_eq!(app_val["enabled"], json!(false));
        assert_eq!(app_val["description"], json!(""));

        // ToolCallRecordProto has non-optional `bool success` & `uint64 duration_ms`
        // alongside proto3 `optional` fields (`output_json`, `error`).
        let tc_desc = pool
            .get_message_by_name("api_agent.v1.ToolCallRecordProto")
            .unwrap();
        let tc_msg = DynamicMessage::new(tc_desc);
        let tc_val =
            serialize_dynamic_message(&tc_msg, "api_agent.v1.ApiAgentService", "GetRun").unwrap();
        assert_eq!(tc_val["success"], json!(false));
        assert_eq!(tc_val["duration_ms"], json!(0));
        assert_eq!(tc_val["call_id"], json!(""));
        assert!(tc_val.get("output_json").is_none());
        assert!(tc_val.get("error").is_none());

        // AgentEventProto has proto3 `optional` fields that must remain omitted when unset.
        let ev_desc = pool
            .get_message_by_name("api_agent.v1.AgentEventProto")
            .unwrap();
        let ev_msg = DynamicMessage::new(ev_desc);
        let ev_val =
            serialize_dynamic_message(&ev_msg, "api_agent.v1.ApiAgentService", "StreamAgent")
                .unwrap();
        assert_eq!(ev_val["event_type"], json!(""));
        assert!(ev_val.get("message").is_none());
        assert!(ev_val.get("step").is_none());
        assert!(ev_val.get("error").is_none());
        assert!(ev_val.get("elapsed_ms").is_none());
    }
}
