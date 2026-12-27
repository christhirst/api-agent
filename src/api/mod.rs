//! Inbound API surfaces: HTTP/REST, gRPC (+ gRPC-Web & Reflection), and MCP Server.

use axum::http::{HeaderName, HeaderValue, Method};
use tower_http::cors::{AllowOrigin, Any, CorsLayer};

pub mod grpc;
pub mod http;
pub mod mcp;

pub use self::grpc::{ApiAgentGrpcService, serve_grpc, serve_grpc_incoming};
pub use self::http::{build_http_router, serve_http};
pub use self::mcp::{ApiAgentMcpServer, mcp_http_service, serve_mcp_stdio};

/// Builds a CORS layer honoring `cors_origins` (comma-separated origins, or `"*"` for any).
///
/// When `grpc_web` is true, gRPC-Web request headers and response trailer headers are included.
pub(crate) fn build_cors_layer(origins: &str, grpc_web: bool) -> CorsLayer {
    let trimmed = origins.trim();
    let base = if trimmed.is_empty() || trimmed == "*" {
        CorsLayer::new().allow_origin(Any)
    } else {
        let parsed: Vec<HeaderValue> = trimmed
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .filter_map(|origin| match HeaderValue::from_str(origin) {
                Ok(val) => Some(val),
                Err(err) => {
                    tracing::warn!(origin = %origin, error = %err, "ignoring invalid CORS origin");
                    None
                }
            })
            .collect();
        if parsed.is_empty() {
            CorsLayer::new().allow_origin(Any)
        } else {
            CorsLayer::new().allow_origin(AllowOrigin::list(parsed))
        }
    };

    let methods = [
        Method::GET,
        Method::POST,
        Method::PUT,
        Method::DELETE,
        Method::PATCH,
        Method::OPTIONS,
    ];

    if grpc_web {
        base.allow_methods(methods)
            .allow_headers([
                HeaderName::from_static("x-grpc-web"),
                HeaderName::from_static("content-type"),
                HeaderName::from_static("x-user-agent"),
                HeaderName::from_static("grpc-timeout"),
                HeaderName::from_static("authorization"),
            ])
            .expose_headers([
                HeaderName::from_static("grpc-status"),
                HeaderName::from_static("grpc-message"),
                HeaderName::from_static("grpc-status-details-bin"),
            ])
    } else {
        base.allow_methods(methods)
            .allow_headers(Any)
            .expose_headers([
                HeaderName::from_static("mcp-session-id"),
                HeaderName::from_static("mcp-protocol-version"),
                HeaderName::from_static("grpc-status"),
                HeaderName::from_static("grpc-message"),
                HeaderName::from_static("grpc-status-details-bin"),
            ])
    }
}
