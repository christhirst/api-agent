use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use thiserror::Error;
use tonic::Status;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("not found: {0}")]
    NotFound(String),

    #[error("bad request: {0}")]
    BadRequest(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("database error: {0}")]
    Database(String),

    #[error("connector error: {0}")]
    Connector(String),

    #[error("llm error: {0}")]
    Llm(String),

    #[error("internal error: {0}")]
    Internal(String),
}

impl AppError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "not_found",
            Self::BadRequest(_) => "bad_request",
            Self::Conflict(_) => "conflict",
            Self::Database(_) => "database_error",
            Self::Connector(_) => "connector_error",
            Self::Llm(_) => "llm_error",
            Self::Internal(_) => "internal_error",
        }
    }

    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::Conflict(_) => StatusCode::CONFLICT,
            Self::Database(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Connector(_) => StatusCode::BAD_GATEWAY,
            Self::Llm(_) => StatusCode::BAD_GATEWAY,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
    code: &'static str,
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status = self.status_code();
        let body = ErrorBody {
            error: self.to_string(),
            code: self.code(),
        };
        (status, Json(body)).into_response()
    }
}

impl From<AppError> for Status {
    fn from(err: AppError) -> Self {
        let msg = err.to_string();
        match err {
            AppError::NotFound(_) => Status::not_found(msg),
            AppError::BadRequest(_) => Status::invalid_argument(msg),
            AppError::Conflict(_) => Status::already_exists(msg),
            AppError::Database(_) => Status::internal(msg),
            AppError::Connector(_) => Status::unavailable(msg),
            AppError::Llm(_) => Status::unavailable(msg),
            AppError::Internal(_) => Status::internal(msg),
        }
    }
}

pub type AppResult<T> = Result<T, AppError>;
