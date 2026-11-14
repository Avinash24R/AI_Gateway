use axum::{
    extract::rejection::JsonRejection,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;

#[derive(Debug)]
pub struct AppError {
    pub kind: AppErrorKind,
    pub request_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppErrorKind {
    InvalidRequest(&'static str),
    InvalidJson,
    RequestBodyTooLarge,
    UpstreamTimeout,
    UpstreamFailure,
    InternalServerError,
    ModelUnavailable,
    RetryableConnectionFailure,
    Unauthorized,
}

#[derive(Debug, Serialize)]
pub struct ApiErrorResponse {
    pub error: ApiError,
}

#[derive(Debug, Serialize)]
pub struct ApiError {
    pub code: String,
    pub message: String,
    pub request_id: String,
}

impl AppErrorKind {
    pub fn public_code(&self) -> &'static str {
        match self {
            Self::RetryableConnectionFailure => "upstream_failure",
            Self::UpstreamFailure => "upstream_failure",
            Self::UpstreamTimeout => "upstream_timeout",
            Self::InvalidRequest(_) => "invalid_request",
            Self::InvalidJson => "invalid_json",
            Self::RequestBodyTooLarge => "request_body_too_large",
            Self::InternalServerError => "internal_server_error",
            Self::ModelUnavailable => "model_unavailable",
            Self::Unauthorized => "unauthorized",
        }
    }
}

impl AppError {
    pub fn details(&self) -> (StatusCode, &'static str, &'static str) {
        match &self.kind {
            AppErrorKind::InvalidRequest(message) => (
                StatusCode::BAD_REQUEST,
                "invalid_request",
                *message,
            ),
            AppErrorKind::InvalidJson => (
                StatusCode::BAD_REQUEST,
                "invalid_json",
                "Invalid Json request body",
            ),
            AppErrorKind::RequestBodyTooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_body_too_large",
                "Request body exceeds the allow size",
            ),
            AppErrorKind::UpstreamFailure => (
                StatusCode::BAD_GATEWAY,
                "upstream_failure",
                "The upstream service failed",
            ),
            AppErrorKind::UpstreamTimeout => (
                StatusCode::GATEWAY_TIMEOUT,
                "upstream_timeout",
                "The upstream service timed out",
            ),
            AppErrorKind::InternalServerError => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_server_error",
                "Something went wrong in the server",
            ),
            AppErrorKind::ModelUnavailable => (
                StatusCode::BAD_GATEWAY,
                "model_unavailable",
                "The requested model is unavailable",
            ),
            AppErrorKind::RetryableConnectionFailure => (
                StatusCode::BAD_GATEWAY,
                "upstream_failure",
                "The upstream service could not be reached",
            ),
            AppErrorKind::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "Invalid or missing API key",
            ),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.details();

        let body = ApiErrorResponse {
            error: ApiError {
                code: code.to_string(),
                message: message.to_string(),
                request_id: self.request_id,
            },
        };

        (status, Json(body)).into_response()
    }
}

pub fn map_json_rejection(rejection: &JsonRejection) -> AppErrorKind {
    if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
        AppErrorKind::RequestBodyTooLarge
    } else {
        AppErrorKind::InvalidJson
    }
}
