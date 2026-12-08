use axum::{
    Json,
    extract::rejection::JsonRejection,
    http::StatusCode,
    response::{IntoResponse, Response},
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
    /// The client used up its daily token budget.
    BudgetExceeded {
        retry_after_seconds: u64,
    },
    /// An identical request is still being computed by another caller.
    CacheProcessingTimeout,
    NotFound,
    /// The key store could not be reached. Authentication fails closed.
    AuthUnavailable,
    /// Too many inferences are already running; the caller should back off.
    Overloaded {
        retry_after_seconds: u64,
    },
    /// Too many failed authentication attempts from this address.
    AuthThrottled {
        retry_after_seconds: u64,
    },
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
            Self::BudgetExceeded { .. } => "budget_exceeded",
            Self::CacheProcessingTimeout => "cache_processing_timeout",
            Self::NotFound => "not_found",
            Self::AuthUnavailable => "auth_unavailable",
            Self::Overloaded { .. } => "overloaded",
            Self::AuthThrottled { .. } => "too_many_auth_failures",
        }
    }
}

impl AppError {
    pub fn details(&self) -> (StatusCode, &'static str, &'static str) {
        match &self.kind {
            AppErrorKind::InvalidRequest(message) => {
                (StatusCode::BAD_REQUEST, "invalid_request", *message)
            }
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
            AppErrorKind::BudgetExceeded { .. } => (
                StatusCode::TOO_MANY_REQUESTS,
                "budget_exceeded",
                "The daily token budget for this client is used up",
            ),
            AppErrorKind::CacheProcessingTimeout => (
                StatusCode::SERVICE_UNAVAILABLE,
                "cache_processing_timeout",
                "The same request is still being processed. Please retry shortly.",
            ),
            AppErrorKind::Overloaded { .. } => (
                StatusCode::SERVICE_UNAVAILABLE,
                "overloaded",
                "The gateway is busy. Please retry shortly.",
            ),
            AppErrorKind::AuthThrottled { .. } => (
                StatusCode::TOO_MANY_REQUESTS,
                "too_many_auth_failures",
                "Too many failed authentication attempts. Please wait before retrying.",
            ),
            AppErrorKind::AuthUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_unavailable",
                "Authentication is temporarily unavailable. Please retry shortly.",
            ),
            AppErrorKind::NotFound => (
                StatusCode::NOT_FOUND,
                "not_found",
                "The requested resource was not found",
            ),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.details();
        let retry_after = match &self.kind {
            AppErrorKind::BudgetExceeded {
                retry_after_seconds,
            } => Some(*retry_after_seconds),
            AppErrorKind::CacheProcessingTimeout => Some(1),
            AppErrorKind::Overloaded {
                retry_after_seconds,
            }
            | AppErrorKind::AuthThrottled {
                retry_after_seconds,
            } => Some(*retry_after_seconds),
            _ => None,
        };

        let body = ApiErrorResponse {
            error: ApiError {
                code: code.to_string(),
                message: message.to_string(),
                request_id: self.request_id,
            },
        };

        match retry_after {
            Some(seconds) => (
                status,
                [(axum::http::header::RETRY_AFTER, seconds.to_string())],
                Json(body),
            )
                .into_response(),
            None => (status, Json(body)).into_response(),
        }
    }
}

pub fn map_json_rejection(rejection: &JsonRejection) -> AppErrorKind {
    if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
        AppErrorKind::RequestBodyTooLarge
    } else {
        AppErrorKind::InvalidJson
    }
}
