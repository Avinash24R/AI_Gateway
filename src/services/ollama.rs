use std::time::Duration;

use axum::{
    extract::{rejection::JsonRejection, DefaultBodyLimit, Extension, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use rand::Rng;
use reqwest::Client;
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    auth::middleware::{auth_middleware, AuthenticatedClient},
    cache::{build_cache_key, RedisCache},
    config::AppSettings,
    db::repository::{ChatRepository, NewChatRequest},
    errors::app_error::{AppError, AppErrorKind, map_json_rejection},
    models::chat::{
        ChatChoice, ChatCompletionRequest, ChatMessageRequest, ChatMessageResponse, ChatResponse,
        ChatRole, OllamaChatRequest, OllamaChatResponse, Usage,
    },
    rate_limit::{
        middleware::rate_limit_middleware,
        redis::{RateLimitConfig, RateLimiter},
    },
};

#[derive(Clone)]
pub struct AppState {
    pub client: Client,
    pub base_url: String,
    pub db: PgPool,
    pub settings: AppSettings,
    pub rate_limiter: Option<RateLimiter>,
    pub cache: Option<RedisCache>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RetryOutcome {
    RetryableConnectionFailure,
    UpstreamTimeout,
    Permanent(AppErrorKind),
}

impl RetryOutcome {
    fn app_error_kind(&self) -> AppErrorKind {
        match self {
            Self::RetryableConnectionFailure => AppErrorKind::RetryableConnectionFailure,
            Self::UpstreamTimeout => AppErrorKind::UpstreamTimeout,
            Self::Permanent(kind) => kind.clone(),
        }
    }
}

impl AppState {
    pub fn try_new(base_url: impl Into<String>, db: PgPool, settings: AppSettings) -> Result<Self, String> {
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(60))
            .build()
            .expect("failed to build reqwest client");

        let enabled = std::env::var("RATE_LIMIT_ENABLED")
            .map(|value| value.eq_ignore_ascii_case("true") || value == "1")
            .unwrap_or(false);

        let rate_limiter = if !enabled {
            None
        } else {
            let redis_url = std::env::var("REDIS_URL")
                .map_err(|_| "RATE_LIMIT_ENABLED is true but REDIS_URL is missing".to_string())?;

            Some(RateLimiter::new(
                redis::Client::open(redis_url.clone())
                    .map_err(|err| format!("invalid REDIS_URL '{redis_url}': {err}"))?,
                RateLimitConfig::new(true, 60, 1.0, 1),
            ))
        };

        let cache = if !std::env::var("CACHE_ENABLED")
            .map(|value| value.eq_ignore_ascii_case("true") || value == "1")
            .unwrap_or(false)
        {
            None
        } else {
            let redis_url = std::env::var("REDIS_URL")
                .map_err(|_| "CACHE_ENABLED is true but REDIS_URL is missing".to_string())?;
            let ttl_seconds = std::env::var("CACHE_TTL_SECONDS")
                .unwrap_or_else(|_| "60".to_string())
                .parse::<u64>()
                .map_err(|_| "CACHE_TTL_SECONDS must be a positive integer".to_string())?;

            if ttl_seconds == 0 {
                return Err("CACHE_TTL_SECONDS must be greater than zero".to_string());
            }

            let pending_lock_ttl_seconds = std::env::var("PENDING_LOCK_TTL_SECONDS")
                .unwrap_or_else(|_| "180".to_string())
                .parse::<u64>()
                .map_err(|_| "PENDING_LOCK_TTL_SECONDS must be a positive integer".to_string())?;

            if pending_lock_ttl_seconds == 0 {
                return Err("PENDING_LOCK_TTL_SECONDS must be greater than zero".to_string());
            }

            Some(RedisCache::new_with_pending_ttl(
                redis::Client::open(redis_url.clone())
                    .map_err(|err| format!("invalid REDIS_URL '{redis_url}': {err}"))?,
                ttl_seconds,
                pending_lock_ttl_seconds,
            ))
        };

        Ok(Self {
            client,
            base_url: base_url.into(),
            db,
            settings,
            rate_limiter,
            cache,
        })
    }

    pub fn new(base_url: impl Into<String>, db: PgPool, settings: AppSettings) -> Self {
        Self::try_new(base_url, db, settings)
            .expect("failed to initialize application state")
    }
}

fn classify_reqwest_error(error: &reqwest::Error) -> RetryOutcome {
    if error.is_timeout() {
        RetryOutcome::UpstreamTimeout
    } else if error.is_connect() {
        RetryOutcome::RetryableConnectionFailure
    } else {
        RetryOutcome::Permanent(AppErrorKind::UpstreamFailure)
    }
}

async fn call_ollama_once(
    state: &AppState,
    url: &str,
    request: &OllamaChatRequest<'_>,
) -> Result<OllamaChatResponse, RetryOutcome> {
    let response = state
        .client
        .post(url)
        .json(request)
        .send()
        .await
        .map_err(|error| classify_reqwest_error(&error))?;

    if !response.status().is_success() {
        let kind = match response.status() {
            StatusCode::NOT_FOUND => AppErrorKind::ModelUnavailable,
            _ => AppErrorKind::UpstreamFailure,
        };
        return Err(RetryOutcome::Permanent(kind));
    }

    response
        .json::<OllamaChatResponse>()
        .await
        .map_err(|error| classify_reqwest_error(&error))
}

fn retry_delay(attempt: u32) -> Duration {
    let jitter_ms = rand::rng().random_range(0..=64u64);
    let base = Duration::from_millis(100).saturating_mul(attempt.max(1));
    let delay = base + Duration::from_millis(jitter_ms);
    delay.min(Duration::from_secs(1))
}

async fn call_ollama_with_retry_at_deadline(
    state: &AppState,
    url: &str,
    request: &OllamaChatRequest<'_>,
    overall_deadline: tokio::time::Instant,
) -> Result<OllamaChatResponse, RetryOutcome> {
    const MAX_ATTEMPTS: u32 = 2;

    let mut attempt = 0u32;
    let mut last_error: Option<RetryOutcome> = None;

    loop {
        let remaining = overall_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(RetryOutcome::UpstreamTimeout);
        }

        if attempt >= MAX_ATTEMPTS {
            return Err(last_error.unwrap_or(RetryOutcome::UpstreamTimeout));
        }

        match tokio::time::timeout(remaining, call_ollama_once(state, url, request)).await {
            Ok(Ok(response)) => return Ok(response),
            Ok(Err(err)) => match err {
                RetryOutcome::RetryableConnectionFailure => {
                    let backoff = retry_delay(attempt + 1);
                    let sleep_for = backoff.min(remaining);
                    if sleep_for.is_zero() {
                        return Err(RetryOutcome::UpstreamTimeout);
                    }

                    tokio::time::sleep(sleep_for).await;
                    last_error = Some(RetryOutcome::RetryableConnectionFailure);
                    attempt += 1;
                    continue;
                }
                err => return Err(err),
            },
            Err(_) => return Err(RetryOutcome::UpstreamTimeout),
        }
    }
}

async fn call_ollama_with_retry(
    state: &AppState,
    url: &str,
    request: &OllamaChatRequest<'_>,
) -> Result<OllamaChatResponse, RetryOutcome> {
    let overall_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    call_ollama_with_retry_at_deadline(state, url, request, overall_deadline).await
}

async fn health() -> impl IntoResponse {
    (StatusCode::OK, "task is alive")
}

fn should_cache_response(stream: bool, upstream_succeeded: bool) -> bool {
    !stream && upstream_succeeded
}

fn fresh_cache_hit(mut cached: ChatResponse) -> ChatResponse {
    cached.id = format!("chat.completion-{}", Uuid::new_v4());
    cached.created = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    cached
}

async fn chat_completions(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    Extension(client): Extension<AuthenticatedClient>,
    req: Result<Json<ChatCompletionRequest>, JsonRejection>,
) -> impl IntoResponse {
    let req = match req {
        Ok(Json(req)) => req,
        Err(rejection) => {
            let kind = map_json_rejection(&rejection);
            return AppError { kind, request_id }.into_response();
        }
    };

    let request_uuid = match Uuid::parse_str(&request_id) {
        Ok(uuid) => uuid,
        Err(_) => Uuid::new_v4(),
    };

    let start = std::time::Instant::now();

    match req.validate() {
        Ok(()) => {
            let cache_key = match build_cache_key(&client.client_id, &req) {
                Ok(key) => key,
                Err(_) => {
                    return AppError {
                        kind: AppErrorKind::InvalidJson,
                        request_id,
                    }
                    .into_response();
                }
            };

            let mut pending_lock_token: Option<String> = None;

            if !req.stream {
                if let Some(cache) = state.cache.clone() {
                    match cache.get_json::<ChatResponse>(&cache_key).await {
                        Ok(Some(mut cached)) => {
                            cached.id = format!("chat.completion-{}", Uuid::new_v4());
                            cached.created = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap()
                                .as_secs();

                            let cache_hit = NewChatRequest {
                                request_id: request_uuid,
                                completion_id: Some(cached.id.clone()),
                                model: cached.model.clone(),
                                status: "cache_hit".to_string(),
                                prompt_tokens: Some(cached.usage.prompt_tokens as i32),
                                completion_tokens: Some(cached.usage.completion_tokens as i32),
                                total_tokens: Some(cached.usage.total_tokens as i32),
                                latency_ms: start.elapsed().as_millis() as i64,
                                error_code: Some("cache_hit".to_string()),
                            };

                            if let Err(err) = ChatRepository::new(state.db.clone())
                                .save_request(cache_hit)
                                .await
                            {
                                tracing::error!(
                                    request_id = %request_id,
                                    client_id = %client.client_id,
                                    error = %err,
                                    "Failed to persist cache-hit metadata"
                                );
                            }

                            tracing::info!(
                                request_id = %request_id,
                                client_id = %client.client_id,
                                model = %cached.model,
                                result = "hit",
                                "Cache lookup completed"
                            );

                            return (StatusCode::OK, Json(cached)).into_response();
                        }
                        Ok(None) => {
                            tracing::info!(
                                request_id = %request_id,
                                client_id = %client.client_id,
                                result = "miss",
                                "Cache lookup completed"
                            );
                        }
                        Err(err) => {
                            tracing::warn!(
                                request_id = %request_id,
                                client_id = %client.client_id,
                                error = %err,
                                result = "read_error",
                                "Cache unavailable"
                            );
                        }
                    }

                    match cache.acquire_pending(&cache_key).await {
                        Ok(Some(token)) => {
                            pending_lock_token = Some(token);
                            tracing::debug!(
                                request_id = %request_id,
                                client_id = %client.client_id,
                                result = "lock_acquired",
                                "Cache pending lock acquired"
                            );
                        }
                        Ok(None) => {
                            match cache
                                .wait_for_json::<ChatResponse>(
                                    &cache_key,
                                    Duration::from_secs(30),
                                )
                                .await
                            {
                                Ok(Some(cached)) => {
                                    let cached = fresh_cache_hit(cached);

                                    let cache_hit = NewChatRequest {
                                        request_id: request_uuid,
                                        completion_id: Some(cached.id.clone()),
                                        model: cached.model.clone(),
                                        status: "cache_hit".to_string(),
                                        prompt_tokens: Some(cached.usage.prompt_tokens as i32),
                                        completion_tokens: Some(cached.usage.completion_tokens as i32),
                                        total_tokens: Some(cached.usage.total_tokens as i32),
                                        latency_ms: start.elapsed().as_millis() as i64,
                                        error_code: Some("cache_hit".to_string()),
                                    };

                                    if let Err(err) = ChatRepository::new(state.db.clone())
                                        .save_request(cache_hit)
                                        .await
                                    {
                                        tracing::error!(
                                            request_id = %request_id,
                                            client_id = %client.client_id,
                                            error = %err,
                                            "Failed to persist cache-hit metadata"
                                        );
                                    }

                                    tracing::info!(
                                        request_id = %request_id,
                                        client_id = %client.client_id,
                                        model = %cached.model,
                                        result = "hit",
                                        "Cache lookup completed"
                                    );

                                    return (StatusCode::OK, Json(cached)).into_response();
                                }
                                Ok(None) => {
                                    return (
                                        StatusCode::SERVICE_UNAVAILABLE,
                                        Json(json!({
                                            "error": {
                                                "code": "cache_processing_timeout",
                                                "message": "The same request is still being processed. Please retry shortly.",
                                                "request_id": request_id,
                                            }
                                        })),
                                    )
                                        .into_response();
                                }
                                Err(err) => {
                                    tracing::error!(
                                        request_id = %request_id,
                                        client_id = %client.client_id,
                                        error = %err,
                                        "Cache wait failed"
                                    );
                                }
                            }
                        }
                        Err(err) => {
                            tracing::error!(request_id = %request_id, client_id = %client.client_id, error = %err, "cache pending lock failed");
                        }
                    }
                }
            }

            let url = format!("{}/api/chat", state.base_url);
            let completion_id = format!("chat.completion-{}", Uuid::new_v4());
            let upstream_req = OllamaChatRequest {
                model: &req.model,
                messages: &req.messages,
                stream: false,
            };

            tracing::info!(
                request_id = %request_id,
                client_id = %client.client_id,
                model = %req.model,
                "Starting Ollama inference"
            );

            let upstream_start = std::time::Instant::now();

            match call_ollama_with_retry(&state, &url, &upstream_req).await {
                Ok(upstream_response) => {
                    let prompt_tokens = upstream_response.prompt_eval_count.unwrap_or(0);
                    let completion_tokens = upstream_response.eval_count.unwrap_or(0);
                    let total_tokens = prompt_tokens + completion_tokens;
                    let body = ChatResponse {
                        id: completion_id.clone(),
                        object: "chat.completion".to_string(),
                        created: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_secs(),
                        model: upstream_response.model.clone(),
                        choices: vec![ChatChoice {
                            index: 0,
                            message: ChatMessageResponse {
                                role: upstream_response.message.role.clone(),
                                content: upstream_response.message.content.clone(),
                            },
                            finish_reason: "stop".to_string(),
                        }],
                        usage: Usage {
                            prompt_tokens,
                            completion_tokens,
                            total_tokens,
                        },
                    };

                    if should_cache_response(req.stream, true) {
                        if let Some(cache) = state.cache.clone() {
                            if let Err(err) = cache.set_json(&cache_key, &body).await {
                                tracing::error!(request_id = %request_id, client_id = %client.client_id, error = %err, "cache write failed");
                            }
                            if let Some(token) = pending_lock_token.as_deref() {
                                if let Err(err) = cache.release_pending(&cache_key, token).await {
                                    tracing::error!(request_id = %request_id, client_id = %client.client_id, error = %err, "cache pending lock release failed");
                                }
                            }
                        }
                    }

                    let metadata = NewChatRequest {
                        request_id: request_uuid,
                        completion_id: Some(completion_id),
                        model: req.model.clone(),
                        status: "success".to_string(),
                        prompt_tokens: Some(prompt_tokens as i32),
                        completion_tokens: Some(completion_tokens as i32),
                        total_tokens: Some(total_tokens as i32),
                        latency_ms: start.elapsed().as_millis() as i64,
                        error_code: None,
                    };

                    match ChatRepository::new(state.db.clone()).save_request(metadata).await {
                        Ok(()) => tracing::info!(
                            request_id = %request_id,
                            client_id = %client.client_id,
                            status = "success",
                            "PostgreSQL request metadata saved"
                        ),
                        Err(err) => tracing::error!(
                            request_id = %request_id,
                            client_id = %client.client_id,
                            error = %err,
                            status = "persistence_error",
                            "Failed to persist success request metadata"
                        ),
                    }

                    tracing::info!(
                        request_id = %request_id,
                        client_id = %client.client_id,
                        model = %upstream_response.model,
                        latency_ms = upstream_start.elapsed().as_millis() as u64,
                        result = "success",
                        "Ollama inference completed"
                    );

                    return (StatusCode::OK, Json(body)).into_response();
                }
                Err(outcome) => {
                    if !req.stream {
                        if let Some(cache) = state.cache.clone() {
                            if let Some(token) = pending_lock_token.as_deref() {
                                if let Err(err) = cache.release_pending(&cache_key, token).await {
                                    tracing::error!(request_id = %request_id, client_id = %client.client_id, error = %err, "cache pending lock release failed");
                                }
                            }
                        }
                    }

                    let kind = outcome.app_error_kind();
                    let error_code = match &outcome {
                        RetryOutcome::RetryableConnectionFailure => Some("upstream_failure".to_string()),
                        RetryOutcome::UpstreamTimeout => Some("upstream_timeout".to_string()),
                        RetryOutcome::Permanent(kind) => Some(kind.public_code().to_string()),
                    };

                    let failed_request = NewChatRequest {
                        request_id: request_uuid,
                        completion_id: Some(completion_id.clone()),
                        model: req.model.clone(),
                        status: "failed".to_string(),
                        prompt_tokens: None,
                        completion_tokens: None,
                        total_tokens: None,
                        latency_ms: start.elapsed().as_millis() as i64,
                        error_code,
                    };

                    if let Err(err) = ChatRepository::new(state.db.clone()).save_request(failed_request).await {
                        tracing::error!(
                            request_id = %request_id,
                            client_id = %client.client_id,
                            error = %err,
                            status = "persistence_error",
                            "Failed to persist failed request metadata"
                        );
                    }

                    tracing::error!(
                        request_id = %request_id,
                        client_id = %client.client_id,
                        model = %req.model,
                        error = ?outcome,
                        latency_ms = upstream_start.elapsed().as_millis() as u64,
                        result = "failure",
                        "Ollama inference failed"
                    );

                    return AppError { kind, request_id }.into_response();
                }
            }
        }
        Err(err) => AppError {
            kind: AppErrorKind::InvalidRequest(err),
            request_id,
        }
        .into_response(),
    }
}

async fn request_id_middleware(mut req: Request, next: Next) -> Response {
    use tracing::{Instrument, info_span};

    let start = std::time::Instant::now();
    let request_id = Uuid::new_v4().to_string();
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    req.extensions_mut().insert(request_id.clone());

    tracing::info!(
        request_id = %request_id,
        method = %method,
        path = %path,
        "HTTP request received"
    );

    let span = info_span!(
        "http_request",
        request_id = %request_id,
        method = %method,
        path = %path,
    );

    let mut response = next.run(req).instrument(span).await;
    response.headers_mut().insert("x-request-id", request_id.parse().unwrap());

    tracing::info!(
        request_id = %request_id,
        method = %method,
        path = %path,
        status = response.status().as_u16(),
        latency_ms = start.elapsed().as_millis() as u64,
        "HTTP request completed"
    );

    response
}

pub fn create_app(base_url: impl Into<String>, db: PgPool, settings: AppSettings) -> Router {
    let state = AppState::new(base_url, db, settings);
    create_app_with_state(state)
}

pub fn create_app_with_state(state: AppState) -> Router {
    Router::new()
        .route(
            "/v1/chat/completions",
            post(chat_completions)
                .route_layer(middleware::from_fn_with_state(
                    state.clone(),
                    rate_limit_middleware,
                ))
                .route_layer(middleware::from_fn_with_state(
                    state.clone(),
                    auth_middleware,
                )),
        )
        .route("/health", get(health))
        .layer(DefaultBodyLimit::max(256 * 1024))
        .layer(middleware::from_fn(request_id_middleware))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upstream_failure_is_never_cacheable() {
        assert!(!should_cache_response(false, false));
        assert!(!should_cache_response(true, true));
    }

    #[test]
    fn successful_non_streaming_response_is_cacheable() {
        assert!(should_cache_response(false, true));
    }

    #[tokio::test]
    async fn deadline_expiration_maps_to_timeout() {
        let Ok(pool) = sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai").await else {
            return;
        };

        let state = AppState::new("http://127.0.0.1:1", pool, AppSettings::new("test-secret"));
        let request = OllamaChatRequest {
            model: "llama3.2",
            messages: &[ChatMessageRequest {
                role: ChatRole::User,
                content: "ping".to_string(),
            }],
            stream: false,
        };

        let expired_deadline = tokio::time::Instant::now() - Duration::from_secs(1);
        let result = call_ollama_with_retry_at_deadline(
            &state,
            "http://127.0.0.1:1/api/chat",
            &request,
            expired_deadline,
        )
        .await;

        assert!(matches!(result, Err(RetryOutcome::UpstreamTimeout)));
    }
}
