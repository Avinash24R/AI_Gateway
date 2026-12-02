use axum::{
    extract::{Request, State},
    http::{header::RETRY_AFTER, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use uuid::Uuid;

use crate::{
    auth::middleware::AuthenticatedClient,
    errors::app_error::{AppError, AppErrorKind},
    services::ollama::AppState,
};

fn rate_limited_response(request_id: &str, retry_after_seconds: u64) -> Response {
    let body = json!({
        "error": {
            "code": "rate_limited",
            "message": "Too many requests. Please retry later.",
            "request_id": request_id,
            "retry_after_seconds": retry_after_seconds,
        }
    });

    (
        StatusCode::TOO_MANY_REQUESTS,
        [(RETRY_AFTER, retry_after_seconds.to_string())],
        Json(body),
    )
        .into_response()
}

fn rate_limit_unavailable_response(request_id: &str) -> Response {
    let body = json!({
        "error": {
            "code": "rate_limit_unavailable",
            "message": "Rate limiting service is temporarily unavailable. Please retry later.",
            "request_id": request_id,
        }
    });

    (StatusCode::SERVICE_UNAVAILABLE, [(RETRY_AFTER, "1")], Json(body)).into_response()
}

pub async fn rate_limit_middleware(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Result<Response, Response> {
    let Some(rate_limiter) = state.rate_limiter.clone() else {
        return Ok(next.run(request).await);
    };

    let request_id = request
        .extensions()
        .get::<String>()
        .cloned()
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let client_id = request
        .extensions()
        .get::<AuthenticatedClient>()
        .map(|client| client.client_id.clone())
        .ok_or_else(|| {
            AppError {
                kind: AppErrorKind::Unauthorized,
                request_id: request_id.clone(),
            }
            .into_response()
        })?;

    match rate_limiter.check_and_consume(&client_id).await {
        Ok(decision) if decision.allowed => {
            tracing::info!(
                request_id = %request_id,
                client_id = %client_id,
                result = "allowed",
                "Rate limit check allowed request"
            );
            Ok(next.run(request).await)
        }
        Ok(decision) => {
            let retry_after = decision.retry_after_seconds.unwrap_or(1);
            tracing::warn!(
                request_id = %request_id,
                client_id = %client_id,
                retry_after_seconds = retry_after,
                result = "rejected",
                "Rate limit rejected request"
            );
            Err(rate_limited_response(&request_id, retry_after))
        }
        Err(err) => {
            tracing::error!(
                request_id = %request_id,
                client_id = %client_id,
                error = %err,
                result = "redis_error",
                "Rate limit Redis unavailable"
            );
            Err(rate_limit_unavailable_response(&request_id))
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
        routing::get,
        Router,
    };
    use tower::ServiceExt;

    use super::*;
    use crate::{
        auth::middleware::AuthenticatedClient,
        config::AppSettings,
        rate_limit::redis::{RateLimitConfig, RateLimiter},
        services::ollama::create_app,
    };

    #[tokio::test]
    async fn rate_limiter_disabled_allows_request() {
        let pool = sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai")
            .await
            .unwrap();

        let mut app_state = crate::services::ollama::AppState::new(
            "http://127.0.0.1:1",
            pool,
            AppSettings::new("test-secret"),
        );
        app_state.rate_limiter = None;

        let app = Router::new()
            .route(
                "/test",
                get(|| async { StatusCode::OK }).route_layer(axum::middleware::from_fn_with_state(
                    app_state.clone(),
                    rate_limit_middleware,
                )),
            )
            .with_state(app_state);

        let request = Request::builder()
            .method("GET")
            .uri("/test")
            .extension(AuthenticatedClient {
                client_id: "user-1".to_string(),
            })
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn missing_authenticated_client_is_rejected() {
        let pool = sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai")
            .await
            .unwrap();

        let app = create_app("http://127.0.0.1:1", pool, AppSettings::new("test-secret"));
        let request = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"model":"llama3.2","messages":[{"role":"user","content":"hello"}],"stream":false}"#,
            ))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn valid_api_key_with_enabled_redis_is_rate_limited() {
        let client = redis::Client::open("redis://127.0.0.1:6379/0")
            .expect("invalid Redis URL");

        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .expect("Redis must be running for this integration test");

        let _: () = redis::cmd("DEL")
            .arg("rate_limit:default-client")
            .query_async(&mut conn)
            .await
            .unwrap();

        let pool = sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai")
            .await
            .unwrap();

        let mut state = crate::services::ollama::AppState::new(
            "http://127.0.0.1:1",
            pool,
            AppSettings::new("test-secret"),
        );
        state.rate_limiter = Some(RateLimiter::new(
            client,
            RateLimitConfig::new(true, 1, 0.000001, 1),
        ));

        let app = crate::services::ollama::create_app_with_state(state);

        let first = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-secret")
            .body(Body::from(
                r#"{"model":"llama3.2","messages":[{"role":"user","content":"hello"}],"stream":false}"#,
            ))
            .unwrap();

        let second = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-secret")
            .body(Body::from(
                r#"{"model":"llama3.2","messages":[{"role":"user","content":"hello"}],"stream":false}"#,
            ))
            .unwrap();

        let first_response = app.clone().oneshot(first).await.unwrap();
        let second_response = app.oneshot(second).await.unwrap();

        assert_ne!(first_response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(second_response.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn redis_unavailable_returns_503() {
        let state = crate::services::ollama::AppState::new(
            "http://127.0.0.1:1",
            sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai")
                .await
                .unwrap(),
            AppSettings::new("test-secret"),
        );

        let app_state = crate::services::ollama::AppState {
            rate_limiter: Some(RateLimiter::new(
                redis::Client::open("redis://127.0.0.1:6399/0").unwrap(),
                RateLimitConfig::new(true, 5, 1.0, 1),
            )),
            ..state
        };

        let app = Router::new()
            .route(
                "/guarded",
                get(|| async { StatusCode::OK }).route_layer(axum::middleware::from_fn_with_state(
                    app_state.clone(),
                    rate_limit_middleware,
                )),
            )
            .with_state(app_state);

        let request = Request::builder()
            .method("GET")
            .uri("/guarded")
            .extension(AuthenticatedClient {
                client_id: "user-1".to_string(),
            })
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}