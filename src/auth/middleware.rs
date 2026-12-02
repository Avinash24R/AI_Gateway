use axum::{
    extract::{Request, State},
    middleware::Next,
    response::{IntoResponse, Response},
};
use uuid::Uuid;

use crate::{
    auth::api_key::{extract_api_key, validate_api_key},
    errors::app_error::{AppError, AppErrorKind},
    services::ollama::AppState,
};


#[derive(Clone, Debug)]
pub struct AuthenticatedClient {
    pub client_id: String,
}

pub async fn auth_middleware(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Result<Response, Response>{

    let provided_key = match extract_api_key(request.headers()) {
        Some(key) => key,
        None => {
            let request_id = request
                .extensions()
                .get::<String>()
                .cloned()
                .unwrap_or_else(|| Uuid::new_v4().to_string());

            tracing::warn!(
                request_id = %request_id,
                result = "missing",
                "Authentication failed"
            );

            return Err(
                AppError {
                    kind: AppErrorKind::Unauthorized,
                    request_id,
                }
                .into_response(),
            );
        }
    };
    let expected_key = &state.settings.gateway_api_key;
    if !validate_api_key(&provided_key, &expected_key) {
        let request_id = request
            .extensions()
            .get::<String>()
            .cloned()
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        tracing::warn!(
            request_id = %request_id,
            result = "invalid",
            "Authentication failed"
        );

        return Err(
            AppError {
                kind: AppErrorKind::Unauthorized,
                request_id,
            }
            .into_response()
        );
    }

    request.extensions_mut().insert(AuthenticatedClient {
        client_id: "default-client".to_string(),
    });

    let request_id = request
        .extensions()
        .get::<String>()
        .cloned()
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    tracing::info!(
        request_id = %request_id,
        client_id = "default-client",
        result = "success",
        "Authentication succeeded"
    );

    Ok(next.run(request).await)
}

#[cfg(test)]
mod test {
    use axum::{
        body::Body,
        http::{Request, StatusCode}
    };
    use tower::ServiceExt;

    use crate::{config::AppSettings, services::ollama::create_app};

    #[tokio::test]
    async fn valid_api_key_is_allowed() {
        let pool = sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai")
            .await
            .unwrap();

        let app = create_app("http://127.0.0.1:1", pool, AppSettings::new("test-secret"));

        let request = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-secret")
            .body(Body::from(
                r#"{
                    "model":"llama3.2",
                    "messages":[{"role":"user","content":"hello"}],
                    "stream":false
                }"#,
            ))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();

        assert_ne!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn invalid_api_key_is_rejected() {
        let pool = sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai")
            .await
            .unwrap();

        let app = create_app("http://127.0.0.1:1", pool, AppSettings::new("test-secret"));

        let request = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("content-type", "application/json")
            .header("authorization", "Bearer wrong-key")
            .body(Body::from(
                r#"{
                    "model":"llama3.2",
                    "messages":[{"role":"user","content":"hello"}],
                    "stream":false
                }"#,
            ))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }


    #[tokio::test]
    async fn missing_api_key_is_rejected() {
        let pool = sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai")
            .await
            .unwrap();

        let app = create_app("http://127.0.0.1:1", pool, AppSettings::new("test-secret"));

        let request = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{
                    "model":"llama3.2",
                    "messages":[{"role":"user","content":"hello"}],
                    "stream":false
                }"#,
            ))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn health_route_is_public() {
        let pool = sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai")
            .await
            .unwrap();

        let app = create_app("http://127.0.0.1:1", pool, AppSettings::new("test-secret"));

        let request = Request::builder()
            .method("GET")
            .uri("/health")
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }
}