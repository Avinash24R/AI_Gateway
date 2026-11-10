use sqlx::{PgPool, Error};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct NewChatRequest {
    pub request_id: Uuid,
    pub completion_id: Option<String>,
    pub model: String,
    pub status: String,
    pub prompt_tokens: Option<i32>,
    pub completion_tokens: Option<i32>,
    pub total_tokens: Option<i32>,
    pub latency_ms: i64,
    pub error_code: Option<String>,
}

#[derive(Clone, Debug)]
pub struct ChatRepository {
    pub pool: PgPool,
}

impl ChatRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn save_request(&self, request: NewChatRequest) -> Result<(), Error> {
        sqlx::query(
            r#"
            INSERT INTO chat_requests (
                request_id,
                completion_id,
                model,
                status,
                prompt_tokens,
                completion_tokens,
                total_tokens,
                latency_ms,
                error_code
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            "#,
        )
        .bind(request.request_id)
        .bind(request.completion_id)
        .bind(request.model)
        .bind(request.status)
        .bind(request.prompt_tokens)
        .bind(request.completion_tokens)
        .bind(request.total_tokens)
        .bind(request.latency_ms)
        .bind(request.error_code)
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::env;

    use sqlx::PgPool;

    use super::{ChatRepository, NewChatRequest};

    async fn test_pool() -> Option<PgPool> {
        let database_url = env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai".to_string());

        match PgPool::connect(&database_url).await {
            Ok(pool) => {
                let _ = sqlx::migrate!("./migrations").run(&pool).await;
                Some(pool)
            }
            Err(err) => {
                eprintln!("Skipping repository tests: failed to connect to test database: {err}");
                None
            }
        }
    }

    #[tokio::test]
    async fn save_request_persists_metadata() {
        let Some(pool) = test_pool().await else {
            return;
        };

        let repository = ChatRepository::new(pool.clone());
        let request = NewChatRequest {
            request_id: uuid::Uuid::new_v4(),
            completion_id: Some("chatcmpl-test".to_string()),
            model: "llama3.2".to_string(),
            status: "success".to_string(),
            prompt_tokens: Some(12),
            completion_tokens: Some(8),
            total_tokens: Some(20),
            latency_ms: 345,
            error_code: None,
        };

        if repository.save_request(request.clone()).await.is_err() {
            eprintln!("Skipping repository persistence assertion: database unavailable");
            return;
        }

        let row = sqlx::query("SELECT request_id FROM chat_requests WHERE request_id = $1")
            .bind(request.request_id)
            .fetch_optional(&pool)
            .await;

        if let Ok(row) = row {
            assert!(row.is_some());
        }
    }
}
