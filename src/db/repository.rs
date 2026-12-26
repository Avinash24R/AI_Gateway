use sqlx::{Error, PgPool};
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
    pub client_id: String,
    /// What the caller asked for (e.g. "auto"); `model` is what actually served it.
    pub requested_model: Option<String>,
    pub route: String,
    /// `exact` or `semantic` when a cache served the request.
    pub cache_layer: Option<String>,
    /// `interactive` or `batch`.
    pub origin: String,
    pub cost_usd: f64,
    pub baseline_cost_usd: f64,
    /// TIRAC decision: `cacheable`, `exact_only` or `non_cacheable`; `None` in basic mode.
    pub cache_eligibility: Option<String>,
}

impl Default for NewChatRequest {
    fn default() -> Self {
        Self {
            request_id: Uuid::nil(),
            completion_id: None,
            model: String::new(),
            status: "success".to_string(),
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            latency_ms: 0,
            error_code: None,
            client_id: crate::config::DEFAULT_CLIENT_ID.to_string(),
            requested_model: None,
            route: "explicit".to_string(),
            cache_layer: None,
            origin: "interactive".to_string(),
            cost_usd: 0.0,
            baseline_cost_usd: 0.0,
            cache_eligibility: None,
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
#[cfg(test)]
pub struct ChatRequestRow {
    pub id: Uuid,
    pub request_id: Uuid,
    pub completion_id: Option<String>,
    pub model: String,
    pub status: String,
    pub prompt_tokens: Option<i32>,
    pub completion_tokens: Option<i32>,
    pub total_tokens: Option<i32>,
    pub latency_ms: i64,
    pub error_code: Option<String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Clone, Debug)]
pub struct ChatRepository {
    pool: PgPool,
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
                error_code,
                client_id,
                requested_model,
                route,
                cache_layer,
                origin,
                cost_usd,
                baseline_cost_usd,
                cache_eligibility
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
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
        .bind(request.client_id)
        .bind(request.requested_model)
        .bind(request.route)
        .bind(request.cache_layer)
        .bind(request.origin)
        .bind(request.cost_usd)
        .bind(request.baseline_cost_usd)
        .bind(request.cache_eligibility)
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use sqlx::PgPool;

    use crate::config::get_required_env;

    use super::{ChatRepository, ChatRequestRow, NewChatRequest};

    async fn test_pool() -> PgPool {
        crate::config::load_env();
        let database_url = get_required_env("TEST_DATABASE_URL");

        let pool = PgPool::connect(&database_url)
            .await
            .expect("failed to connect to test database");

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .expect("failed to apply migrations to test database");

        pool
    }

    #[tokio::test]
    async fn save_request_persists_metadata() {
        let pool = test_pool().await;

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
            ..Default::default()
        };

        repository
            .save_request(request.clone())
            .await
            .expect("failed to save request");

        let row = sqlx::query_as::<_, ChatRequestRow>(
            r#"
            SELECT
                id,
                request_id,
                completion_id,
                model,
                status,
                prompt_tokens,
                completion_tokens,
                total_tokens,
                latency_ms,
                error_code,
                created_at
            FROM chat_requests
            WHERE request_id = $1
            "#,
        )
        .bind(request.request_id)
        .fetch_one(&pool)
        .await
        .expect("failed to fetch saved request");

        assert_eq!(row.request_id, request.request_id);
        assert_ne!(row.id, uuid::Uuid::nil());
        assert_eq!(row.completion_id.as_deref(), Some("chatcmpl-test"));
        assert_eq!(row.model, "llama3.2");
        assert_eq!(row.status, "success");
        assert_eq!(row.prompt_tokens, Some(12));
        assert_eq!(row.completion_tokens, Some(8));
        assert_eq!(row.total_tokens, Some(20));
        assert_eq!(row.latency_ms, 345);
        assert_eq!(row.error_code, None);

        let now = Utc::now();
        assert!(row.created_at <= now + chrono::Duration::seconds(5));
        assert!(row.created_at >= now - chrono::Duration::seconds(5));
    }

    #[tokio::test]
    async fn missing_usage_is_null() {
        let pool = test_pool().await;

        let repository = ChatRepository::new(pool.clone());
        let request = NewChatRequest {
            request_id: uuid::Uuid::new_v4(),
            completion_id: Some("chatcmpl-null-usage".to_string()),
            model: "llama3.2".to_string(),
            status: "success".to_string(),
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            latency_ms: 999,
            error_code: None,
            ..Default::default()
        };

        repository
            .save_request(request.clone())
            .await
            .expect("failed to save request with null token count");

        let row = sqlx::query_as::<_, ChatRequestRow>(
            r#"
            SELECT
                id,
                request_id,
                completion_id,
                model,
                status,
                prompt_tokens,
                completion_tokens,
                total_tokens,
                latency_ms,
                error_code,
                created_at
            FROM chat_requests
            WHERE request_id = $1
            "#,
        )
        .bind(request.request_id)
        .fetch_one(&pool)
        .await
        .expect("failed to fetch row with null token counts");

        assert_eq!(row.prompt_tokens, None);
        assert_eq!(row.completion_tokens, None);
        assert_eq!(row.total_tokens, None);
    }

    #[tokio::test]
    async fn invalid_status_fails() {
        let pool = test_pool().await;

        let repository = ChatRepository::new(pool.clone());
        let request = NewChatRequest {
            request_id: uuid::Uuid::new_v4(),
            completion_id: Some("chatcmpl-bad-status".to_string()),
            model: "llama3.2".to_string(),
            status: "padding".to_string(),
            prompt_tokens: Some(4),
            completion_tokens: Some(2),
            total_tokens: Some(6),
            latency_ms: 100,
            error_code: None,
            ..Default::default()
        };

        let err = repository
            .save_request(request.clone())
            .await
            .expect_err("invalid status should fail");

        assert!(matches!(
            err,
            sqlx::Error::Database(ref db_err)
                if db_err.constraint() == Some("chat_requests_status_check")
        ));
    }

    #[tokio::test]
    async fn duplicate_request_id_fails() {
        let pool = test_pool().await;

        let repository = ChatRepository::new(pool);
        let request = NewChatRequest {
            request_id: uuid::Uuid::new_v4(),
            completion_id: Some("chatcmpl-dup".to_string()),
            model: "llama3.2".to_string(),
            status: "success".to_string(),
            prompt_tokens: Some(5),
            completion_tokens: Some(3),
            total_tokens: Some(8),
            latency_ms: 123,
            error_code: None,
            ..Default::default()
        };

        repository
            .save_request(request.clone())
            .await
            .expect("first insert should succeed");

        let err = repository
            .save_request(request)
            .await
            .expect_err("duplicate request_id should fail");

        assert!(matches!(
            err,
            sqlx::Error::Database(ref db_err)
                if db_err.constraint() == Some("chat_requests_request_id_key")
        ));
    }

    #[tokio::test]
    async fn save_failed_request_persists_null_usage() {
        let pool = test_pool().await;

        let repository = ChatRepository::new(pool.clone());
        let request = NewChatRequest {
            request_id: uuid::Uuid::new_v4(),
            completion_id: Some("chatcmpl-failed".to_string()),
            model: "llama3.2".to_string(),
            status: "failed".to_string(),
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            latency_ms: 512,
            error_code: Some("upstream_timeout".to_string()),
            ..Default::default()
        };

        repository
            .save_request(request.clone())
            .await
            .expect("failed to save failed request");

        let row = sqlx::query_as::<_, ChatRequestRow>(
            r#"
            SELECT
                id,
                request_id,
                completion_id,
                model,
                status,
                prompt_tokens,
                completion_tokens,
                total_tokens,
                latency_ms,
                error_code,
                created_at
            FROM chat_requests
            WHERE request_id = $1
            "#,
        )
        .bind(request.request_id)
        .fetch_one(&pool)
        .await
        .expect("failed to fetch failed request");

        assert_eq!(row.status, "failed");
        assert_eq!(row.prompt_tokens, None);
        assert_eq!(row.completion_tokens, None);
        assert_eq!(row.total_tokens, None);
        assert_eq!(row.error_code.as_deref(), Some("upstream_timeout"));
        assert_eq!(row.latency_ms, 512);

        let now = Utc::now();
        assert!(row.created_at <= now + chrono::Duration::seconds(5));
        assert!(row.created_at >= now - chrono::Duration::seconds(5));
    }

    #[tokio::test]
    async fn cache_hit_persists_request_history() {
        let pool = test_pool().await;

        let repository = ChatRepository::new(pool.clone());
        let request = NewChatRequest {
            request_id: uuid::Uuid::new_v4(),
            completion_id: Some("chatcmpl-cache-hit".to_string()),
            model: "llama3.2".to_string(),
            status: "cache_hit".to_string(),
            prompt_tokens: Some(12),
            completion_tokens: Some(8),
            total_tokens: Some(20),
            latency_ms: 2,
            error_code: Some("cache_hit".to_string()),
            ..Default::default()
        };

        repository
            .save_request(request.clone())
            .await
            .expect("failed to save cache hit");

        let row = sqlx::query_as::<_, ChatRequestRow>(
            r#"
            SELECT id, request_id, completion_id, model, status,
                   prompt_tokens, completion_tokens, total_tokens,
                   latency_ms, error_code, created_at
            FROM chat_requests
            WHERE request_id = $1
            "#,
        )
        .bind(request.request_id)
        .fetch_one(&pool)
        .await
        .expect("failed to fetch cache hit");

        assert_eq!(row.status, "cache_hit");
        assert_eq!(row.error_code.as_deref(), Some("cache_hit"));
        assert_eq!(row.total_tokens, Some(20));
    }
}
