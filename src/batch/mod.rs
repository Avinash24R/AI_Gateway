//! Asynchronous batch lane.
//!
//! Non-urgent prompts (summaries, tagging, enrichment) are queued in Postgres
//! and processed by a small, bounded pool of background workers. They go
//! through the same pipeline as interactive calls (routing, both caches,
//! budgets) but can never use more than `BATCH_WORKERS` model slots, so bulk
//! work cannot starve interactive traffic or force you to size hardware for
//! peak load.

use std::time::Duration;

use axum::{
    Json,
    extract::{Extension, Path, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::{
    auth::middleware::AuthenticatedClient,
    errors::app_error::{AppError, AppErrorKind, map_json_rejection},
    models::chat::ChatCompletionRequest,
    rate_limit::middleware::{rate_limit_unavailable_response, rate_limited_response},
    services::{completion::Origin, ollama::AppState},
};

pub const MAX_BATCH_ITEMS: usize = 50;
const MAX_ATTEMPTS: i32 = 3;
const STALE_RUNNING_MINUTES: i32 = 10;
const MAX_THROTTLED_MINUTES: i32 = 60;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchSubmitRequest {
    pub requests: Vec<ChatCompletionRequest>,
}
/// Returns why a submission is invalid, if it is.
pub fn validate_submission(submission: &BatchSubmitRequest) -> Result<(), &'static str> {
    if submission.requests.is_empty() || submission.requests.len() > MAX_BATCH_ITEMS {
        return Err("a batch must contain 1 to 50 requests");
    }
    for request in &submission.requests {
        request.validate()?;
        if request.stream {
            return Err("batch requests cannot use stream=true");
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct ClaimedJob {
    pub id: Uuid,
    pub client_id: String,
    pub scope: String,
    pub request: Value,
    pub attempts: i32,
}

#[derive(Debug, Clone)]
pub struct BatchItem {
    pub index: i32,
    pub status: String,
    pub response: Option<Value>,
    pub error: Option<String>,
}

#[derive(Clone)]
pub struct BatchRepository {
    pool: PgPool,
}

impl BatchRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    #[cfg(test)]
    pub async fn enqueue(
        &self,
        client_id: &str,
        requests: &[ChatCompletionRequest],
    ) -> Result<Uuid, sqlx::Error> {
        self.enqueue_scoped(client_id, crate::config::settings::DEFAULT_SCOPE, requests)
            .await
    }

    /// Stores the verified key's scope with every item so batch answers are
    /// cached in the same partition as interactive ones.
    pub async fn enqueue_scoped(
        &self,
        client_id: &str,
        scope: &str,
        requests: &[ChatCompletionRequest],
    ) -> Result<Uuid, sqlx::Error> {
        let batch_id = Uuid::new_v4();
        let mut tx = self.pool.begin().await?;

        sqlx::query(
            "INSERT INTO batch_client_turns (client_id)
             VALUES ($1)
             ON CONFLICT DO NOTHING",
        )
        .bind(client_id)
        .execute(&mut *tx)
        .await?;

        for (index, request) in requests.iter().enumerate() {
            let payload =
                serde_json::to_value(request).map_err(|e| sqlx::Error::Encode(Box::new(e)))?;
            sqlx::query(
                "INSERT INTO batch_jobs (batch_id, item_index, client_id, request, scope) VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(batch_id)
            .bind(index as i32)
            .bind(client_id)
            .bind(payload)
            .bind(scope)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(batch_id)
    }

    /// Test helper: claims the oldest runnable job of ONE client, so tests that
    /// share the `batch_jobs` table cannot take (or starve) each other's rows.
    #[cfg(test)]
    pub async fn claim_next_for(&self, client_id: &str) -> Result<Option<ClaimedJob>, sqlx::Error> {
        let row = sqlx::query(
            r#"
            UPDATE batch_jobs
            SET status = 'running', started_at = NOW(), attempts = attempts + 1
            WHERE id = (
                SELECT id FROM batch_jobs
                WHERE attempts < $1 AND client_id = $3
                  AND (
                    status = 'queued'
                    OR (status = 'running'
                        AND started_at < NOW() - make_interval(mins => $2))
                  )
                ORDER BY created_at, item_index
                FOR UPDATE SKIP LOCKED
                LIMIT 1
            )
            RETURNING id, client_id, request, attempts, scope
            "#,
        )
        .bind(MAX_ATTEMPTS)
        .bind(STALE_RUNNING_MINUTES)
        .bind(client_id)
        .fetch_optional(&self.pool)
        .await?;

        row.map(|row| {
            Ok(ClaimedJob {
                id: row.try_get("id")?,
                client_id: row.try_get("client_id")?,
                scope: row.try_get("scope")?,
                request: row.try_get("request")?,
                attempts: row.try_get("attempts")?,
            })
        })
        .transpose()
    }

    /// Atomically takes the oldest runnable job. `SKIP LOCKED` lets several
    /// workers poll the same table without blocking or double-processing.
    /// Jobs stuck in `running` (a crashed worker) become runnable again.
    pub async fn claim_next(&self) -> Result<Option<ClaimedJob>, sqlx::Error> {
        let row = sqlx::query(
            r#"
                WITH next_client AS (
                        SELECT turn.client_id
                        FROM batch_client_turns AS turn
                        WHERE NOT EXISTS (
                                SELECT 1 FROM batch_pause WHERE resume_at > NOW()
                        )
                            AND EXISTS (
                                SELECT 1
                                FROM batch_jobs AS candidate
                                WHERE candidate.client_id = turn.client_id
                                    AND candidate.attempts < $1
                                    AND (candidate.run_after IS NULL OR candidate.run_after <= NOW())
                                    AND (
                                        candidate.status = 'queued'
                                        OR (candidate.status = 'running'
                                                AND candidate.started_at < NOW() - make_interval(mins => $2))
                                    )
                            )
                        ORDER BY turn.last_served ASC NULLS FIRST, turn.client_id
                        FOR UPDATE OF turn SKIP LOCKED
                        LIMIT 1
                ),
                next AS (
                        SELECT job.id, client.client_id
                        FROM next_client AS client
                        JOIN LATERAL (
                                SELECT candidate.id
                                FROM batch_jobs AS candidate
                                WHERE candidate.client_id = client.client_id
                                    AND candidate.attempts < $1
                                    AND (candidate.run_after IS NULL OR candidate.run_after <= NOW())
                                    AND (
                                        candidate.status = 'queued'
                                        OR (candidate.status = 'running'
                                                AND candidate.started_at < NOW() - make_interval(mins => $2))
                                    )
                                ORDER BY candidate.created_at, candidate.item_index
                                FOR UPDATE OF candidate SKIP LOCKED
                                LIMIT 1
                        ) AS job ON TRUE
                ),
                claimed AS (
                        UPDATE batch_jobs AS job
                        SET status = 'running', started_at = NOW(), attempts = job.attempts + 1
                        FROM next
                        WHERE job.id = next.id
                        RETURNING job.id, job.client_id, job.request, job.attempts, job.scope
                ),
                served AS (
                        UPDATE batch_client_turns AS turn
                        SET last_served = NOW()
                        FROM claimed
                        WHERE turn.client_id = claimed.client_id
                        RETURNING turn.client_id
                )
                SELECT claimed.id, claimed.client_id, claimed.request, claimed.attempts, claimed.scope
                FROM claimed
                INNER JOIN served USING (client_id)
            "#,
        )
        .bind(MAX_ATTEMPTS)
        .bind(STALE_RUNNING_MINUTES)
        .fetch_optional(&self.pool)
        .await?;

        row.map(|row| {
            Ok(ClaimedJob {
                id: row.try_get("id")?,
                client_id: row.try_get("client_id")?,
                scope: row.try_get("scope")?,
                request: row.try_get("request")?,
                attempts: row.try_get("attempts")?,
            })
        })
        .transpose()
    }

    pub async fn complete(&self, id: Uuid, response: &Value) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE batch_jobs SET status = 'completed', response = $2, error = NULL, finished_at = NOW() WHERE id = $1",
        )
        .bind(id)
        .bind(response)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn requeue(&self, id: Uuid, error: &str) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE batch_jobs SET status = 'queued', error = $2 WHERE id = $1")
            .bind(id)
            .bind(error)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Defers an overloaded job without incrementing its retry attempt.
    /// Returns false when the job has remained throttled for too long and is
    /// marked failed instead of being deferred again.
    pub async fn defer_throttled(
        &self,
        id: Uuid,
        error: &str,
        retry_after_seconds: u64,
    ) -> Result<bool, sqlx::Error> {
        let retry_after_seconds =
            retry_after_seconds.clamp(1, MAX_THROTTLED_MINUTES as u64 * 60) as i32;
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(
            r#"
            UPDATE batch_jobs
            SET status = CASE
                    WHEN throttled_since IS NOT NULL
                     AND throttled_since <= NOW() - make_interval(mins => $4)
                    THEN 'failed'
                    ELSE 'queued'
                END,
                attempts = GREATEST(attempts - 1, 0),
                error = $2,
                run_after = CASE
                    WHEN throttled_since IS NOT NULL
                     AND throttled_since <= NOW() - make_interval(mins => $4)
                    THEN NULL
                    ELSE NOW() + make_interval(secs => $3::DOUBLE PRECISION)
                END,
                throttled_since = COALESCE(throttled_since, NOW()),
                finished_at = CASE
                    WHEN throttled_since IS NOT NULL
                     AND throttled_since <= NOW() - make_interval(mins => $4)
                    THEN NOW()
                    ELSE NULL
                END
            WHERE id = $1
            RETURNING client_id, status = 'queued' AS deferred
            "#,
        )
        .bind(id)
        .bind(error)
        .bind(retry_after_seconds)
        .bind(MAX_THROTTLED_MINUTES)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(row) = row else {
            tx.commit().await?;
            return Ok(false);
        };
        let deferred: bool = row.try_get("deferred")?;
        if deferred {
            sqlx::query(
                r#"
                INSERT INTO batch_pause (id, resume_at)
                VALUES (TRUE, NOW() + make_interval(secs => $1::DOUBLE PRECISION))
                ON CONFLICT (id) DO UPDATE
                SET resume_at = GREATEST(batch_pause.resume_at, EXCLUDED.resume_at)
                "#,
            )
            .bind(retry_after_seconds)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(deferred)
    }

    pub async fn fail(&self, id: Uuid, error: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE batch_jobs SET status = 'failed', error = $2, finished_at = NOW() WHERE id = $1",
        )
        .bind(id)
        .bind(error)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Marks jobs whose worker died on their last attempt as failed.
    /// Deletes finished batch rows (prompts and answers) older than `days`.
    /// Queued and running rows are never touched.
    pub async fn purge_finished(&self, days: u32) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(
            "DELETE FROM batch_jobs WHERE status IN ('completed', 'failed') \
             AND COALESCE(finished_at, created_at) < NOW() - make_interval(days => $1)",
        )
        .bind(days as i32)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    pub async fn expire_exhausted(&self) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE batch_jobs
            SET status = 'failed', error = 'worker stopped before finishing', finished_at = NOW()
            WHERE status = 'running'
              AND attempts >= $1
              AND started_at < NOW() - make_interval(mins => $2)
            "#,
        )
        .bind(MAX_ATTEMPTS)
        .bind(STALE_RUNNING_MINUTES)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// Items of a batch, only if it belongs to `client_id`.
    pub async fn items(
        &self,
        batch_id: Uuid,
        client_id: &str,
    ) -> Result<Vec<BatchItem>, sqlx::Error> {
        let rows = sqlx::query(
            "SELECT item_index, status, response, error FROM batch_jobs WHERE batch_id = $1 AND client_id = $2 ORDER BY item_index",
        )
        .bind(batch_id)
        .bind(client_id)
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter()
            .map(|row| {
                Ok(BatchItem {
                    index: row.try_get("item_index")?,
                    status: row.try_get("status")?,
                    response: row.try_get("response")?,
                    error: row.try_get("error")?,
                })
            })
            .collect()
    }
}

/// Tests that start background workers or inspect the shared queue take this
/// lock, so a running worker cannot claim another test's rows.
#[cfg(test)]
pub(crate) fn queue_test_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

pub fn summarize(batch_id: Uuid, items: &[BatchItem]) -> Value {
    let count = |status: &str| items.iter().filter(|item| item.status == status).count();
    let (queued, running, completed, failed) = (
        count("queued"),
        count("running"),
        count("completed"),
        count("failed"),
    );

    let status = if queued + running > 0 {
        "processing"
    } else if failed > 0 {
        "completed_with_errors"
    } else {
        "completed"
    };

    json!({
        "batch_id": batch_id,
        "status": status,
        "total": items.len(),
        "counts": {
            "queued": queued,
            "running": running,
            "completed": completed,
            "failed": failed,
        },
        "items": items.iter().map(|item| json!({
            "index": item.index,
            "status": item.status,
            "response": item.response,
            "error": item.error,
        })).collect::<Vec<_>>(),
    })
}

pub async fn submit_batch(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    Extension(client): Extension<AuthenticatedClient>,
    body: Result<Json<BatchSubmitRequest>, JsonRejection>,
) -> Response {
    let submission = match body {
        Ok(Json(submission)) => submission,
        Err(rejection) => {
            return AppError {
                kind: map_json_rejection(&rejection),
                request_id,
            }
            .into_response();
        }
    };

    if let Err(message) = validate_submission(&submission) {
        return AppError {
            kind: AppErrorKind::InvalidRequest(message),
            request_id,
        }
        .into_response();
    }

    if state.batch_workers == 0 {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": {
                "code": "batch_disabled",
                "message": "The batch lane is disabled on this deployment",
                "request_id": request_id,
            }})),
        )
            .into_response();
    }

    if let Some(rate_limiter) = &state.rate_limiter {
        let request_count = submission.requests.len() as u64;
        if !rate_limiter.can_ever_allow(request_count) {
            return rate_limited_response(&request_id, 1);
        }

        match rate_limiter
            .check_and_consume_requests(&client.client_id, request_count)
            .await
        {
            Ok(decision) if decision.allowed => {}
            Ok(decision) => {
                return rate_limited_response(
                    &request_id,
                    decision.retry_after_seconds.unwrap_or(1),
                );
            }
            Err(err) => {
                eprintln!(
                    "batch rate limiter unavailable for client {}: {err}",
                    client.client_id
                );
                return rate_limit_unavailable_response(&request_id);
            }
        }
    }

    match BatchRepository::new(state.db.clone())
        .enqueue_scoped(&client.client_id, &client.scope, &submission.requests)
        .await
    {
        Ok(batch_id) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "batch_id": batch_id,
                "status": "processing",
                "total": submission.requests.len(),
                "status_url": format!("/v1/batches/{batch_id}"),
            })),
        )
            .into_response(),
        Err(err) => {
            eprintln!("failed to enqueue batch for request_id={request_id}: {err}");
            AppError {
                kind: AppErrorKind::InternalServerError,
                request_id,
            }
            .into_response()
        }
    }
}

pub async fn get_batch(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    Extension(client): Extension<AuthenticatedClient>,
    Path(batch_id): Path<Uuid>,
) -> Response {
    match BatchRepository::new(state.db.clone())
        .items(batch_id, &client.client_id)
        .await
    {
        Ok(items) if items.is_empty() => AppError {
            kind: AppErrorKind::NotFound,
            request_id,
        }
        .into_response(),
        Ok(items) => (StatusCode::OK, Json(summarize(batch_id, &items))).into_response(),
        Err(err) => {
            eprintln!("failed to load batch {batch_id}: {err}");
            AppError {
                kind: AppErrorKind::InternalServerError,
                request_id,
            }
            .into_response()
        }
    }
}

pub fn spawn_workers(state: AppState) -> Vec<tokio::task::JoinHandle<()>> {
    let mut workers = Vec::with_capacity(state.batch_workers);
    for worker in 0..state.batch_workers {
        let state = state.clone();
        workers.push(tokio::spawn(async move {
            worker_loop(state, worker).await;
        }));
    }
    workers
}

async fn worker_loop(state: AppState, worker: usize) {
    let repo = BatchRepository::new(state.db.clone());
    eprintln!("batch worker {worker} started");
    let mut last_purge = std::time::Instant::now() - Duration::from_secs(3600);

    loop {
        // One worker enforces retention so customer content does not pile up.
        if worker == 0 && last_purge.elapsed() >= Duration::from_secs(600) {
            last_purge = std::time::Instant::now();
            match repo.purge_finished(state.batch_retention_days).await {
                Ok(0) => {}
                Ok(n) => {
                    crate::metrics::global()
                        .batch_rows_purged
                        .fetch_add(n, std::sync::atomic::Ordering::Relaxed);
                    eprintln!("batch retention: deleted {n} finished rows");
                }
                Err(err) => eprintln!("batch retention failed: {err}"),
            }
        }

        match repo.claim_next().await {
            Ok(Some(job)) => process_job(&state, &repo, job).await,
            Ok(None) => {
                if let Err(err) = repo.expire_exhausted().await {
                    eprintln!("batch worker {worker}: expire failed: {err}");
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(err) => {
                eprintln!("batch worker {worker}: claim failed: {err}");
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        }
    }
}

fn is_retryable(kind: &AppErrorKind) -> bool {
    matches!(
        kind,
        AppErrorKind::UpstreamTimeout
            | AppErrorKind::UpstreamFailure
            | AppErrorKind::RetryableConnectionFailure
            | AppErrorKind::CacheProcessingTimeout
    )
}

async fn process_job(state: &AppState, repo: &BatchRepository, job: ClaimedJob) {
    let request = match serde_json::from_value::<ChatCompletionRequest>(job.request.clone()) {
        Ok(request) => request,
        Err(err) => {
            let _ = repo
                .fail(job.id, &format!("stored request is invalid: {err}"))
                .await;
            return;
        }
    };

    let ctx = crate::cache::policy::CacheContext {
        trusted_scope: job.scope.clone(),
        ..Default::default()
    };
    let outcome = crate::services::completion::run_completion_with(
        state,
        &job.client_id,
        Uuid::new_v4(),
        request,
        Origin::Batch,
        &ctx,
    )
    .await;

    let saved = match outcome {
        Ok(outcome) => match serde_json::to_value(&outcome.response) {
            Ok(response) => repo.complete(job.id, &response).await,
            Err(err) => {
                repo.fail(job.id, &format!("response could not be stored: {err}"))
                    .await
            }
        },
        Err(AppErrorKind::Overloaded {
            retry_after_seconds,
        }) => match repo
            .defer_throttled(job.id, "overloaded", retry_after_seconds)
            .await
        {
            Ok(true) => Ok(()),
            Ok(false) => {
                eprintln!(
                    "batch job {} exceeded the maximum provider throttle duration",
                    job.id
                );
                Ok(())
            }
            Err(err) => Err(err),
        },
        Err(kind) if is_retryable(&kind) && job.attempts < MAX_ATTEMPTS => {
            let result = repo.requeue(job.id, kind.public_code()).await;
            // Back off so a down model server is not hammered by retries.
            tokio::time::sleep(Duration::from_secs(2 * job.attempts as u64)).await;
            result
        }
        Err(kind) => repo.fail(job.id, kind.public_code()).await,
    };

    if let Err(err) = saved {
        eprintln!("failed to update batch job {}: {err}", job.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::chat::{ChatMessageRequest, ChatRole};

    fn request(stream: bool) -> ChatCompletionRequest {
        ChatCompletionRequest {
            model: "auto".to_string(),
            messages: vec![ChatMessageRequest {
                role: ChatRole::User,
                content: "Summarize this ticket".to_string(),
            }],
            stream,
            max_tokens: None,
            temperature: None,
        }
    }

    #[test]
    fn submission_limits_are_enforced() {
        assert!(validate_submission(&BatchSubmitRequest { requests: vec![] }).is_err());
        assert!(
            validate_submission(&BatchSubmitRequest {
                requests: vec![request(false); MAX_BATCH_ITEMS + 1]
            })
            .is_err()
        );
        assert!(
            validate_submission(&BatchSubmitRequest {
                requests: vec![request(false); MAX_BATCH_ITEMS]
            })
            .is_ok()
        );
    }

    #[test]
    fn streaming_items_are_rejected() {
        assert!(
            validate_submission(&BatchSubmitRequest {
                requests: vec![request(true)]
            })
            .is_err()
        );
    }

    #[test]
    fn summary_reports_overall_status() {
        let item = |status: &str| BatchItem {
            index: 0,
            status: status.to_string(),
            response: None,
            error: None,
        };
        let id = Uuid::new_v4();

        assert_eq!(
            summarize(id, &[item("completed"), item("running")])["status"],
            "processing"
        );
        assert_eq!(
            summarize(id, &[item("completed"), item("failed")])["status"],
            "completed_with_errors"
        );
        assert_eq!(summarize(id, &[item("completed")])["status"], "completed");
        assert_eq!(
            summarize(id, &[item("completed"), item("failed")])["counts"]["failed"],
            1
        );
    }

    #[test]
    fn only_transient_errors_are_retried() {
        assert!(is_retryable(&AppErrorKind::UpstreamTimeout));
        assert!(!is_retryable(&AppErrorKind::ModelUnavailable));
        assert!(!is_retryable(&AppErrorKind::BudgetExceeded {
            retry_after_seconds: 5
        }));
    }

    async fn pool() -> PgPool {
        crate::config::load_env();
        let pool = PgPool::connect(&crate::config::get_required_env("TEST_DATABASE_URL"))
            .await
            .expect("test database must be running");
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        pool
    }

    #[tokio::test]
    async fn enqueue_claim_complete_roundtrip() {
        let _queue = super::queue_test_lock().lock().await;
        let pool = pool().await;
        let repo = BatchRepository::new(pool.clone());
        let client = format!("batch-test-{}", Uuid::new_v4());

        let batch_id = repo
            .enqueue(&client, &[request(false), request(false)])
            .await
            .unwrap();

        // Only this client's rows are claimed: other tests share the table.
        let mut mine = Vec::new();
        while let Some(job) = repo.claim_next_for(&client).await.unwrap() {
            repo.complete(job.id, &json!({"ok": true})).await.unwrap();
            mine.push(job);
        }
        assert_eq!(mine.len(), 2);
        assert!(mine.iter().all(|job| job.attempts == 1));

        let items = repo.items(batch_id, &client).await.unwrap();
        assert_eq!(items.len(), 2);
        assert!(items.iter().all(|item| item.status == "completed"));
        assert_eq!(summarize(batch_id, &items)["status"], "completed");

        // Another client must not see this batch.
        assert!(
            repo.items(batch_id, "someone-else")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn two_workers_never_claim_the_same_job() {
        let _queue = super::queue_test_lock().lock().await;
        let pool = pool().await;
        let repo = BatchRepository::new(pool.clone());
        let client = format!("batch-race-{}", Uuid::new_v4());
        let requests = vec![request(false); 10];
        let batch_id = repo.enqueue(&client, &requests).await.unwrap();

        let mut handles = Vec::new();
        for _ in 0..4 {
            let repo = repo.clone();
            let client = client.clone();
            handles.push(tokio::spawn(async move {
                let mut claimed = Vec::new();
                while let Some(job) = repo.claim_next_for(&client).await.unwrap() {
                    claimed.push(job.id);
                }
                claimed
            }));
        }

        let mut all = Vec::new();
        for handle in handles {
            all.extend(handle.await.unwrap());
        }

        let total = all.len();
        all.sort();
        all.dedup();
        assert_eq!(total, all.len(), "a job was claimed twice");
        assert_eq!(all.len(), 10);

        let items = repo.items(batch_id, &client).await.unwrap();
        assert!(items.iter().all(|item| item.status == "running"));
    }
}

