//! The request pipeline shared by the live API and the batch worker.
//!
//! Order of work (cheapest first, so most traffic never reaches a model):
//! 1. route the model (`auto` -> small/large)
//! 2. exact cache  3. semantic cache  4. single-flight lock
//! 5. atomically reserve daily budget immediately before upstream dispatch
//! 6. upstream call (escalating small -> large if the small model is missing)
//! 7. durably settle usage, store complete responses, persist request metadata

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::sync::oneshot;
use uuid::Uuid;

use crate::{
    budget::{BudgetReservation, DEFAULT_MAX_OUTPUT_TOKENS, ReservationResult},
    cache::{
        Flight, build_cache_key,
        policy::{CacheContext, CachePolicy, Eligibility},
        semantic,
    },
    db::repository::{ChatRepository, NewChatRequest},
    errors::app_error::AppErrorKind,
    models::chat::{
        ChatChoice, ChatCompletionRequest, ChatMessageResponse, ChatResponse, OllamaChatRequest,
        OllamaChatResponse, OllamaOptions, Usage,
    },
    router::RouteDecision,
    services::{
        drain::Drain,
        ollama::{
            AppState, RetryOutcome, call_ollama_with_retry, fresh_cache_hit, should_cache_response,
        },
    },
};

const DB_WRITE_GRACE: Duration = Duration::from_secs(10);
const FOLLOWER_WAIT: Duration = Duration::from_secs(125);
const PROMPT_MESSAGE_TOKEN_OVERHEAD: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Interactive,
    Batch,
}

impl Origin {
    fn as_str(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Batch => "batch",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServedBy {
    ExactCache,
    SemanticCache,
    Upstream,
}

impl ServedBy {
    pub fn header_value(self) -> &'static str {
        match self {
            Self::ExactCache => "exact",
            Self::SemanticCache => "semantic",
            Self::Upstream => "miss",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompletionOutcome {
    pub response: ChatResponse,
    pub served_by: ServedBy,
    pub route: &'static str,
    pub route_reason: String,
    pub cost_usd: f64,
    pub baseline_cost_usd: f64,
    pub similarity: Option<f32>,
    /// TIRAC classification (`cacheable`, `exact_only`, `non_cacheable`); `None` in basic mode.
    pub eligibility: Option<&'static str>,
}

impl CompletionOutcome {
    pub fn saved_usd(&self) -> f64 {
        (self.baseline_cost_usd - self.cost_usd).max(0.0)
    }
}

/// Owns everything needed to persist metadata after the request task is gone.
#[derive(Clone)]
struct Recorder {
    db: sqlx::PgPool,
    pricing: crate::cost::PricingTable,
    drain: Drain,
    db_write_semaphore: Arc<tokio::sync::Semaphore>,
    client_id: String,
    request_id: Uuid,
    requested_model: String,
    origin: Origin,
    start: Instant,
    eligibility: Option<&'static str>,
}

impl Recorder {
    fn row(&self, status: &str, model: &str, route: &str) -> NewChatRequest {
        NewChatRequest {
            request_id: self.request_id,
            model: model.to_string(),
            status: status.to_string(),
            latency_ms: self.start.elapsed().as_millis() as i64,
            client_id: self.client_id.clone(),
            requested_model: Some(self.requested_model.clone()),
            route: route.to_string(),
            origin: self.origin.as_str().to_string(),
            cache_eligibility: self.eligibility.map(str::to_string),
            ..NewChatRequest::default()
        }
    }

    async fn save(&self, row: NewChatRequest) {
        let request_id = self.request_id;
        let db = self.db.clone();
        let drain = self.drain.clone();
        let semaphore = self.db_write_semaphore.clone();
        let guard = drain.guard();
        let (done, finished) = oneshot::channel();

        tokio::spawn(async move {
            let _guard = guard;
            let started = Instant::now();
            let result = match semaphore.acquire_owned().await {
                Ok(_permit) => ChatRepository::new(db).save_request(row).await,
                Err(_) => Err(sqlx::Error::Protocol(
                    "database write semaphore closed".into(),
                )),
            };
            crate::metrics::global()
                .db_write_duration
                .observe(started.elapsed());
            match result {
                Ok(()) => {}
                Err(err) => {
                    crate::metrics::global()
                        .db_write_errors
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    eprintln!(
                        "failed to persist chat request metadata for request_id={request_id}: {err}"
                    );
                }
            }
            let _ = done.send(());
        });

        if tokio::time::timeout(DB_WRITE_GRACE, finished)
            .await
            .is_err()
        {
            eprintln!("database write continues in background for request_id={request_id}");
        }
    }

    async fn failure(&self, model: &str, route: &str, completion_id: Option<String>, code: &str) {
        let mut row = self.row("failed", model, route);
        row.completion_id = completion_id;
        row.error_code = Some(code.to_string());
        self.save(row).await;
    }

    async fn billable_failure(
        &self,
        model: &str,
        route: &str,
        completion_id: String,
        code: &str,
        usage: &Usage,
    ) {
        let mut row = self.row("failed", model, route);
        row.completion_id = Some(completion_id);
        row.error_code = Some(code.to_string());
        row.prompt_tokens = Some(usage.prompt_tokens as i32);
        row.completion_tokens = Some(usage.completion_tokens as i32);
        row.total_tokens = Some(usage.total_tokens as i32);
        row.cost_usd = self
            .pricing
            .cost_usd(model, usage.prompt_tokens, usage.completion_tokens);
        row.baseline_cost_usd = self
            .pricing
            .baseline_cost_usd(usage.prompt_tokens, usage.completion_tokens);
        self.save(row).await;
    }

    async fn cache_hit(
        &self,
        cached: ChatResponse,
        layer: ServedBy,
        decision: &RouteDecision,
        similarity: Option<f32>,
    ) -> CompletionOutcome {
        let response = fresh_cache_hit(cached);
        let usage = &response.usage;
        let baseline = self
            .pricing
            .baseline_cost_usd(usage.prompt_tokens, usage.completion_tokens);

        let mut row = self.row("cache_hit", &response.model, decision.route);
        row.completion_id = Some(response.id.clone());
        row.prompt_tokens = Some(usage.prompt_tokens as i32);
        row.completion_tokens = Some(usage.completion_tokens as i32);
        row.total_tokens = Some(usage.total_tokens as i32);
        row.cache_layer = Some(
            match layer {
                ServedBy::SemanticCache => "semantic",
                _ => "exact",
            }
            .to_string(),
        );
        row.baseline_cost_usd = baseline;
        self.save(row).await;

        CompletionOutcome {
            response,
            served_by: layer,
            route: decision.route,
            route_reason: decision.reason.clone(),
            cost_usd: 0.0,
            baseline_cost_usd: baseline,
            similarity,
            eligibility: self.eligibility,
        }
    }
}

async fn call_model(
    state: &AppState,
    url: &str,
    request: &ChatCompletionRequest,
    model: &str,
) -> Result<OllamaChatResponse, RetryOutcome> {
    let upstream_request = OllamaChatRequest {
        model,
        messages: &request.messages,
        stream: false,
        options: OllamaOptions::from_request(request),
    };
    call_ollama_with_retry(state, url, &upstream_request).await
}

fn build_response(upstream: &OllamaChatResponse, completion_id: &str) -> ChatResponse {
    let prompt_tokens = upstream.prompt_eval_count.unwrap_or(0);
    let completion_tokens = upstream.eval_count.unwrap_or(0);

    ChatResponse {
        id: completion_id.to_string(),
        object: "chat.completion".to_string(),
        created: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
        model: upstream.model.clone(),
        choices: vec![ChatChoice {
            index: 0,
            message: ChatMessageResponse {
                role: upstream.message.role.clone(),
                content: upstream.message.content.clone(),
            },
            finish_reason: match upstream.done_reason.as_deref() {
                Some("length") => "length".to_string(),
                _ => "stop".to_string(),
            },
        }],
        usage: Usage {
            prompt_tokens,
            completion_tokens,
            total_tokens: prompt_tokens + completion_tokens,
        },
    }
}

fn estimate_reservation_tokens(request: &ChatCompletionRequest) -> u64 {
    let prompt_bytes = request.messages.iter().fold(0usize, |total, message| {
        total
            .saturating_add(message.content.len())
            .saturating_add(PROMPT_MESSAGE_TOKEN_OVERHEAD)
    });
    u64::try_from(prompt_bytes)
        .unwrap_or(u64::MAX)
        .saturating_add(u64::from(
            request.max_tokens.unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS),
        ))
        .max(1)
}

fn failure_code(outcome: &RetryOutcome) -> String {
    match outcome {
        RetryOutcome::RetryableConnectionFailure => "upstream_failure".to_string(),
        RetryOutcome::UpstreamTimeout => "upstream_timeout".to_string(),
        RetryOutcome::Permanent(kind) => kind.public_code().to_string(),
    }
}

#[cfg(test)]
pub async fn run_completion(
    state: &AppState,
    client_id: &str,
    request_id: Uuid,
    req: ChatCompletionRequest,
    origin: Origin,
) -> Result<CompletionOutcome, AppErrorKind> {
    run_completion_with(
        state,
        client_id,
        request_id,
        req,
        origin,
        &CacheContext::default(),
    )
    .await
}

/// What the cache policy decided for one request.
struct CachePlan {
    cache_key: String,
    semantic_ctx: Option<String>,
    cacheable: bool,
    eligibility: Option<&'static str>,
    /// Extra similarity floor for this category (the configured one still applies).
    semantic_threshold: f32,
    /// Shorter lifetime for risky categories.
    ttl_override: Option<u64>,
}

async fn plan_cache(
    state: &AppState,
    client_id: &str,
    req: &ChatCompletionRequest,
    ctx: &CacheContext,
) -> Result<CachePlan, AppErrorKind> {
    let streaming = req.stream;
    match &state.policy {
        CachePolicy::Basic => Ok(CachePlan {
            cache_key: build_cache_key(client_id, req).map_err(|_| AppErrorKind::InvalidJson)?,
            semantic_ctx: if !streaming && state.semantic.is_some() {
                // Embedding model is part of the group key: vectors from
                // different models are not comparable.
                let model = state.embedder.as_ref().map(|e| e.model()).unwrap_or("");
                semantic::context_key(client_id, req).map(|key| format!("{key}:{model}"))
            } else {
                None
            },
            cacheable: !streaming,
            eligibility: None,
            semantic_threshold: 0.0,
            ttl_override: None,
        }),
        CachePolicy::Tirac(policy) => {
            let decision = policy.classify(req, ctx.mode);
            let blocked = || CachePlan {
                cache_key: String::new(),
                semantic_ctx: None,
                cacheable: false,
                eligibility: Some(Eligibility::NonCacheable.as_str()),
                semantic_threshold: 0.0,
                ttl_override: None,
            };
            if streaming || decision.eligibility == Eligibility::NonCacheable {
                return Ok(blocked());
            }
            // Fail closed: without the tenant namespace nothing is cached.
            let Some(cache) = &state.cache else {
                return Ok(blocked());
            };
            let namespace = match cache.counter(&policy.namespace_key(client_id)).await {
                Ok(namespace) => namespace,
                Err(err) => {
                    eprintln!("tirac namespace unavailable, skipping cache: {err}");
                    return Ok(blocked());
                }
            };
            let cache_key = policy
                .exact_key(client_id, namespace, ctx, req)
                .map_err(|_| AppErrorKind::InvalidJson)?;
            let product = decision.category == "product";
            let semantic_ctx = (decision.eligibility == Eligibility::Cacheable
                && state.semantic.is_some())
            .then(|| {
                let model = state.embedder.as_ref().map(|e| e.model()).unwrap_or("");
                policy.semantic_context(client_id, namespace, ctx, req, model)
            })
            .flatten();
            Ok(CachePlan {
                cache_key,
                semantic_ctx,
                cacheable: true,
                eligibility: Some(decision.eligibility.as_str()),
                semantic_threshold: if product {
                    policy.product_threshold
                } else {
                    0.0
                },
                ttl_override: product.then_some(policy.product_ttl_seconds),
            })
        }
    }
}

/// Releases the single-flight lock when dropped, including when the request
/// is cancelled (client disconnect) while the model is still working. Without
/// this the lock would stay held for its whole TTL and identical requests
/// would wait for nothing.
struct LockGuard {
    cache: Option<crate::cache::RedisCache>,
    key: String,
    token: Option<String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
enum LeaderOutcome {
    Failure {
        code: String,
        retry_after_seconds: Option<u64>,
    },
}

impl LeaderOutcome {
    fn from_kind(kind: &AppErrorKind) -> Self {
        let (code, retry_after_seconds) = match kind {
            AppErrorKind::UpstreamTimeout => ("upstream_timeout", None),
            AppErrorKind::UpstreamFailure => ("upstream_failure", None),
            AppErrorKind::RetryableConnectionFailure => ("retryable_connection_failure", None),
            AppErrorKind::ModelUnavailable => ("model_unavailable", None),
            AppErrorKind::CacheProcessingTimeout => ("cache_processing_timeout", Some(1)),
            AppErrorKind::Overloaded {
                retry_after_seconds,
            } => ("overloaded", Some(*retry_after_seconds)),
            AppErrorKind::BudgetExceeded {
                retry_after_seconds,
            } => ("budget_exceeded", Some(*retry_after_seconds)),
            AppErrorKind::AuthThrottled {
                retry_after_seconds,
            } => ("too_many_auth_failures", Some(*retry_after_seconds)),
            _ => (kind.public_code(), None),
        };
        Self::Failure {
            code: code.to_string(),
            retry_after_seconds,
        }
    }

    fn into_kind(self) -> AppErrorKind {
        let Self::Failure {
            code,
            retry_after_seconds,
        } = self;
        let retry_after_seconds = retry_after_seconds.unwrap_or(1);
        match code.as_str() {
            "upstream_timeout" => AppErrorKind::UpstreamTimeout,
            "upstream_failure" => AppErrorKind::UpstreamFailure,
            "retryable_connection_failure" => AppErrorKind::RetryableConnectionFailure,
            "model_unavailable" => AppErrorKind::ModelUnavailable,
            "cache_processing_timeout" => AppErrorKind::CacheProcessingTimeout,
            "overloaded" => AppErrorKind::Overloaded {
                retry_after_seconds,
            },
            "budget_exceeded" => AppErrorKind::BudgetExceeded {
                retry_after_seconds,
            },
            "too_many_auth_failures" => AppErrorKind::AuthThrottled {
                retry_after_seconds,
            },
            _ => AppErrorKind::UpstreamFailure,
        }
    }
}

impl LockGuard {
    fn new(cache: Option<crate::cache::RedisCache>, key: String) -> Self {
        Self {
            cache,
            key,
            token: None,
        }
    }

    /// Normal path: release now so waiting requests proceed immediately.
    async fn release(&mut self) {
        if let (Some(cache), Some(token)) = (&self.cache, self.token.take())
            && let Err(err) = cache.release_pending(&self.key, &token).await
        {
            eprintln!(
                "cache pending lock release failed for key={}: {err}",
                self.key
            );
        }
    }

    /// Publishes a failure for followers. On success Redis retains the lock
    /// until the short outcome TTL expires, then a follower can take over.
    async fn publish(&mut self, outcome: &LeaderOutcome) {
        let (Some(cache), Some(token)) = (self.cache.clone(), self.token.clone()) else {
            return;
        };
        match cache.publish_outcome(&self.key, &token, outcome).await {
            Ok(true) => self.token = None,
            Ok(false) => eprintln!("cache outcome was not published: lock ownership changed"),
            Err(err) => eprintln!("cache outcome publish failed for key={}: {err}", self.key),
        }
    }
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        // Reached with a token still set only when the request was cancelled
        // or returned early. Release in the background (one short task).
        if let (Some(token), Some(cache), Ok(handle)) = (
            self.token.take(),
            self.cache.take(),
            tokio::runtime::Handle::try_current(),
        ) {
            let key = std::mem::take(&mut self.key);
            handle.spawn(async move {
                if let Err(err) = cache.release_pending(&key, &token).await {
                    eprintln!("cache pending lock release (cancelled) failed for key={key}: {err}");
                }
            });
        }
    }
}

/// Longest an async batch item waits for a free inference slot.
const BATCH_QUEUE_WAIT: Duration = Duration::from_secs(120);

/// Takes an inference slot or fails fast with `Overloaded` (backpressure).
async fn acquire_inference_slot(
    state: &AppState,
    origin: Origin,
) -> Result<(tokio::sync::OwnedSemaphorePermit, crate::metrics::InFlight), AppErrorKind> {
    let wait = match origin {
        Origin::Interactive => state.queue_wait,
        Origin::Batch => BATCH_QUEUE_WAIT,
    };
    match tokio::time::timeout(wait, state.inflight.clone().acquire_owned()).await {
        Ok(Ok(permit)) => Ok((
            permit,
            crate::metrics::InFlight::new(&crate::metrics::global().inference_in_flight),
        )),
        _ => {
            crate::metrics::global()
                .overload_rejections
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err(AppErrorKind::Overloaded {
                retry_after_seconds: 1,
            })
        }
    }
}

struct UpstreamCall {
    state: AppState,
    request: ChatCompletionRequest,
    decision: RouteDecision,
    recorder: Recorder,
    cache_key: String,
    cacheable: bool,
    ttl_override: Option<u64>,
    semantic_ctx: Option<String>,
    embedding: Option<Vec<f32>>,
    guard: String,
    lock: LockGuard,
    completion_id: String,
    reservation: Option<BudgetReservation>,
    slot: Option<(tokio::sync::OwnedSemaphorePermit, crate::metrics::InFlight)>,
}

impl UpstreamCall {
    async fn run(mut self) -> Result<CompletionOutcome, AppErrorKind> {
        let upstream_started = Instant::now();
        let url = self.state.chat_url();
        let mut result = call_model(&self.state, &url, &self.request, &self.decision.model).await;
        if matches!(
            result,
            Err(RetryOutcome::Permanent(AppErrorKind::ModelUnavailable))
        ) && let Some(escalated) = self.state.router.escalation_for(&self.decision)
        {
            eprintln!(
                "model {} unavailable, escalating to {}",
                self.decision.model, escalated.model
            );
            self.decision = escalated;
            result = call_model(&self.state, &url, &self.request, &self.decision.model).await;
        }
        crate::metrics::global()
            .upstream_duration
            .observe(upstream_started.elapsed());
        drop(self.slot.take());

        match result {
            Ok(upstream) => {
                let body = build_response(&upstream, &self.completion_id);
                let usage = body.usage.clone();
                let cost = self.state.pricing.cost_usd(
                    &self.decision.model,
                    usage.prompt_tokens,
                    usage.completion_tokens,
                );
                let baseline = self
                    .state
                    .pricing
                    .baseline_cost_usd(usage.prompt_tokens, usage.completion_tokens);

                // Persist billable usage before returning either success or an
                // incomplete-response error. The reservation remains durable
                // if settlement cannot be confirmed, so later requests cannot
                // spend the same capacity again.
                if let (Some(budget), Some(reservation)) = (&self.state.budget, &self.reservation) {
                    let reported =
                        upstream.prompt_eval_count.is_some() && upstream.eval_count.is_some();
                    let tokens = if reported {
                        usage.total_tokens as u64
                    } else {
                        reservation.reserved_tokens
                    };
                    let source = if reported {
                        "provider_reported"
                    } else {
                        "conservative_estimate"
                    };
                    let settled = match budget.settle(reservation, tokens, source).await {
                        Ok(done) => Ok(done),
                        Err(first_error) => {
                            eprintln!("usage settlement retry after database error: {first_error}");
                            budget.settle(reservation, tokens, source).await
                        }
                    };
                    if let Err(err) = settled {
                        eprintln!(
                            "durable usage settlement failed for client {}: {err}",
                            self.recorder.client_id
                        );
                        self.lock
                            .publish(&LeaderOutcome::from_kind(
                                &AppErrorKind::InternalServerError,
                            ))
                            .await;
                        self.lock.release().await;
                        self.recorder
                            .failure(
                                &self.decision.model,
                                self.decision.route,
                                Some(self.completion_id),
                                "usage_accounting_unavailable",
                            )
                            .await;
                        return Err(AppErrorKind::InternalServerError);
                    }
                }
                let incomplete = !upstream.done
                    || upstream.done_reason.as_deref() == Some("length")
                    || upstream.message.content.trim().is_empty();

                if incomplete {
                    let kind = AppErrorKind::UpstreamFailure;
                    // This is a billable but unusable response, not a result
                    // followers should reuse; release leadership so an
                    // identical subsequent request can retry upstream.
                    self.lock.release().await;
                    self.recorder
                        .billable_failure(
                            &self.decision.model,
                            self.decision.route,
                            self.completion_id,
                            "incomplete_upstream_response",
                            &usage,
                        )
                        .await;
                    return Err(kind);
                }

                if self.cacheable && should_cache_response(self.request.stream, true) {
                    if let Some(cache) = &self.state.cache {
                        let written = match self.ttl_override {
                            Some(ttl) => cache.set_json_ttl(&self.cache_key, &body, ttl).await,
                            None => cache.set_json(&self.cache_key, &body).await,
                        };
                        if let Err(err) = written {
                            eprintln!("cache write failed for key={}: {err}", self.cache_key);
                        }
                    }
                    if let (Some(semantic), Some(context), Some(vector)) = (
                        &self.state.semantic,
                        &self.semantic_ctx,
                        self.embedding.take(),
                    ) {
                        let stored = match self.ttl_override {
                            Some(ttl) => {
                                semantic
                                    .store_with_ttl(context, vector, &self.guard, &body, ttl)
                                    .await
                            }
                            None => {
                                semantic
                                    .store_with_ttl(
                                        context,
                                        vector,
                                        &self.guard,
                                        &body,
                                        semantic.ttl_seconds(),
                                    )
                                    .await
                            }
                        };
                        if let Err(err) = stored {
                            eprintln!("semantic cache write failed: {err}");
                        }
                    }
                }
                self.lock.release().await;

                let mut row =
                    self.recorder
                        .row("success", &self.decision.model, self.decision.route);
                row.completion_id = Some(self.completion_id);
                row.prompt_tokens = Some(usage.prompt_tokens as i32);
                row.completion_tokens = Some(usage.completion_tokens as i32);
                row.total_tokens = Some(usage.total_tokens as i32);
                row.cost_usd = cost;
                row.baseline_cost_usd = baseline;
                self.recorder.save(row).await;

                Ok(CompletionOutcome {
                    response: body,
                    served_by: ServedBy::Upstream,
                    route: self.decision.route,
                    route_reason: self.decision.reason,
                    cost_usd: cost,
                    baseline_cost_usd: baseline,
                    similarity: None,
                    eligibility: self.recorder.eligibility,
                })
            }
            Err(outcome) => {
                let kind = outcome.app_error_kind();
                if let (Some(budget), Some(reservation)) = (&self.state.budget, &self.reservation) {
                    let accounting = if kind == AppErrorKind::ModelUnavailable {
                        budget.release(reservation).await
                    } else {
                        budget.mark_unknown(reservation).await
                    };
                    if let Err(err) = accounting {
                        eprintln!(
                            "could not resolve budget reservation {}: {err}",
                            reservation.reservation_id
                        );
                    }
                }
                self.lock.publish(&LeaderOutcome::from_kind(&kind)).await;
                self.lock.release().await;
                self.recorder
                    .failure(
                        &self.decision.model,
                        self.decision.route,
                        Some(self.completion_id),
                        &failure_code(&outcome),
                    )
                    .await;
                Err(kind)
            }
        }
    }
}

pub async fn run_completion_with(
    state: &AppState,
    client_id: &str,
    request_id: Uuid,
    req: ChatCompletionRequest,
    origin: Origin,
    cache_ctx: &CacheContext,
) -> Result<CompletionOutcome, AppErrorKind> {
    let _drain_guard = state.drain.guard();
    let started = Instant::now();
    let result = run_completion_inner(state, client_id, request_id, req, origin, cache_ctx).await;
    let m = crate::metrics::global();
    m.completion_duration.observe(started.elapsed());
    match &result {
        Ok(outcome) => m.inc(
            "gateway_cache_requests_total",
            outcome.served_by.header_value(),
        ),
        Err(kind) => m.inc("gateway_completion_errors_total", kind.public_code()),
    }
    result
}

async fn run_completion_inner(
    state: &AppState,
    client_id: &str,
    request_id: Uuid,
    mut req: ChatCompletionRequest,
    origin: Origin,
    cache_ctx: &CacheContext,
) -> Result<CompletionOutcome, AppErrorKind> {
    // 1. Routing. From here on `req.model` is the *resolved* model, so cache
    //    keys are shared between `auto` and explicit requests for that model.
    if let Some(budget) = &state.budget {
        // A bounded output cap makes admission reservations meaningful even
        // when clients omit max_tokens. Clamp larger caller values and forward
        // the effective cap upstream so reservations remain bounded.
        req.max_tokens = Some(
            req.max_tokens
                .unwrap_or(budget.max_output_tokens())
                .min(budget.max_output_tokens()),
        );
    }
    let requested_model = req.model.clone();
    let decision = state.router.route(&req);
    let mut req = req;
    req.model = decision.model.clone();

    let plan = plan_cache(state, client_id, &req, cache_ctx).await?;
    let CachePlan {
        cache_key,
        semantic_ctx,
        cacheable,
        eligibility,
        semantic_threshold,
        ttl_override,
    } = plan;

    let rec = Recorder {
        db: state.db.clone(),
        pricing: state.pricing.clone(),
        drain: state.drain.clone(),
        db_write_semaphore: state.db_write_semaphore.clone(),
        client_id: client_id.to_string(),
        request_id,
        requested_model,
        origin,
        start: Instant::now(),
        eligibility,
    };

    let mut lock = LockGuard::new(state.cache.clone(), cache_key.clone());
    let mut embedding: Option<Vec<f32>> = None;
    let mut guard = String::new();

    // 2. Exact cache.
    if cacheable && let Some(cache) = &state.cache {
        match cache.get_json::<ChatResponse>(&cache_key).await {
            Ok(Some(cached)) => {
                return Ok(rec
                    .cache_hit(cached, ServedBy::ExactCache, &decision, None)
                    .await);
            }
            Ok(None) => {}
            Err(err) => eprintln!("cache read failed for key={cache_key}: {err}"),
        }
    }

    // 3. Semantic cache. Fails open: any embedding/Redis problem just means a miss.
    if let (Some(sem), Some(embedder), Some(ctx), Some(text)) = (
        &state.semantic,
        &state.embedder,
        &semantic_ctx,
        semantic::query_text(&req),
    ) {
        guard = semantic::guard_tokens(text);
        match embedder.embed(text).await {
            Ok(raw) => match semantic::normalize(raw) {
                Some(vector) => {
                    match sem
                        .lookup_with_threshold(ctx, &vector, &guard, semantic_threshold)
                        .await
                    {
                        Ok(Some(hit)) => {
                            return Ok(rec
                                .cache_hit(
                                    hit.response,
                                    ServedBy::SemanticCache,
                                    &decision,
                                    Some(hit.similarity),
                                )
                                .await);
                        }
                        Ok(None) => {}
                        Err(err) => eprintln!("semantic cache lookup failed: {err}"),
                    }
                    embedding = Some(vector);
                }
                None => eprintln!("embedding model returned an unusable vector"),
            },
            Err(err) => eprintln!("semantic cache skipped: {err}"),
        }
    }

    // 4. Single flight: identical in-flight requests wait for one upstream call.
    if cacheable && let Some(cache) = &state.cache {
        match cache
            .follow::<ChatResponse, LeaderOutcome>(&cache_key, FOLLOWER_WAIT)
            .await
        {
            Ok(Flight::Value(cached)) => {
                return Ok(rec
                    .cache_hit(cached, ServedBy::ExactCache, &decision, None)
                    .await);
            }
            Ok(Flight::Outcome(outcome)) => {
                let kind = outcome.into_kind();
                rec.failure(&decision.model, decision.route, None, kind.public_code())
                    .await;
                return Err(kind);
            }
            Ok(Flight::Lead(token)) => lock.token = Some(token),
            Ok(Flight::TimedOut) => {
                rec.failure(
                    &decision.model,
                    decision.route,
                    None,
                    AppErrorKind::CacheProcessingTimeout.public_code(),
                )
                .await;
                return Err(AppErrorKind::CacheProcessingTimeout);
            }
            Err(err) => eprintln!("cache flight failed for key={cache_key}: {err}"),
        }
    }

    // 5. Upstream call, escalating from the small model when it is unavailable.
    let completion_id = format!("chat.completion-{}", Uuid::new_v4());

    let slot = match acquire_inference_slot(state, origin).await {
        Ok(slot) => slot,
        Err(kind) => {
            lock.publish(&LeaderOutcome::from_kind(&kind)).await;
            lock.release().await;
            rec.failure(&decision.model, decision.route, None, kind.public_code())
                .await;
            return Err(kind);
        }
    };

    let reservation = if let Some(budget) = &state.budget {
        let tokens = estimate_reservation_tokens(&req);
        match budget.reserve(client_id, request_id, tokens).await {
            Ok(ReservationResult::Reserved(reservation)) => Some(reservation),
            Ok(ReservationResult::Exhausted {
                retry_after_seconds,
            }) => {
                drop(slot);
                let kind = AppErrorKind::BudgetExceeded {
                    retry_after_seconds,
                };
                lock.publish(&LeaderOutcome::from_kind(&kind)).await;
                lock.release().await;
                rec.failure(&decision.model, decision.route, None, "budget_exceeded")
                    .await;
                return Err(kind);
            }
            Err(err) => {
                drop(slot);
                eprintln!("durable token budget reservation failed: {err}");
                lock.publish(&LeaderOutcome::from_kind(
                    &AppErrorKind::InternalServerError,
                ))
                .await;
                lock.release().await;
                rec.failure(
                    &decision.model,
                    decision.route,
                    None,
                    "budget_accounting_unavailable",
                )
                .await;
                return Err(AppErrorKind::InternalServerError);
            }
        }
    } else {
        None
    };

    let call = UpstreamCall {
        state: state.clone(),
        request: req,
        decision,
        recorder: rec,
        cache_key,
        cacheable,
        ttl_override,
        semantic_ctx,
        embedding,
        guard,
        lock,
        completion_id,
        reservation,
        slot: Some(slot),
    };
    let background_guard = state.drain.guard();
    let (complete, result) = oneshot::channel();
    tokio::spawn(async move {
        let _guard = background_guard;
        let _ = complete.send(call.run().await);
    });

    result
        .await
        .unwrap_or(Err(AppErrorKind::InternalServerError))
}
