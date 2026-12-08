//! The request pipeline shared by the interactive API and the batch worker.
//!
//! Order of work (cheapest first, so most traffic never reaches a model):
//! 1. route the model (`auto` -> small/large)
//! 2. exact cache  3. semantic cache  4. daily token budget
//! 5. single-flight lock so identical concurrent requests share one call
//! 6. upstream call (escalating small -> large if the small model is missing)
//! 7. store in caches, record budget usage, persist metadata and cost

use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::{
    budget::BudgetStatus,
    cache::{
        build_cache_key,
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
    services::ollama::{
        AppState, RetryOutcome, call_ollama_with_retry, fresh_cache_hit, should_cache_response,
    },
};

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

/// Collects the fields every persisted row shares.
struct Recorder<'a> {
    state: &'a AppState,
    client_id: &'a str,
    request_id: Uuid,
    requested_model: String,
    origin: Origin,
    start: Instant,
    eligibility: Option<&'static str>,
}

impl Recorder<'_> {
    fn row(&self, status: &str, model: &str, route: &str) -> NewChatRequest {
        NewChatRequest {
            request_id: self.request_id,
            model: model.to_string(),
            status: status.to_string(),
            latency_ms: self.start.elapsed().as_millis() as i64,
            client_id: self.client_id.to_string(),
            requested_model: Some(self.requested_model.clone()),
            route: route.to_string(),
            origin: self.origin.as_str().to_string(),
            cache_eligibility: self.eligibility.map(str::to_string),
            ..NewChatRequest::default()
        }
    }

    async fn save(&self, row: NewChatRequest) {
        let db_started = Instant::now();
        let saved = ChatRepository::new(self.state.db.clone())
            .save_request(row)
            .await;
        crate::metrics::global()
            .db_write_duration
            .observe(db_started.elapsed());
        if let Err(err) = saved {
            crate::metrics::global()
                .db_write_errors
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            eprintln!(
                "failed to persist chat request metadata for request_id={}: {err}",
                self.request_id
            );
        }
    }

    async fn failure(&self, model: &str, route: &str, completion_id: Option<String>, code: &str) {
        let mut row = self.row("failed", model, route);
        row.completion_id = completion_id;
        row.error_code = Some(code.to_string());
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
            .state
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

fn failure_code(outcome: &RetryOutcome) -> String {
    match outcome {
        RetryOutcome::RetryableConnectionFailure => "upstream_failure".to_string(),
        RetryOutcome::UpstreamTimeout => "upstream_timeout".to_string(),
        RetryOutcome::Permanent(kind) => kind.public_code().to_string(),
    }
}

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
        if let (Some(cache), Some(token)) = (&self.cache, self.token.take()) {
            if let Err(err) = cache.release_pending(&self.key, &token).await {
                eprintln!(
                    "cache pending lock release failed for key={}: {err}",
                    self.key
                );
            }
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

pub async fn run_completion_with(
    state: &AppState,
    client_id: &str,
    request_id: Uuid,
    req: ChatCompletionRequest,
    origin: Origin,
    cache_ctx: &CacheContext,
) -> Result<CompletionOutcome, AppErrorKind> {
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
    req: ChatCompletionRequest,
    origin: Origin,
    cache_ctx: &CacheContext,
) -> Result<CompletionOutcome, AppErrorKind> {
    // 1. Routing. From here on `req.model` is the *resolved* model, so cache
    //    keys are shared between `auto` and explicit requests for that model.
    let requested_model = req.model.clone();
    let mut decision = state.router.route(&req);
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
        state,
        client_id,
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
    if cacheable {
        if let Some(cache) = &state.cache {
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

    // 4. Daily token budget (only requests that would reach a model count).
    if let Some(budget) = &state.budget {
        match budget.check(client_id).await {
            Ok(BudgetStatus::Exhausted {
                retry_after_seconds,
                ..
            }) => {
                rec.failure(&decision.model, decision.route, None, "budget_exceeded")
                    .await;
                return Err(AppErrorKind::BudgetExceeded {
                    retry_after_seconds,
                });
            }
            Ok(BudgetStatus::Available { .. }) => {}
            Err(err) => eprintln!("token budget check failed for client {client_id}: {err}"),
        }
    }

    // 5. Single flight: identical in-flight requests wait for one upstream call.
    if cacheable {
        if let Some(cache) = &state.cache {
            match cache.acquire_pending(&cache_key).await {
                Ok(Some(token)) => lock.token = Some(token),
                Ok(None) => {
                    match cache
                        .wait_for_json::<ChatResponse>(&cache_key, Duration::from_secs(30))
                        .await
                    {
                        Ok(Some(cached)) => {
                            return Ok(rec
                                .cache_hit(cached, ServedBy::ExactCache, &decision, None)
                                .await);
                        }
                        Ok(None) => return Err(AppErrorKind::CacheProcessingTimeout),
                        Err(err) => eprintln!("cache wait failed for key={cache_key}: {err}"),
                    }
                }
                Err(err) => eprintln!("cache pending lock failed for key={cache_key}: {err}"),
            }
        }
    }

    // 6. Upstream call, escalating from the small model when it is unavailable.
    let url = format!("{}/api/chat", state.base_url);
    let completion_id = format!("chat.completion-{}", Uuid::new_v4());

    let slot = match acquire_inference_slot(state, origin).await {
        Ok(slot) => slot,
        Err(kind) => {
            lock.release().await;
            rec.failure(&decision.model, decision.route, None, kind.public_code())
                .await;
            return Err(kind);
        }
    };

    let upstream_started = Instant::now();
    let mut result = call_model(state, &url, &req, &decision.model).await;
    if matches!(
        result,
        Err(RetryOutcome::Permanent(AppErrorKind::ModelUnavailable))
    ) {
        if let Some(escalated) = state.router.escalation_for(&decision) {
            eprintln!(
                "model {} unavailable, escalating to {}",
                decision.model, escalated.model
            );
            decision = escalated;
            result = call_model(state, &url, &req, &decision.model).await;
        }
    }
    crate::metrics::global()
        .upstream_duration
        .observe(upstream_started.elapsed());
    drop(slot);

    match result {
        Ok(upstream) => {
            let body = build_response(&upstream, &completion_id);
            let usage = body.usage.clone();
            let cost = state.pricing.cost_usd(
                &decision.model,
                usage.prompt_tokens,
                usage.completion_tokens,
            );
            let baseline = state
                .pricing
                .baseline_cost_usd(usage.prompt_tokens, usage.completion_tokens);

            // 7. Store for next time.
            if cacheable && should_cache_response(req.stream, true) {
                if let Some(cache) = &state.cache {
                    let written = match ttl_override {
                        Some(ttl) => cache.set_json_ttl(&cache_key, &body, ttl).await,
                        None => cache.set_json(&cache_key, &body).await,
                    };
                    if let Err(err) = written {
                        eprintln!("cache write failed for key={cache_key}: {err}");
                    }
                }
                if let (Some(sem), Some(ctx), Some(vector)) =
                    (&state.semantic, &semantic_ctx, embedding.take())
                {
                    let stored = match ttl_override {
                        Some(ttl) => sem.store_with_ttl(ctx, vector, &guard, &body, ttl).await,
                        None => {
                            sem.store_with_ttl(ctx, vector, &guard, &body, sem.ttl_seconds())
                                .await
                        }
                    };
                    if let Err(err) = stored {
                        eprintln!("semantic cache write failed: {err}");
                    }
                }
            }
            lock.release().await;

            if let Some(budget) = &state.budget {
                if let Err(err) = budget.record(client_id, usage.total_tokens as u64).await {
                    eprintln!("token budget record failed for client {client_id}: {err}");
                }
            }

            let mut row = rec.row("success", &decision.model, decision.route);
            row.completion_id = Some(completion_id);
            row.prompt_tokens = Some(usage.prompt_tokens as i32);
            row.completion_tokens = Some(usage.completion_tokens as i32);
            row.total_tokens = Some(usage.total_tokens as i32);
            row.cost_usd = cost;
            row.baseline_cost_usd = baseline;
            rec.save(row).await;

            Ok(CompletionOutcome {
                response: body,
                served_by: ServedBy::Upstream,
                route: decision.route,
                route_reason: decision.reason,
                cost_usd: cost,
                baseline_cost_usd: baseline,
                similarity: None,
                eligibility: rec.eligibility,
            })
        }
        Err(outcome) => {
            lock.release().await;
            rec.failure(
                &decision.model,
                decision.route,
                Some(completion_id),
                &failure_code(&outcome),
            )
            .await;
            Err(outcome.app_error_kind())
        }
    }
}
