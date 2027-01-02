use crate::auth::throttle::AuthThrottle;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Extension, Request, State, rejection::JsonRejection},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use rand::Rng;
use reqwest::Client;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    auth::{
        self,
        middleware::{AuthenticatedClient, admin_middleware, auth_middleware},
    },
    batch,
    budget::{DEFAULT_MAX_OUTPUT_TOKENS, TokenBudget},
    cache::{
        RedisCache, SemanticCache,
        policy::{self, CacheContext, CachePolicy, RequestedMode, TiracPolicy},
    },
    config::{AppSettings, env_bool, env_parse, get_optional_env},
    cost::{Price, PricingTable},
    errors::app_error::{AppError, AppErrorKind, map_json_rejection},
    models::chat::{
        ChatCompletionRequest, ChatResponse, OllamaChatRequest, OllamaChatResponse,
        OpenAiChatRequest, OpenAiChatResponse,
    },
    rate_limit::{
        middleware::rate_limit_middleware,
        redis::{RateLimitConfig, RateLimiter},
    },
    router::ModelRouter,
    services::{
        completion::{CompletionOutcome, Origin, run_completion_with},
        drain::Drain,
        embeddings::Embedder,
        upstream::{Provider, UpstreamConfig, api_key_from_env, provider_from_env},
    },
    usage,
};

#[derive(Clone)]
pub struct AppState {
    pub client: Client,
    pub base_url: String,
    pub db: PgPool,
    pub drain: Drain,
    pub db_write_semaphore: Arc<Semaphore>,
    pub settings: AppSettings,
    pub rate_limiter: Option<RateLimiter>,
    pub cache: Option<RedisCache>,
    pub router: ModelRouter,
    pub pricing: PricingTable,
    pub semantic: Option<SemanticCache>,
    pub embedder: Option<Embedder>,
    pub budget: Option<TokenBudget>,
    pub batch_workers: usize,
    pub policy: CachePolicy,
    /// Caps concurrent upstream inferences (`MAX_INFLIGHT_INFERENCES`).
    pub inflight: Arc<Semaphore>,
    /// How long an interactive request may wait for a free inference slot.
    pub queue_wait: Duration,
    pub auth_throttle: Arc<AuthThrottle>,
    pub batch_retention_days: u32,
    /// True when requests to the model server carry `OLLAMA_API_KEY`.
    pub upstream_uses_key: bool,
    /// Which model-server API the gateway speaks (Groq or Ollama).
    pub provider: Provider,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RetryOutcome {
    RetryableConnectionFailure,
    UpstreamTimeout,
    Permanent(AppErrorKind),
}

impl RetryOutcome {
    pub(crate) fn app_error_kind(&self) -> AppErrorKind {
        match self {
            Self::RetryableConnectionFailure => AppErrorKind::RetryableConnectionFailure,
            Self::UpstreamTimeout => AppErrorKind::UpstreamTimeout,
            Self::Permanent(kind) => kind.clone(),
        }
    }
}

fn redis_client_for(feature: &str) -> Result<redis::Client, String> {
    let redis_url = std::env::var("REDIS_URL")
        .map_err(|_| format!("{feature} is enabled but REDIS_URL is missing"))?;
    check_redis_url_for_production(
        get_optional_env("APP_ENV", "development").eq_ignore_ascii_case("production"),
        &redis_url,
        env_bool("ALLOW_UNAUTHENTICATED_REDIS", false),
    )?;
    // The URL may contain the password, so it is never put in an error message.
    redis::Client::open(redis_url).map_err(|err| format!("invalid REDIS_URL: {err}"))
}

/// Production Redis holds customer answers: it must require a password.
fn check_redis_url_for_production(
    production: bool,
    url: &str,
    allow_open: bool,
) -> Result<(), String> {
    let authority = url
        .split_once("://")
        .map(|(_, rest)| rest.split('/').next().unwrap_or(""))
        .unwrap_or("");
    let password = authority
        .split_once('@')
        .map(|(creds, _)| creds.rsplit(':').next().unwrap_or(""));
    if production && !allow_open && password.is_some_and(crate::config::settings::is_weak_secret) {
        return Err(
            "REDIS_URL password is missing, too short (< 16 chars) or a placeholder".to_string(),
        );
    }
    let has_password = password.is_some();
    if production && !has_password && !allow_open {
        return Err("APP_ENV=production requires a Redis password in REDIS_URL \
                    (redis://:PASSWORD@host:6379/0); set ALLOW_UNAUTHENTICATED_REDIS=true only for a \
                    network you fully control"
            .to_string());
    }
    Ok(())
}

fn build_rate_limiter() -> Result<Option<RateLimiter>, String> {
    if !env_bool("RATE_LIMIT_ENABLED", false) {
        return Ok(None);
    }

    let capacity: u64 = env_parse("RATE_LIMIT_CAPACITY", 60)?;
    let refill: f64 = env_parse("RATE_LIMIT_REFILL_PER_SECOND", 1.0)?;
    if capacity == 0 {
        return Err("RATE_LIMIT_CAPACITY must be greater than zero".to_string());
    }
    if !refill.is_finite() || refill <= 0.0 {
        return Err("RATE_LIMIT_REFILL_PER_SECOND must be greater than zero".to_string());
    }

    Ok(Some(RateLimiter::new(
        redis_client_for("RATE_LIMIT_ENABLED")?,
        RateLimitConfig::new(true, capacity, refill, 1),
    )))
}

/// Longest single inference: the upstream deadline (60 s) for the first model
/// plus one escalation to the larger model, with a little slack.
const MIN_PENDING_LOCK_TTL_SECONDS: u64 = 125;

fn build_cache() -> Result<Option<RedisCache>, String> {
    if !env_bool("CACHE_ENABLED", false) {
        return Ok(None);
    }

    let ttl_seconds: u64 = env_parse("CACHE_TTL_SECONDS", 60)?;
    let pending_ttl: u64 = env_parse("PENDING_LOCK_TTL_SECONDS", 180)?;

    Ok(Some(RedisCache::try_new(
        redis_client_for("CACHE_ENABLED")?,
        ttl_seconds,
        pending_ttl,
        MIN_PENDING_LOCK_TTL_SECONDS,
    )?))
}

fn build_router_and_pricing() -> Result<(ModelRouter, PricingTable), String> {
    let small = get_optional_env("ROUTER_SMALL_MODEL", "llama3.2:1b");
    let large = get_optional_env("ROUTER_LARGE_MODEL", "llama3.2:3b");
    let threshold: u32 = env_parse("ROUTER_LARGE_THRESHOLD", 3)?;
    let baseline = get_optional_env("BASELINE_MODEL", &large);

    // Illustrative defaults (USD per 1M tokens); override with MODEL_PRICING.
    let mut prices = std::collections::HashMap::new();
    prices.insert(
        small.clone(),
        Price {
            input_per_million: 0.05,
            output_per_million: 0.15,
        },
    );
    prices.insert(
        large.clone(),
        Price {
            input_per_million: 0.30,
            output_per_million: 0.90,
        },
    );
    if let Ok(spec) = std::env::var("MODEL_PRICING") {
        prices.extend(PricingTable::parse_spec(&spec)?);
    }

    Ok((
        ModelRouter::new(small, large, threshold),
        PricingTable::new(prices, baseline),
    ))
}

fn build_semantic(
    upstream: &UpstreamConfig,
) -> Result<(Option<SemanticCache>, Option<Embedder>), String> {
    if !env_bool("SEMANTIC_CACHE_ENABLED", false) {
        return Ok((None, None));
    }

    if !upstream.provider.supports_embeddings() {
        return Err(format!(
            "SEMANTIC_CACHE_ENABLED=true needs an embeddings endpoint, which {} does not provide: set it to false (the exact cache still works)",
            upstream.provider.name()
        ));
    }

    let cache = SemanticCache::new(
        redis_client_for("SEMANTIC_CACHE_ENABLED")?,
        env_parse("SEMANTIC_CACHE_THRESHOLD", 0.92)?,
        env_parse("SEMANTIC_CACHE_TTL_SECONDS", 3600)?,
        env_parse("SEMANTIC_CACHE_MAX_ENTRIES", 200)?,
    )?
    .with_expected_dimensions(
        match get_optional_env("EMBEDDING_DIMENSIONS", "").as_str() {
            "" => None,
            value => Some(
                value
                    .parse::<usize>()
                    .ok()
                    .filter(|d| *d > 0)
                    .ok_or_else(|| "EMBEDDING_DIMENSIONS must be a positive integer".to_string())?,
            ),
        },
    );
    let embedder = Embedder::new(upstream, get_optional_env("EMBEDDING_MODEL", "all-minilm"))?;

    Ok((Some(cache), Some(embedder)))
}

/// Production must choose its cache policy on purpose: an unset variable
/// would otherwise silently run the unscoped `basic` cache.
fn check_production_policy(
    production: bool,
    chosen: Option<&str>,
    allow_basic: bool,
) -> Result<(), String> {
    if !production {
        return Ok(());
    }
    match chosen
        .map(|v| v.trim().to_lowercase())
        .filter(|v| !v.is_empty())
        .as_deref()
    {
        None => Err(
            "APP_ENV=production requires CACHE_POLICY to be set explicitly (tirac recommended)"
                .to_string(),
        ),
        Some("basic") if !allow_basic => Err(
            "CACHE_POLICY=basic in production needs ALLOW_BASIC_CACHE_IN_PRODUCTION=true; \
             basic keys are not tenant-namespaced or keyed"
                .to_string(),
        ),
        _ => Ok(()),
    }
}

fn build_policy(cache_enabled: bool) -> Result<CachePolicy, String> {
    check_production_policy(
        get_optional_env("APP_ENV", "development").eq_ignore_ascii_case("production"),
        std::env::var("CACHE_POLICY").ok().as_deref(),
        env_bool("ALLOW_BASIC_CACHE_IN_PRODUCTION", false),
    )?;
    match get_optional_env("CACHE_POLICY", "basic")
        .to_lowercase()
        .as_str()
    {
        "basic" => Ok(CachePolicy::Basic),
        "tirac" => {
            if !cache_enabled {
                return Err("CACHE_POLICY=tirac needs CACHE_ENABLED=true (the tenant namespace lives in Redis)".to_string());
            }
            let secret = std::env::var("CACHE_KEY_HMAC_SECRET").unwrap_or_default();
            Ok(CachePolicy::Tirac(Box::new(TiracPolicy::new(
                &secret,
                &get_optional_env("TIRAC_NON_CACHEABLE_TERMS", policy::DEFAULT_NON_CACHEABLE),
                &get_optional_env("TIRAC_EXACT_ONLY_TERMS", policy::DEFAULT_EXACT_ONLY),
                &get_optional_env("TIRAC_PERSONAL_TERMS", policy::DEFAULT_PERSONAL_TERMS),
                &get_optional_env("TIRAC_PRODUCT_TERMS", policy::DEFAULT_PRODUCT_TERMS),
                env_parse("TIRAC_PRODUCT_THRESHOLD", 0.97)?,
                env_parse("TIRAC_PRODUCT_TTL_SECONDS", 900)?,
            )?)))
        }
        other => Err(format!(
            "CACHE_POLICY must be 'basic' or 'tirac', got '{other}'"
        )),
    }
}

fn build_budget(db: PgPool) -> Result<Option<TokenBudget>, String> {
    let daily_limit: u64 = env_parse("DAILY_TOKEN_BUDGET", 0)?;
    if daily_limit == 0 {
        return Ok(None);
    }
    let max_output_tokens: u32 = env_parse(
        "DAILY_TOKEN_BUDGET_MAX_OUTPUT_TOKENS",
        DEFAULT_MAX_OUTPUT_TOKENS,
    )?;
    if max_output_tokens == 0 {
        return Err("DAILY_TOKEN_BUDGET_MAX_OUTPUT_TOKENS must be greater than zero".to_string());
    }
    Ok(Some(
        TokenBudget::new(db, daily_limit).with_max_output_tokens(max_output_tokens),
    ))
}

impl AppState {
    /// The provider comes from `LLM_PROVIDER` (default `ollama`). The API key
    /// (`LLM_API_KEY`, or `GROQ_API_KEY` / legacy `OLLAMA_API_KEY`) is sent as a
    /// bearer token and is required for Groq and Ollama Cloud.
    pub fn try_new(
        base_url: impl Into<String>,
        db: PgPool,
        settings: AppSettings,
    ) -> Result<Self, String> {
        let provider = provider_from_env()?;
        let upstream = UpstreamConfig::with_provider(
            provider,
            &base_url.into(),
            api_key_from_env(provider).as_deref(),
        )?;
        let base_url = upstream.base_url.clone();
        // Remote model servers need more connect time than a local one.
        let client = upstream.client(Duration::from_secs(5), Duration::from_secs(60))?;

        let (router, pricing) = build_router_and_pricing()?;
        let (semantic, embedder) = build_semantic(&upstream)?;
        let max_inflight: usize = env_parse("MAX_INFLIGHT_INFERENCES", 8)?;
        if max_inflight == 0 {
            return Err("MAX_INFLIGHT_INFERENCES must be at least 1".to_string());
        }
        let batch_retention_days: u32 = env_parse("BATCH_RETENTION_DAYS", 7)?;
        if batch_retention_days == 0 {
            return Err("BATCH_RETENTION_DAYS must be at least 1 (customer content must not be kept forever)".to_string());
        }
        let cache = build_cache()?;
        let policy = build_policy(cache.is_some())?;
        let budget = build_budget(db.clone())?;

        Ok(Self {
            client,
            base_url,
            db,
            drain: Drain::default(),
            db_write_semaphore: Arc::new(Semaphore::new(16)),
            settings,
            rate_limiter: build_rate_limiter()?,
            cache,
            router,
            pricing,
            semantic,
            embedder,
            budget,
            batch_workers: env_parse("BATCH_WORKERS", 1)?,
            policy,
            inflight: Arc::new(Semaphore::new(max_inflight)),
            queue_wait: Duration::from_millis(env_parse("INFERENCE_QUEUE_TIMEOUT_MS", 2000)?),
            auth_throttle: Arc::new(AuthThrottle::new(env_parse(
                "AUTH_FAIL_LIMIT_PER_MINUTE",
                20,
            )?)),
            batch_retention_days,
            upstream_uses_key: upstream.uses_api_key(),
            provider: upstream.provider,
        })
    }

    /// Full chat endpoint for the configured provider.
    pub fn chat_url(&self) -> String {
        format!("{}{}", self.base_url, self.provider.chat_path())
    }

    #[cfg(test)]
    pub fn new(base_url: impl Into<String>, db: PgPool, settings: AppSettings) -> Self {
        Self::try_new(base_url, db, settings).expect("failed to initialize application state")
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
    let builder = state.client.post(url);
    let builder = match state.provider {
        Provider::Ollama => builder.json(request),
        Provider::Groq => builder.json(&OpenAiChatRequest::from_internal(request)),
    };
    let response = builder.send().await.map_err(|error| {
        // The error text names the URL and the failure kind (DNS, TLS,
        // refused, timeout). It never contains the API key or the prompt.
        eprintln!("model server request failed: {error}");
        classify_reqwest_error(&error)
    })?;

    if !response.status().is_success() {
        let kind = match response.status() {
            StatusCode::NOT_FOUND => AppErrorKind::ModelUnavailable,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                // Operator problem (bad or expired API key), not the
                // caller's: log it clearly, never reveal it to the client.
                eprintln!(
                    "model server rejected the gateway's credentials ({}): check the API key (LLM_API_KEY / GROQ_API_KEY / OLLAMA_API_KEY)",
                    response.status()
                );
                AppErrorKind::UpstreamFailure
            }
            StatusCode::PAYMENT_REQUIRED => {
                // Operator problem: the provider account has no credits or plan.
                eprintln!("model server returned 402: the account needs usage credits or a plan");
                AppErrorKind::UpstreamFailure
            }
            StatusCode::TOO_MANY_REQUESTS => {
                // Provider rate/usage limit (e.g. Groq free tier): ask the client to retry later.
                let retry_after_seconds = response
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .unwrap_or(5)
                    .clamp(1, 60);
                eprintln!("model server returned 429 (usage or concurrency limit reached)");
                AppErrorKind::Overloaded {
                    retry_after_seconds,
                }
            }
            other => {
                // Status only: the body may echo the prompt, so it is not logged.
                eprintln!("model server returned HTTP {other} for the chat request");
                AppErrorKind::UpstreamFailure
            }
        };
        return Err(RetryOutcome::Permanent(kind));
    }

    match state.provider {
        Provider::Ollama => response
            .json::<OllamaChatResponse>()
            .await
            .map_err(|error| classify_reqwest_error(&error)),
        Provider::Groq => {
            let body = response
                .json::<OpenAiChatResponse>()
                .await
                .map_err(|error| classify_reqwest_error(&error))?;
            body.into_internal().ok_or_else(|| {
                eprintln!("model server returned a chat reply with no choices");
                RetryOutcome::Permanent(AppErrorKind::UpstreamFailure)
            })
        }
    }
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

                    crate::metrics::global()
                        .upstream_retries
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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

pub(crate) async fn call_ollama_with_retry(
    state: &AppState,
    url: &str,
    request: &OllamaChatRequest<'_>,
) -> Result<OllamaChatResponse, RetryOutcome> {
    let overall_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    call_ollama_with_retry_at_deadline(state, url, request, overall_deadline).await
}

async fn health() -> impl IntoResponse {
    (
        StatusCode::OK,
        "AI Gateway server is running — made by AVinash",
    )
}

pub(crate) fn should_cache_response(stream: bool, upstream_succeeded: bool) -> bool {
    !stream && upstream_succeeded
}

pub(crate) fn fresh_cache_hit(mut cached: ChatResponse) -> ChatResponse {
    cached.id = format!("chat.completion-{}", Uuid::new_v4());
    cached.created = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    cached
}

fn set_header(headers: &mut HeaderMap, name: &'static str, value: &str) {
    if let Ok(value) = HeaderValue::from_str(value) {
        headers.insert(HeaderName::from_static(name), value);
    }
}

fn with_gateway_headers(outcome: &CompletionOutcome) -> Response {
    let mut response = (StatusCode::OK, Json(outcome.response.clone())).into_response();
    let headers = response.headers_mut();
    set_header(headers, "x-gateway-cache", outcome.served_by.header_value());
    set_header(headers, "x-gateway-model", &outcome.response.model);
    set_header(headers, "x-gateway-route", outcome.route);
    set_header(headers, "x-gateway-route-reason", &outcome.route_reason);
    set_header(
        headers,
        "x-gateway-cost-usd",
        &format!("{:.6}", outcome.cost_usd),
    );
    set_header(
        headers,
        "x-gateway-saved-usd",
        &format!("{:.6}", outcome.saved_usd()),
    );
    if let Some(eligibility) = outcome.eligibility {
        set_header(headers, "x-gateway-cache-eligibility", eligibility);
    }
    if let Some(similarity) = outcome.similarity {
        set_header(headers, "x-gateway-similarity", &format!("{similarity:.4}"));
    }
    response
}

/// Reads the optional `x-cache-scope` / `x-context-version` headers.
fn cache_context(
    headers: &HeaderMap,
    client: &AuthenticatedClient,
) -> Result<CacheContext, &'static str> {
    let read = |name: &str| -> Result<Option<String>, &'static str> {
        match headers.get(name) {
            None => Ok(None),
            Some(value) => value
                .to_str()
                .map_err(|_| "cache headers must be printable ASCII")
                .and_then(CacheContext::sanitize)
                .map(Some),
        }
    };
    let mode = match read("x-cache-mode")? {
        Some(value) => RequestedMode::parse(&value)?,
        None => None,
    };
    Ok(CacheContext {
        // From the verified API key, never from the request.
        trusted_scope: client.scope.clone(),
        scope: read("x-cache-scope")?,
        context_version: read("x-context-version")?,
        mode,
    })
}

/// `POST /v1/cache/invalidate`: orphans everything this client has cached
/// (TIRAC only). Other tenants are unaffected.
async fn invalidate_cache(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    Extension(client): Extension<AuthenticatedClient>,
) -> Response {
    let (CachePolicy::Tirac(policy), Some(cache)) = (&state.policy, &state.cache) else {
        return AppError {
            kind: AppErrorKind::InvalidRequest("cache invalidation requires CACHE_POLICY=tirac"),
            request_id,
        }
        .into_response();
    };
    match cache
        .increment(&policy.namespace_key(&client.client_id))
        .await
    {
        Ok(namespace) => (
            StatusCode::OK,
            Json(serde_json::json!({ "client_id": client.client_id, "namespace": namespace })),
        )
            .into_response(),
        Err(err) => {
            eprintln!(
                "cache invalidation failed for client {}: {err}",
                client.client_id
            );
            AppError {
                kind: AppErrorKind::InternalServerError,
                request_id,
            }
            .into_response()
        }
    }
}

async fn chat_completions(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    Extension(client): Extension<AuthenticatedClient>,
    headers: HeaderMap,
    req: Result<Json<ChatCompletionRequest>, JsonRejection>,
) -> Response {
    let req = match req {
        Ok(Json(req)) => req,
        Err(rejection) => {
            let kind = map_json_rejection(&rejection);
            return AppError { kind, request_id }.into_response();
        }
    };

    if let Err(message) = req.validate() {
        return AppError {
            kind: AppErrorKind::InvalidRequest(message),
            request_id,
        }
        .into_response();
    }

    let cache_ctx = match cache_context(&headers, &client) {
        Ok(ctx) => ctx,
        Err(message) => {
            return AppError {
                kind: AppErrorKind::InvalidRequest(message),
                request_id,
            }
            .into_response();
        }
    };

    let request_uuid = Uuid::parse_str(&request_id).unwrap_or_else(|_| Uuid::new_v4());

    match run_completion_with(
        &state,
        &client.client_id,
        request_uuid,
        req,
        Origin::Interactive,
        &cache_ctx,
    )
    .await
    {
        Ok(outcome) => with_gateway_headers(&outcome),
        Err(kind) => AppError { kind, request_id }.into_response(),
    }
}

/// Counts and times every HTTP request. Labels are the route *template* and
/// the status class, never ids or paths with parameters.
async fn http_metrics_middleware(req: Request, next: Next) -> Response {
    let route = crate::metrics::route_label(
        req.extensions()
            .get::<axum::extract::MatchedPath>()
            .map(|m| m.as_str()),
    );
    let m = crate::metrics::global();
    let _in_flight = crate::metrics::InFlight::new(&m.http_in_flight);
    let started = std::time::Instant::now();
    let response = next.run(req).await;
    m.http_duration.observe(started.elapsed());
    let class = format!("{}xx", response.status().as_u16() / 100);
    m.inc("gateway_http_requests_total", &format!("{route}|{class}"));
    response
}

/// `GET /metrics` (admin key required): Prometheus text format.
async fn metrics_endpoint() -> Response {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        crate::metrics::global().render(),
    )
        .into_response()
}

async fn request_id_middleware(mut req: Request, next: Next) -> Response {
    let request_id = Uuid::new_v4().to_string();
    req.extensions_mut().insert(request_id.clone());

    let mut response = next.run(req).await;
    response
        .headers_mut()
        .insert("x-request-id", request_id.parse().unwrap());
    response
}

#[cfg(test)]
pub fn create_app(base_url: impl Into<String>, db: PgPool, settings: AppSettings) -> Router {
    let state = AppState::new(base_url, db, settings);
    create_app_with_state(state)
}

pub fn create_app_with_state(state: AppState) -> Router {
    // Layers added last run first: auth, then rate limiting, then the handler.
    let protected = Router::new()
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/batches", post(batch::submit_batch))
        .route("/v1/batches/{batch_id}", get(batch::get_batch))
        .route("/v1/usage", get(usage::client_usage))
        .route("/v1/cache/invalidate", post(invalidate_cache))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            rate_limit_middleware,
        ))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));

    let admin = Router::new()
        .route("/v1/admin/usage", get(usage::admin_usage))
        .route("/metrics", get(metrics_endpoint))
        .route("/v1/admin/keys", post(auth::admin::create_key))
        .route(
            "/v1/admin/keys/{key_id}/revoke",
            post(auth::admin::revoke_key),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            admin_middleware,
        ));

    Router::new()
        .merge(protected)
        .merge(admin)
        .route("/health", get(health))
        .layer(DefaultBodyLimit::max(256 * 1024))
        .layer(middleware::from_fn(request_id_middleware))
        .layer(middleware::from_fn(http_metrics_middleware))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use crate::models::chat::{ChatMessageRequest, ChatRole};

    #[test]
    fn production_redis_must_require_a_password() {
        use super::check_redis_url_for_production as check;
        assert!(check(false, "redis://redis:6379/0", false).is_ok());
        assert!(check(true, "redis://redis:6379/0", false).is_err());
        assert!(check(true, "redis://:short@redis:6379/0", false).is_err());
        assert!(check(true, "redis://:change-me-long-random@redis:6379/0", false).is_err());
        assert!(check(true, "redis://:0123456789abcdef0123@redis:6379/0", false).is_ok());
        assert!(check(true, "redis://redis:6379/0", true).is_ok());
    }

    #[test]
    fn production_must_choose_a_cache_policy_explicitly() {
        use super::check_production_policy as check;
        assert!(check(false, None, false).is_ok());
        assert!(check(true, None, false).is_err());
        assert!(check(true, Some("  "), false).is_err());
        assert!(check(true, Some("basic"), false).is_err());
        assert!(check(true, Some("basic"), true).is_ok());
        assert!(check(true, Some("tirac"), false).is_ok());
    }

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
        let Ok(pool) =
            sqlx::PgPool::connect("postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai")
                .await
        else {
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
            options: None,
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
