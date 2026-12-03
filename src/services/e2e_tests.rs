//! End-to-end tests: the real pipeline, real Postgres and Redis, and a fake
//! Ollama server that records which models were called.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde_json::{json, Value};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    batch::{self, BatchRepository},
    budget::TokenBudget,
    cache::{
        policy::{CacheContext, CachePolicy, TiracPolicy, DEFAULT_EXACT_ONLY, DEFAULT_NON_CACHEABLE, DEFAULT_PRODUCT_TERMS},
        RedisCache, SemanticCache,
    },
    config::AppSettings,
    cost::PricingTable,
    errors::app_error::AppErrorKind,
    models::chat::{ChatCompletionRequest, ChatMessageRequest, ChatRole},
    router::ModelRouter,
    services::{
        completion::{run_completion, run_completion_with, Origin, ServedBy},
        embeddings::Embedder,
        ollama::{create_app_with_state, AppState},
    },
};

const REDIS_URL: &str = "redis://127.0.0.1:6379/0";

#[derive(Clone, Default)]
struct Mock {
    chat_models: Arc<Mutex<Vec<String>>>,
    missing_models: Arc<HashSet<String>>,
    delay_ms: u64,
}

impl Mock {
    fn calls(&self) -> usize {
        self.chat_models.lock().unwrap().len()
    }

    fn models(&self) -> Vec<String> {
        self.chat_models.lock().unwrap().clone()
    }
}

async fn mock_chat(State(mock): State<Mock>, Json(body): Json<Value>) -> Response {
    let model = body["model"].as_str().unwrap_or_default().to_string();
    if mock.missing_models.contains(&model) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if mock.delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(mock.delay_ms)).await;
    }
    mock.chat_models.lock().unwrap().push(model.clone());

    Json(json!({
        "model": model,
        "message": { "role": "assistant", "content": format!("answer from {model}") },
        "done": true,
        "prompt_eval_count": 100,
        "eval_count": 50
    }))
    .into_response()
}

/// Bag-of-words embedding: texts sharing most words get a high cosine score.
async fn mock_embed(Json(body): Json<Value>) -> Json<Value> {
    let text = body["input"].as_str().unwrap_or_default().to_lowercase();
    let mut vector = vec![0.0f32; 128];
    for word in text.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()) {
        let bucket = word.bytes().fold(7usize, |acc, b| acc.wrapping_mul(31).wrapping_add(b as usize)) % 128;
        vector[bucket] += 1.0;
    }
    Json(json!({ "embeddings": [vector] }))
}

async fn start_mock(mock: Mock) -> String {
    let app = Router::new()
        .route("/api/chat", post(mock_chat))
        .route("/api/embed", post(mock_embed))
        .with_state(mock);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    url
}

async fn test_pool() -> PgPool {
    crate::config::load_env();
    let pool = PgPool::connect(&crate::config::get_required_env("TEST_DATABASE_URL"))
        .await
        .expect("test database must be running");
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();
    pool
}

fn redis() -> redis::Client {
    redis::Client::open(REDIS_URL).unwrap()
}

/// State wired to the mock, with every optional feature switched OFF so each
/// test enables exactly what it exercises.
async fn base_state(mock: Mock) -> (AppState, Mock) {
    let url = start_mock(mock.clone()).await;
    let mut state = AppState::new(url, test_pool().await, AppSettings::new("test-secret"));
    state.rate_limiter = None;
    state.cache = None;
    state.semantic = None;
    state.embedder = None;
    state.budget = None;
    state.router = ModelRouter::new("tiny-model", "big-model", 3);
    state.pricing = PricingTable::new(
        PricingTable::parse_spec("tiny-model=0.05/0.15,big-model=0.30/0.90").unwrap(),
        "big-model",
    );
    (state, mock)
}

fn chat(model: &str, content: &str) -> ChatCompletionRequest {
    ChatCompletionRequest {
        model: model.to_string(),
        messages: vec![ChatMessageRequest {
            role: ChatRole::User,
            content: content.to_string(),
        }],
        stream: false,
        max_tokens: None,
        temperature: None,
    }
}

fn unique_client() -> String {
    format!("e2e-{}", Uuid::new_v4())
}

async fn call(state: &AppState, client: &str, req: ChatCompletionRequest) -> Result<crate::services::completion::CompletionOutcome, AppErrorKind> {
    run_completion(state, client, Uuid::new_v4(), req, Origin::Interactive).await
}

#[tokio::test]
async fn auto_routes_simple_to_small_and_hard_to_large() {
    let (state, mock) = base_state(Mock::default()).await;
    let client = unique_client();

    let simple = call(&state, &client, chat("auto", "What time do you open today?")).await.unwrap();
    assert_eq!(simple.route, "auto_small");
    assert_eq!(simple.response.model, "tiny-model");

    let hard = call(
        &state,
        &client,
        chat("auto", "Analyze the trade-offs of this design step by step and compare options"),
    )
    .await
    .unwrap();
    assert_eq!(hard.route, "auto_large");
    assert_eq!(hard.response.model, "big-model");

    assert_eq!(mock.models(), vec!["tiny-model", "big-model"]);
    // The small model must be cheaper than the baseline, the large one equal to it.
    assert!(simple.cost_usd < simple.baseline_cost_usd);
    assert!((hard.cost_usd - hard.baseline_cost_usd).abs() < 1e-12);
    assert!(simple.saved_usd() > 0.0);
}

#[tokio::test]
async fn explicit_model_is_passed_through_untouched() {
    let (state, mock) = base_state(Mock::default()).await;
    let outcome = call(&state, &unique_client(), chat("my-custom-model", "hello there friend")).await.unwrap();
    assert_eq!(outcome.route, "explicit");
    assert_eq!(mock.models(), vec!["my-custom-model"]);
}

#[tokio::test]
async fn small_model_missing_escalates_to_large() {
    let mock = Mock {
        missing_models: Arc::new(["tiny-model".to_string()].into()),
        ..Mock::default()
    };
    let (state, mock) = base_state(mock).await;

    let outcome = call(&state, &unique_client(), chat("auto", "Where is the nearest store?")).await.unwrap();

    assert_eq!(outcome.response.model, "big-model");
    assert_eq!(outcome.route, "auto_large");
    assert!(outcome.route_reason.contains("escalated"));
    assert_eq!(mock.models(), vec!["big-model"]);
}

#[tokio::test]
async fn explicit_missing_model_is_an_error_not_escalated() {
    let mock = Mock {
        missing_models: Arc::new(["ghost".to_string()].into()),
        ..Mock::default()
    };
    let (state, _) = base_state(mock).await;

    let result = call(&state, &unique_client(), chat("ghost", "hello there friend")).await;
    assert_eq!(result.unwrap_err(), AppErrorKind::ModelUnavailable);
}

#[tokio::test]
async fn exact_cache_serves_repeat_without_calling_the_model() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.cache = Some(RedisCache::new(redis(), 30));
    let client = unique_client();
    let prompt = format!("What are your opening hours? {}", Uuid::new_v4());

    let first = call(&state, &client, chat("auto", &prompt)).await.unwrap();
    let second = call(&state, &client, chat("auto", &prompt)).await.unwrap();

    assert_eq!(first.served_by, ServedBy::Upstream);
    assert_eq!(second.served_by, ServedBy::ExactCache);
    assert_eq!(mock.calls(), 1);
    assert_eq!(second.cost_usd, 0.0);
    assert!(second.baseline_cost_usd > 0.0);
    assert_ne!(first.response.id, second.response.id, "cache hits get a fresh id");

    // A different client must not see the first client's cached answer.
    let other = call(&state, &unique_client(), chat("auto", &prompt)).await.unwrap();
    assert_eq!(other.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 2);
}

#[tokio::test]
async fn concurrent_identical_requests_share_one_model_call() {
    let (mut state, mock) = base_state(Mock {
        delay_ms: 400,
        ..Mock::default()
    })
    .await;
    state.cache = Some(RedisCache::new(redis(), 30));
    let client = unique_client();
    let prompt = format!("Explain our refund policy {}", Uuid::new_v4());

    let mut handles = Vec::new();
    for _ in 0..6 {
        let state = state.clone();
        let client = client.clone();
        let prompt = prompt.clone();
        handles.push(tokio::spawn(async move {
            call(&state, &client, chat("auto", &prompt)).await
        }));
    }

    let mut upstream = 0;
    for handle in handles {
        let outcome = handle.await.unwrap().expect("every caller gets an answer");
        if outcome.served_by == ServedBy::Upstream {
            upstream += 1;
        }
    }

    assert_eq!(mock.calls(), 1, "single flight must collapse duplicates");
    assert_eq!(upstream, 1);
}

#[tokio::test]
async fn semantic_cache_reuses_answers_for_paraphrases_only() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.semantic = Some(SemanticCache::new(redis(), 0.8, 60, 50).unwrap());
    state.embedder = Some(Embedder::new(state.base_url.clone(), "mock-embed"));
    let client = unique_client();

    let first = call(&state, &client, chat("auto", "where is my order right now")).await.unwrap();
    let paraphrase = call(&state, &client, chat("auto", "where is my order right now please")).await.unwrap();
    let unrelated = call(&state, &client, chat("auto", "how do i reset my password today")).await.unwrap();

    assert_eq!(first.served_by, ServedBy::Upstream);
    assert_eq!(paraphrase.served_by, ServedBy::SemanticCache);
    assert!(paraphrase.similarity.unwrap() >= 0.8);
    assert_eq!(paraphrase.response.choices[0].message.content, first.response.choices[0].message.content);
    assert_eq!(unrelated.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 2);

    // Same words, different client: never shared.
    let other = call(&state, &unique_client(), chat("auto", "where is my order right now please")).await.unwrap();
    assert_eq!(other.served_by, ServedBy::Upstream);
}

#[tokio::test]
async fn semantic_cache_never_mixes_up_different_identifiers() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.semantic = Some(SemanticCache::new(redis(), 0.8, 60, 50).unwrap());
    state.embedder = Some(Embedder::new(state.base_url.clone(), "mock-embed"));
    let client = unique_client();

    let first = call(&state, &client, chat("auto", "what is the status of ticket 1234")).await.unwrap();
    // Embeddings see these as nearly identical; the identifier guard must not.
    let other_ticket = call(&state, &client, chat("auto", "what is the status of ticket 5678")).await.unwrap();
    let same_ticket = call(&state, &client, chat("auto", "what is the status of ticket 1234 please")).await.unwrap();

    assert_eq!(first.served_by, ServedBy::Upstream);
    assert_eq!(other_ticket.served_by, ServedBy::Upstream, "different ticket id must miss");
    assert_eq!(same_ticket.served_by, ServedBy::SemanticCache, "same ticket id may hit");
    assert_eq!(mock.calls(), 2);
}

#[tokio::test]
async fn semantic_cache_respects_system_prompt_context() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.semantic = Some(SemanticCache::new(redis(), 0.8, 60, 50).unwrap());
    state.embedder = Some(Embedder::new(state.base_url.clone(), "mock-embed"));
    let client = unique_client();

    let with_system = |system: &str| {
        let mut req = chat("auto", "where is my order right now");
        req.messages.insert(
            0,
            ChatMessageRequest {
                role: ChatRole::System,
                content: system.to_string(),
            },
        );
        req
    };

    call(&state, &client, with_system("You are a polite support agent")).await.unwrap();
    let different_context = call(&state, &client, with_system("You are a pirate")).await.unwrap();

    assert_eq!(different_context.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 2);
}

#[tokio::test]
async fn semantic_cache_fails_open_when_embeddings_are_down() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.semantic = Some(SemanticCache::new(redis(), 0.8, 60, 50).unwrap());
    state.embedder = Some(Embedder::new("http://127.0.0.1:1", "mock-embed"));

    let outcome = call(&state, &unique_client(), chat("auto", "where is my order right now")).await.unwrap();

    assert_eq!(outcome.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 1);
}

#[tokio::test]
async fn budget_blocks_model_calls_but_not_cache_hits() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.cache = Some(RedisCache::new(redis(), 30));
    state.budget = Some(TokenBudget::new(redis(), 100)); // each mock call uses 150 tokens
    let client = unique_client();
    let first_prompt = format!("first question {}", Uuid::new_v4());

    call(&state, &client, chat("auto", &first_prompt)).await.expect("under budget");

    let blocked = call(&state, &client, chat("auto", &format!("second question {}", Uuid::new_v4()))).await;
    assert!(matches!(blocked, Err(AppErrorKind::BudgetExceeded { retry_after_seconds }) if retry_after_seconds >= 1));
    assert_eq!(mock.calls(), 1, "the blocked request never reached the model");

    let cached = call(&state, &client, chat("auto", &first_prompt)).await.expect("cache hits are free");
    assert_eq!(cached.served_by, ServedBy::ExactCache);

    // Budgets are per client.
    call(&state, &unique_client(), chat("auto", &format!("third question {}", Uuid::new_v4()))).await.unwrap();
}

#[tokio::test]
async fn batch_items_are_processed_by_background_worker() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.batch_workers = 1;
    batch::spawn_workers(state.clone());

    let client = unique_client();
    let repo = BatchRepository::new(state.db.clone());
    let requests: Vec<_> = (0..3)
        .map(|i| chat("auto", &format!("Summarize ticket number {i} {}", Uuid::new_v4())))
        .collect();
    let batch_id = repo.enqueue(&client, &requests).await.unwrap();

    let mut items = Vec::new();
    for _ in 0..60 {
        items = repo.items(batch_id, &client).await.unwrap();
        if items.iter().all(|item| item.status == "completed" || item.status == "failed") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    assert_eq!(items.len(), 3);
    assert!(items.iter().all(|item| item.status == "completed"), "{items:?}");
    assert!(mock.calls() >= 3);
    let content = items[0].response.as_ref().unwrap()["choices"][0]["message"]["content"].as_str().unwrap();
    assert_eq!(content, "answer from tiny-model");

    let origin: (String,) = sqlx::query_as("SELECT origin FROM chat_requests WHERE client_id = $1 LIMIT 1")
        .bind(&client)
        .fetch_one(&state.db)
        .await
        .unwrap();
    assert_eq!(origin.0, "batch");
}

fn request(method: &str, uri: &str, key: Option<&str>, body: Option<Value>) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(key) = key {
        builder = builder.header("authorization", format!("Bearer {key}"));
    }
    match body {
        Some(body) => builder
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

async fn json_body(response: Response) -> Value {
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

#[tokio::test]
async fn http_api_exposes_routing_headers_usage_and_admin_report() {
    let (mut state, _mock) = base_state(Mock::default()).await;
    state.cache = Some(RedisCache::new(redis(), 30));
    let acme = format!("acme{}", Uuid::new_v4().simple());
    let beta = format!("beta{}", Uuid::new_v4().simple());
    state.settings.clients = vec![
        crate::config::settings::ClientCredential { client_id: acme.clone(), api_key: "acme-secret-key".into() },
        crate::config::settings::ClientCredential { client_id: beta.clone(), api_key: "beta-secret-key".into() },
    ];
    state.settings.admin_api_key = Some("admin-secret-key".into());
    let app = create_app_with_state(state);

    let prompt = format!("What is your return policy {}", Uuid::new_v4());
    let body = json!({"model": "auto", "messages": [{"role": "user", "content": prompt}]});

    let first = app.clone().oneshot(request("POST", "/v1/chat/completions", Some("acme-secret-key"), Some(body.clone()))).await.unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers()["x-gateway-cache"], "miss");
    assert_eq!(first.headers()["x-gateway-route"], "auto_small");
    assert_eq!(first.headers()["x-gateway-model"], "tiny-model");
    assert!(first.headers().contains_key("x-gateway-route-reason"));

    let second = app.clone().oneshot(request("POST", "/v1/chat/completions", Some("acme-secret-key"), Some(body.clone()))).await.unwrap();
    assert_eq!(second.headers()["x-gateway-cache"], "exact");
    assert_eq!(second.headers()["x-gateway-cost-usd"], "0.000000");

    // Invalid and unknown keys are rejected; each valid key maps to its own client.
    let bad = app.clone().oneshot(request("POST", "/v1/chat/completions", Some("nope"), Some(body.clone()))).await.unwrap();
    assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);

    let usage = app.clone().oneshot(request("GET", "/v1/usage?hours=1", Some("acme-secret-key"), None)).await.unwrap();
    assert_eq!(usage.status(), StatusCode::OK);
    let usage = json_body(usage).await;
    assert_eq!(usage["client_id"], acme.as_str());
    assert_eq!(usage["totals"]["requests_served"], 2);
    assert_eq!(usage["totals"]["cache_hits"]["exact"], 1);
    assert!(usage["totals"]["saved_usd"].as_f64().unwrap() > 0.0);

    let beta_usage = json_body(app.clone().oneshot(request("GET", "/v1/usage", Some("beta-secret-key"), None)).await.unwrap()).await;
    assert_eq!(beta_usage["totals"]["requests_served"], 0, "clients only see their own usage");

    // Admin report: needs the admin key; a normal client key is not enough.
    let denied = app.clone().oneshot(request("GET", "/v1/admin/usage", Some("acme-secret-key"), None)).await.unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    let admin = app.clone().oneshot(request("GET", &format!("/v1/admin/usage?client={acme}"), Some("admin-secret-key"), None)).await.unwrap();
    assert_eq!(admin.status(), StatusCode::OK);
    let admin = json_body(admin).await;
    assert_eq!(admin["totals"]["requests_served"], 2);
    assert_eq!(admin["by_client"][0]["key"], acme.as_str());
}

#[tokio::test]
async fn http_batch_endpoints_validate_and_scope_by_client() {
    let (mut state, _mock) = base_state(Mock::default()).await;
    state.batch_workers = 1;
    let app = create_app_with_state(state);

    let empty = app.clone().oneshot(request("POST", "/v1/batches", Some("test-secret"), Some(json!({"requests": []})))).await.unwrap();
    assert_eq!(empty.status(), StatusCode::BAD_REQUEST);

    let streaming = json!({"requests": [{"model": "auto", "stream": true, "messages": [{"role": "user", "content": "hello there"}]}]});
    let rejected = app.clone().oneshot(request("POST", "/v1/batches", Some("test-secret"), Some(streaming))).await.unwrap();
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);

    let ok = json!({"requests": [{"model": "auto", "messages": [{"role": "user", "content": "Summarize this ticket please"}]}]});
    let accepted = app.clone().oneshot(request("POST", "/v1/batches", Some("test-secret"), Some(ok))).await.unwrap();
    assert_eq!(accepted.status(), StatusCode::ACCEPTED);
    let accepted = json_body(accepted).await;
    let url = accepted["status_url"].as_str().unwrap().to_string();

    let status = app.clone().oneshot(request("GET", &url, Some("test-secret"), None)).await.unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    assert_eq!(json_body(status).await["total"], 1);

    let unknown = app.clone().oneshot(request("GET", &format!("/v1/batches/{}", Uuid::new_v4()), Some("test-secret"), None)).await.unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

    let unauthenticated = app.oneshot(request("GET", &url, None, None)).await.unwrap();
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
}

// ---------------------------------------------------------------------------
// TIRAC safe-caching policy: adversarial isolation tests.
// ---------------------------------------------------------------------------

fn tirac_policy() -> CachePolicy {
    CachePolicy::Tirac(Box::new(
        TiracPolicy::new(
            "e2e-tirac-secret-0123456789abcdef",
            DEFAULT_NON_CACHEABLE,
            DEFAULT_EXACT_ONLY,
            DEFAULT_PRODUCT_TERMS,
            0.97,
            900,
        )
        .unwrap(),
    ))
}

async fn tirac_state() -> (AppState, Mock) {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.cache = Some(RedisCache::new(redis(), 60));
    state.semantic = Some(SemanticCache::new(redis(), 0.8, 60, 50).unwrap());
    state.embedder = Some(Embedder::new(state.base_url.clone(), "mock-embed"));
    state.policy = tirac_policy();
    (state, mock)
}

async fn call_ctx(
    state: &AppState,
    client: &str,
    req: ChatCompletionRequest,
    ctx: &CacheContext,
) -> crate::services::completion::CompletionOutcome {
    run_completion_with(state, client, Uuid::new_v4(), req, Origin::Interactive, ctx)
        .await
        .unwrap()
}

const Q: &str = "how do i reset the home router";
const Q_SIMILAR: &str = "how do i reset the home router please";

#[tokio::test]
async fn tirac_never_shares_answers_across_tenants() {
    let (state, mock) = tirac_state().await;
    let (a, b) = (unique_client(), unique_client());
    let ctx = CacheContext::default();

    assert_eq!(call_ctx(&state, &a, chat("m", Q), &ctx).await.served_by, ServedBy::Upstream);
    // Identical question from another tenant: miss.
    assert_eq!(call_ctx(&state, &b, chat("m", Q), &ctx).await.served_by, ServedBy::Upstream);
    // Similar question from a third tenant: miss as well.
    let c = unique_client();
    assert_eq!(call_ctx(&state, &c, chat("m", Q_SIMILAR), &ctx).await.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 3);
}

#[tokio::test]
async fn tirac_same_tenant_gets_exact_and_semantic_hits() {
    let (state, mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();

    let first = call_ctx(&state, &a, chat("m", Q), &ctx).await;
    assert_eq!(first.eligibility, Some("cacheable"));
    assert_eq!(call_ctx(&state, &a, chat("m", Q), &ctx).await.served_by, ServedBy::ExactCache);
    assert_eq!(call_ctx(&state, &a, chat("m", Q_SIMILAR), &ctx).await.served_by, ServedBy::SemanticCache);
    assert_eq!(mock.calls(), 1);
}

#[tokio::test]
async fn tirac_scope_and_context_version_partition_the_cache() {
    let (state, mock) = tirac_state().await;
    let a = unique_client();
    let user = CacheContext { scope: Some("role:user".into()), context_version: Some("v1".into()) };
    let admin = CacheContext { scope: Some("role:admin".into()), ..user.clone() };
    let v2 = CacheContext { context_version: Some("v2".into()), ..user.clone() };

    call_ctx(&state, &a, chat("m", Q), &user).await;
    assert_eq!(call_ctx(&state, &a, chat("m", Q), &user).await.served_by, ServedBy::ExactCache);
    // Each other context sees neither the identical nor a similar question.
    assert_eq!(call_ctx(&state, &a, chat("m", Q), &admin).await.served_by, ServedBy::Upstream);
    assert_eq!(call_ctx(&state, &a, chat("m", Q_SIMILAR), &v2).await.served_by, ServedBy::Upstream);
    assert_eq!(call_ctx(&state, &a, chat("m", Q_SIMILAR), &CacheContext::default()).await.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 4);
}

#[tokio::test]
async fn tirac_model_change_is_a_miss() {
    let (state, _mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();
    call_ctx(&state, &a, chat("model-one", Q), &ctx).await;
    assert_eq!(call_ctx(&state, &a, chat("model-two", Q), &ctx).await.served_by, ServedBy::Upstream);
    assert_eq!(call_ctx(&state, &a, chat("model-three", Q_SIMILAR), &ctx).await.served_by, ServedBy::Upstream);
}

#[tokio::test]
async fn tirac_sensitive_requests_are_never_stored_or_served() {
    let (state, mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();
    let prompt = "what is my account balance";
    for _ in 0..3 {
        let outcome = call_ctx(&state, &a, chat("m", prompt), &ctx).await;
        assert_eq!(outcome.served_by, ServedBy::Upstream);
        assert_eq!(outcome.eligibility, Some("non_cacheable"));
    }
    assert_eq!(mock.calls(), 3);
}

#[tokio::test]
async fn tirac_code_is_exact_only() {
    let (state, mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();
    let code = "explain this snippet ```let x = compute(1);``` in simple words";
    let similar = "explain this snippet ```let x = compute(1);``` in simple words please";

    assert_eq!(call_ctx(&state, &a, chat("m", code), &ctx).await.eligibility, Some("exact_only"));
    assert_eq!(call_ctx(&state, &a, chat("m", code), &ctx).await.served_by, ServedBy::ExactCache);
    assert_eq!(call_ctx(&state, &a, chat("m", similar), &ctx).await.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 2);
}

#[tokio::test]
async fn tirac_product_questions_need_a_stricter_match() {
    let (state, _mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();
    let product = "what is the pricing for the team tier";
    let product_similar = "what is the pricing for the team tier please";

    call_ctx(&state, &a, chat("m", product), &ctx).await;
    // ~0.94 similarity: enough for a general question, not for pricing.
    assert_eq!(call_ctx(&state, &a, chat("m", product_similar), &ctx).await.served_by, ServedBy::Upstream);
    // Exact repeats are still served.
    assert_eq!(call_ctx(&state, &a, chat("m", product), &ctx).await.served_by, ServedBy::ExactCache);

    call_ctx(&state, &a, chat("m", Q), &ctx).await;
    assert_eq!(call_ctx(&state, &a, chat("m", Q_SIMILAR), &ctx).await.served_by, ServedBy::SemanticCache);
}

#[tokio::test]
async fn tirac_fails_closed_when_namespace_store_is_down() {
    let (mut state, mock) = tirac_state().await;
    state.cache = Some(RedisCache::new(redis::Client::open("redis://127.0.0.1:1/").unwrap(), 60));
    let a = unique_client();
    let ctx = CacheContext::default();
    for _ in 0..2 {
        let outcome = call_ctx(&state, &a, chat("m", Q), &ctx).await;
        assert_eq!(outcome.served_by, ServedBy::Upstream);
        assert_eq!(outcome.eligibility, Some("non_cacheable"));
    }
    assert_eq!(mock.calls(), 2);
}

#[tokio::test]
async fn tirac_http_invalidation_headers_and_rejections() {
    let (mut state, mock) = tirac_state().await;
    let acme = format!("acme{}", Uuid::new_v4().simple());
    let beta = format!("beta{}", Uuid::new_v4().simple());
    state.settings.clients = vec![
        crate::config::settings::ClientCredential { client_id: acme.clone(), api_key: "acme-secret-key".into() },
        crate::config::settings::ClientCredential { client_id: beta.clone(), api_key: "beta-secret-key".into() },
    ];
    let db = state.db.clone();
    let app = create_app_with_state(state);
    let body = json!({"model": "m", "messages": [{"role": "user", "content": Q}]});
    let post = |key: &str, body: Value| request("POST", "/v1/chat/completions", Some(key), Some(body));

    let first = app.clone().oneshot(post("acme-secret-key", body.clone())).await.unwrap();
    assert_eq!(first.headers()["x-gateway-cache"], "miss");
    assert_eq!(first.headers()["x-gateway-cache-eligibility"], "cacheable");
    let second = app.clone().oneshot(post("acme-secret-key", body.clone())).await.unwrap();
    assert_eq!(second.headers()["x-gateway-cache"], "exact");
    // Warm beta too so we can prove acme's invalidation leaves it alone.
    app.clone().oneshot(post("beta-secret-key", body.clone())).await.unwrap();

    // A different scope header is a different cache.
    let scoped = {
        let mut req = post("acme-secret-key", body.clone());
        req.headers_mut().insert("x-cache-scope", "role:admin".parse().unwrap());
        app.clone().oneshot(req).await.unwrap()
    };
    assert_eq!(scoped.headers()["x-gateway-cache"], "miss");

    // Invalidate acme only.
    let invalidated = app.clone().oneshot(request("POST", "/v1/cache/invalidate", Some("acme-secret-key"), None)).await.unwrap();
    assert_eq!(invalidated.status(), StatusCode::OK);
    assert_eq!(json_body(invalidated).await["namespace"], 1);
    let after = app.clone().oneshot(post("acme-secret-key", body.clone())).await.unwrap();
    assert_eq!(after.headers()["x-gateway-cache"], "miss");
    let beta_after = app.clone().oneshot(post("beta-secret-key", body.clone())).await.unwrap();
    assert_eq!(beta_after.headers()["x-gateway-cache"], "exact");

    // Unknown / revoked key: 401, and invalidation needs a key too.
    assert_eq!(app.clone().oneshot(post("revoked-key", body.clone())).await.unwrap().status(), StatusCode::UNAUTHORIZED);
    assert_eq!(app.clone().oneshot(request("POST", "/v1/cache/invalidate", Some("revoked-key"), None)).await.unwrap().status(), StatusCode::UNAUTHORIZED);

    // The tenant can never be chosen from the body.
    let spoof = json!({"model": "m", "tenant_id": beta, "messages": [{"role": "user", "content": Q}]});
    assert_eq!(app.clone().oneshot(post("acme-secret-key", spoof)).await.unwrap().status(), StatusCode::BAD_REQUEST);

    // Malformed cache headers are rejected, not ignored.
    let mut bad = post("acme-secret-key", body.clone());
    bad.headers_mut().insert("x-cache-scope", "x".repeat(300).parse().unwrap());
    assert_eq!(app.clone().oneshot(bad).await.unwrap().status(), StatusCode::BAD_REQUEST);

    assert!(mock.calls() >= 4);
    let recorded: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM chat_requests WHERE client_id = $1 AND cache_eligibility = 'cacheable'",
    )
    .bind(&acme)
    .fetch_one(&db)
    .await
    .unwrap();
    assert!(recorded.0 >= 3);
}

#[tokio::test]
async fn invalidation_is_refused_in_basic_mode() {
    let (mut state, _mock) = base_state(Mock::default()).await;
    state.settings.clients = vec![crate::config::settings::ClientCredential {
        client_id: unique_client(),
        api_key: "acme-secret-key".into(),
    }];
    let app = create_app_with_state(state);
    let response = app.oneshot(request("POST", "/v1/cache/invalidate", Some("acme-secret-key"), None)).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}
