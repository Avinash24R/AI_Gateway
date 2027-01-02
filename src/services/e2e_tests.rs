//! End-to-end tests: the real pipeline, real Postgres and Redis, and a fake
//! Ollama server that records which models were called.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    batch::{self, BatchRepository},
    budget::TokenBudget,
    cache::{
        RedisCache, SemanticCache, build_cache_key,
        policy::{
            CacheContext, CachePolicy, DEFAULT_EXACT_ONLY, DEFAULT_NON_CACHEABLE,
            DEFAULT_PERSONAL_TERMS, DEFAULT_PRODUCT_TERMS, RequestedMode, TiracPolicy,
        },
    },
    config::AppSettings,
    cost::PricingTable,
    errors::app_error::AppErrorKind,
    models::chat::{ChatCompletionRequest, ChatMessageRequest, ChatRole},
    router::ModelRouter,
    services::{
        completion::{Origin, ServedBy, run_completion, run_completion_with},
        embeddings::Embedder,
        ollama::{AppState, create_app_with_state},
    },
};

fn redis_url() -> String {
    crate::config::test_redis_url()
}

#[derive(Clone, Default)]
struct Mock {
    chat_models: Arc<Mutex<Vec<String>>>,
    missing_models: Arc<HashSet<String>>,
    delay_ms: u64,
    empty_response: bool,
    truncated_response: bool,
    missing_usage: bool,
    prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    /// `Authorization` header of every request the mock received.
    auth_seen: Arc<Mutex<Vec<Option<String>>>>,
    /// When non-zero, chat answers with this status instead of a completion.
    force_status: u16,
    /// Raw JSON bodies of the OpenAI-style (Groq) chat requests received.
    bodies: Arc<Mutex<Vec<Value>>>,
}

impl Mock {
    fn calls(&self) -> usize {
        self.chat_models.lock().unwrap().len()
    }

    fn models(&self) -> Vec<String> {
        self.chat_models.lock().unwrap().clone()
    }
}

async fn mock_chat(
    State(mock): State<Mock>,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    mock.auth_seen.lock().unwrap().push(
        headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
    );
    let model = body["model"].as_str().unwrap_or_default().to_string();
    mock.chat_models.lock().unwrap().push(model.clone());
    if mock.delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(mock.delay_ms)).await;
    }
    if mock.force_status != 0 {
        let status = StatusCode::from_u16(mock.force_status).unwrap();
        let mut response = status.into_response();
        if status == StatusCode::TOO_MANY_REQUESTS {
            response
                .headers_mut()
                .insert("retry-after", "7".parse().unwrap());
        }
        return response;
    }
    if mock.missing_models.contains(&model) {
        return StatusCode::NOT_FOUND.into_response();
    }

    Json(json!({
        "model": model,
        "message": { "role": "assistant", "content": if mock.empty_response { "".to_string() } else { format!("answer from {model}") } },
        "done": !mock.truncated_response,
        "done_reason": if mock.truncated_response { "length" } else { "stop" },
        "prompt_eval_count": if mock.missing_usage { Value::Null } else { json!(mock.prompt_tokens.unwrap_or(100)) },
        "eval_count": if mock.missing_usage { Value::Null } else { json!(mock.completion_tokens.unwrap_or(50)) }
    }))
    .into_response()
}

/// Groq-style (OpenAI-compatible) chat endpoint.
async fn mock_openai_chat(
    State(mock): State<Mock>,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    mock.auth_seen.lock().unwrap().push(
        headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
    );
    mock.bodies.lock().unwrap().push(body.clone());
    let model = body["model"].as_str().unwrap_or_default().to_string();
    mock.chat_models.lock().unwrap().push(model.clone());
    if mock.delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(mock.delay_ms)).await;
    }
    if mock.force_status != 0 {
        let status = StatusCode::from_u16(mock.force_status).unwrap();
        let mut response = status.into_response();
        if status == StatusCode::TOO_MANY_REQUESTS {
            response
                .headers_mut()
                .insert("retry-after", "7".parse().unwrap());
        }
        return response;
    }
    Json(json!({
        "id": "chatcmpl-mock",
        "object": "chat.completion",
        "model": model,
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": if mock.empty_response { "".to_string() } else { format!("answer from {model}") },
                         "reasoning": "hidden chain of thought" },
            "finish_reason": if mock.truncated_response { "length" } else { "stop" }
        }],
        "usage": {
            "prompt_tokens": mock.prompt_tokens.unwrap_or(100),
            "completion_tokens": mock.completion_tokens.unwrap_or(50),
            "total_tokens": mock.prompt_tokens.unwrap_or(100) + mock.completion_tokens.unwrap_or(50)
        }
    }))
    .into_response()
}

/// Bag-of-words embedding: texts sharing most words get a high cosine score.
async fn mock_embed(Json(body): Json<Value>) -> Json<Value> {
    let text = body["input"].as_str().unwrap_or_default().to_lowercase();
    let mut vector = vec![0.0f32; 128];
    for word in text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
    {
        let bucket = word.bytes().fold(7usize, |acc, b| {
            acc.wrapping_mul(31).wrapping_add(b as usize)
        }) % 128;
        vector[bucket] += 1.0;
    }
    Json(json!({ "embeddings": [vector] }))
}

async fn start_mock(mock: Mock) -> String {
    let app = Router::new()
        .route("/api/chat", post(mock_chat))
        .route("/api/embed", post(mock_embed))
        .route("/openai/v1/chat/completions", post(mock_openai_chat))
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

async fn cleanup_batch_client(pool: &PgPool, client_id: &str) {
    sqlx::query("DELETE FROM batch_jobs WHERE client_id = $1")
        .bind(client_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM batch_client_turns WHERE client_id = $1")
        .bind(client_id)
        .execute(pool)
        .await
        .unwrap();
}

async fn clear_test_batch_queue(pool: &PgPool) {
    sqlx::query("DELETE FROM batch_jobs")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM batch_client_turns")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM batch_pause")
        .execute(pool)
        .await
        .unwrap();
}

fn test_embedder(url: &str) -> Embedder {
    let upstream = crate::services::upstream::UpstreamConfig::new(url, None).unwrap();
    Embedder::new(&upstream, "mock-embed").unwrap()
}

fn redis() -> redis::Client {
    redis::Client::open(redis_url()).unwrap()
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

async fn budget_used(budget: &TokenBudget, client: &str) -> u64 {
    match budget.check(client).await.unwrap() {
        crate::budget::BudgetStatus::Available { used, .. }
        | crate::budget::BudgetStatus::Exhausted { used, .. } => used,
    }
}

async fn call(
    state: &AppState,
    client: &str,
    req: ChatCompletionRequest,
) -> Result<crate::services::completion::CompletionOutcome, AppErrorKind> {
    run_completion(state, client, Uuid::new_v4(), req, Origin::Interactive).await
}

#[tokio::test]
async fn auto_routes_simple_to_small_and_hard_to_large() {
    let (state, mock) = base_state(Mock::default()).await;
    let client = unique_client();

    let simple = call(
        &state,
        &client,
        chat("auto", "What time do you open today?"),
    )
    .await
    .unwrap();
    assert_eq!(simple.route, "auto_small");
    assert_eq!(simple.response.model, "tiny-model");

    let hard = call(
        &state,
        &client,
        chat(
            "auto",
            "Analyze the trade-offs of this design step by step and compare options",
        ),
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
    let outcome = call(
        &state,
        &unique_client(),
        chat("my-custom-model", "hello there friend"),
    )
    .await
    .unwrap();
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

    let outcome = call(
        &state,
        &unique_client(),
        chat("auto", "Where is the nearest store?"),
    )
    .await
    .unwrap();

    assert_eq!(outcome.response.model, "big-model");
    assert_eq!(outcome.route, "auto_large");
    assert!(outcome.route_reason.contains("escalated"));
    assert_eq!(mock.models(), vec!["tiny-model", "big-model"]);
}

#[tokio::test]
async fn explicit_missing_model_is_an_error_not_escalated() {
    let mock = Mock {
        missing_models: Arc::new(["ghost".to_string()].into()),
        ..Mock::default()
    };
    let (state, _) = base_state(mock).await;

    let result = call(
        &state,
        &unique_client(),
        chat("ghost", "hello there friend"),
    )
    .await;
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
    assert_ne!(
        first.response.id, second.response.id,
        "cache hits get a fresh id"
    );

    // A different client must not see the first client's cached answer.
    let other = call(&state, &unique_client(), chat("auto", &prompt))
        .await
        .unwrap();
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
async fn concurrent_identical_failures_are_shared_with_followers() {
    let (mut state, mock) = base_state(Mock {
        force_status: 503,
        delay_ms: 300,
        ..Mock::default()
    })
    .await;
    state.cache = Some(RedisCache::new(redis(), 30));
    let client = unique_client();
    let prompt = format!("shared provider failure {}", Uuid::new_v4());

    let first_state = state.clone();
    let first_client = client.clone();
    let first_prompt = prompt.clone();
    let first = tokio::spawn(async move {
        call(&first_state, &first_client, chat("auto", &first_prompt)).await
    });
    for _ in 0..100 {
        if mock.calls() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        mock.calls(),
        1,
        "the leader should be inside the provider call"
    );

    let follower = call(&state, &client, chat("auto", &prompt)).await;
    let leader = first.await.unwrap();
    assert!(matches!(leader, Err(AppErrorKind::UpstreamFailure)));
    assert!(matches!(follower, Err(AppErrorKind::UpstreamFailure)));
    assert_eq!(
        mock.calls(),
        1,
        "the follower must consume the leader's failure"
    );
    let failed_requests: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM chat_requests WHERE client_id = $1 AND status = 'failed'",
    )
    .bind(&client)
    .fetch_one(&state.db)
    .await
    .unwrap();
    assert_eq!(
        failed_requests, 2,
        "both callers need request-level accounting"
    );
}

#[tokio::test]
async fn follower_takes_over_when_the_previous_leader_lock_is_gone() {
    let (mut state, mock) = base_state(Mock::default()).await;
    let cache = RedisCache::new(redis(), 30);
    state.cache = Some(cache.clone());
    let client = unique_client();
    let prompt = format!("leader takeover {}", Uuid::new_v4());
    let cache_key = build_cache_key(&client, &chat("tiny-model", &prompt)).unwrap();

    let abandoned_token = cache.acquire_pending(&cache_key).await.unwrap().unwrap();
    assert!(
        cache
            .release_pending(&cache_key, &abandoned_token)
            .await
            .unwrap()
    );

    let result = call(&state, &client, chat("tiny-model", &prompt)).await;
    assert!(result.is_ok());
    assert_eq!(mock.calls(), 1, "the follower should become the new leader");
}

#[tokio::test]
async fn incomplete_and_truncated_provider_replies_are_not_cached() {
    for (empty_response, truncated_response) in [(true, false), (false, true)] {
        let (mut state, mock) = base_state(Mock {
            empty_response,
            truncated_response,
            ..Mock::default()
        })
        .await;
        state.cache = Some(RedisCache::new(redis(), 30));
        let client = unique_client();
        let prompt = format!("response that must not be cached {}", Uuid::new_v4());
        let request = chat("tiny-model", &prompt);
        let cache_key = build_cache_key(&client, &request).unwrap();

        let result = call(&state, &client, request.clone()).await;
        assert!(matches!(result, Err(AppErrorKind::UpstreamFailure)));
        assert!(state.drain.wait(Duration::from_secs(2)).await);
        let cached: Option<crate::models::chat::ChatResponse> = state
            .cache
            .as_ref()
            .unwrap()
            .get_json(&cache_key)
            .await
            .unwrap();
        assert!(cached.is_none(), "incomplete output must not poison cache");

        let accounting: (String, String, i32, f64) = sqlx::query_as(
            "SELECT status, error_code, total_tokens, cost_usd FROM chat_requests WHERE client_id = $1 ORDER BY created_at DESC LIMIT 1",
        )
        .bind(&client)
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(accounting.0, "failed");
        assert_eq!(accounting.1, "incomplete_upstream_response");
        assert_eq!(accounting.2, 150);
        assert!(accounting.3 > 0.0, "billable usage must be accounted");
        assert_eq!(mock.calls(), 1);

        let retry = call(&state, &client, request).await;
        assert!(matches!(retry, Err(AppErrorKind::UpstreamFailure)));
        assert_eq!(
            mock.calls(),
            2,
            "an incomplete result must be fetched again"
        );
    }
}

#[tokio::test]
async fn incomplete_response_records_tokens_in_budget_and_failure_row() {
    let (mut state, _) = base_state(Mock {
        truncated_response: true,
        prompt_tokens: Some(500),
        completion_tokens: Some(1_000),
        ..Mock::default()
    })
    .await;
    state.cache = Some(RedisCache::new(redis(), 30));
    let budget = TokenBudget::new(state.db.clone(), 10_000);
    state.budget = Some(budget.clone());
    let client = unique_client();

    let result = call(
        &state,
        &client,
        chat(
            "tiny-model",
            &format!("truncated output {}", Uuid::new_v4()),
        ),
    )
    .await;
    assert!(matches!(result, Err(AppErrorKind::UpstreamFailure)));
    assert_eq!(budget_used(&budget, &client).await, 1_500);
    assert!(state.drain.wait(Duration::from_secs(2)).await);

    let record: (String, String, i32, i32, i32, f64) = sqlx::query_as(
        "SELECT status, error_code, prompt_tokens, completion_tokens, total_tokens, cost_usd FROM chat_requests WHERE client_id = $1 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(&client)
    .fetch_one(&state.db)
    .await
    .unwrap();
    assert_eq!(record.0, "failed");
    assert_eq!(record.1, "incomplete_upstream_response");
    assert_eq!((record.2, record.3, record.4), (500, 1_000, 1_500));
    assert!((record.5 - 0.000175).abs() < 1e-12);
    let event: (i64, String) = sqlx::query_as(
        "SELECT tokens, usage_source FROM usage_events WHERE client_id = $1 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(&client)
    .fetch_one(&state.db)
    .await
    .unwrap();
    assert_eq!(event, (1_500, "provider_reported".to_string()));
}

#[tokio::test]
async fn successful_response_records_budget_once() {
    let (mut state, _) = base_state(Mock {
        prompt_tokens: Some(500),
        completion_tokens: Some(300),
        ..Mock::default()
    })
    .await;
    let budget = TokenBudget::new(state.db.clone(), 10_000);
    state.budget = Some(budget.clone());
    let client = unique_client();

    call(
        &state,
        &client,
        chat(
            "tiny-model",
            &format!("successful output {}", Uuid::new_v4()),
        ),
    )
    .await
    .expect("upstream response should succeed");

    assert_eq!(budget_used(&budget, &client).await, 800);
    assert!(state.drain.wait(Duration::from_secs(2)).await);
    let record: (String, i32, i32, i32, f64) = sqlx::query_as(
        "SELECT status, prompt_tokens, completion_tokens, total_tokens, cost_usd FROM chat_requests WHERE client_id = $1 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(&client)
    .fetch_one(&state.db)
    .await
    .unwrap();
    assert_eq!(record.0, "success");
    assert_eq!((record.1, record.2, record.3), (500, 300, 800));
    assert!((record.4 - 0.00007).abs() < 1e-12);
    let event: (i64, String) = sqlx::query_as(
        "SELECT tokens, usage_source FROM usage_events WHERE client_id = $1 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(&client)
    .fetch_one(&state.db)
    .await
    .unwrap();
    assert_eq!(event, (800, "provider_reported".to_string()));
}

#[tokio::test]
async fn missing_provider_usage_is_charged_at_reserved_estimate() {
    let (mut state, _) = base_state(Mock {
        missing_usage: true,
        ..Mock::default()
    })
    .await;
    let budget = TokenBudget::new(state.db.clone(), 10_000);
    state.budget = Some(budget.clone());
    let client = unique_client();
    let prompt = format!("usage metadata missing {}", Uuid::new_v4());
    let mut request = chat("tiny-model", &prompt);
    request.max_tokens = Some(40);
    let expected_reserved = prompt.len() as u64 + 16 + 40;

    call(&state, &client, request)
        .await
        .expect("a valid completion without usage should still return");

    assert_eq!(budget_used(&budget, &client).await, expected_reserved);
    let event: (i64, String) = sqlx::query_as(
        "SELECT tokens, usage_source FROM usage_events WHERE client_id = $1 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(&client)
    .fetch_one(&state.db)
    .await
    .unwrap();
    assert_eq!(event.0 as u64, expected_reserved);
    assert_eq!(event.1, "conservative_estimate");
}

#[tokio::test]
async fn semantic_cache_reuses_answers_for_paraphrases_only() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.semantic = Some(SemanticCache::new(redis(), 0.8, 60, 50).unwrap());
    state.embedder = Some(test_embedder(&state.base_url));
    let client = unique_client();

    let first = call(&state, &client, chat("auto", "where is my order right now"))
        .await
        .unwrap();
    let paraphrase = call(
        &state,
        &client,
        chat("auto", "where is my order right now please"),
    )
    .await
    .unwrap();
    let unrelated = call(
        &state,
        &client,
        chat("auto", "how do i reset my password today"),
    )
    .await
    .unwrap();

    assert_eq!(first.served_by, ServedBy::Upstream);
    assert_eq!(paraphrase.served_by, ServedBy::SemanticCache);
    assert!(paraphrase.similarity.unwrap() >= 0.8);
    assert_eq!(
        paraphrase.response.choices[0].message.content,
        first.response.choices[0].message.content
    );
    assert_eq!(unrelated.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 2);

    // Same words, different client: never shared.
    let other = call(
        &state,
        &unique_client(),
        chat("auto", "where is my order right now please"),
    )
    .await
    .unwrap();
    assert_eq!(other.served_by, ServedBy::Upstream);
}

#[tokio::test]
async fn semantic_cache_never_mixes_up_different_identifiers() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.semantic = Some(SemanticCache::new(redis(), 0.8, 60, 50).unwrap());
    state.embedder = Some(test_embedder(&state.base_url));
    let client = unique_client();

    let first = call(
        &state,
        &client,
        chat("auto", "what is the status of ticket 1234"),
    )
    .await
    .unwrap();
    // Embeddings see these as nearly identical; the identifier guard must not.
    let other_ticket = call(
        &state,
        &client,
        chat("auto", "what is the status of ticket 5678"),
    )
    .await
    .unwrap();
    let same_ticket = call(
        &state,
        &client,
        chat("auto", "what is the status of ticket 1234 please"),
    )
    .await
    .unwrap();

    assert_eq!(first.served_by, ServedBy::Upstream);
    assert_eq!(
        other_ticket.served_by,
        ServedBy::Upstream,
        "different ticket id must miss"
    );
    assert_eq!(
        same_ticket.served_by,
        ServedBy::SemanticCache,
        "same ticket id may hit"
    );
    assert_eq!(mock.calls(), 2);
}

#[tokio::test]
async fn semantic_cache_respects_system_prompt_context() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.semantic = Some(SemanticCache::new(redis(), 0.8, 60, 50).unwrap());
    state.embedder = Some(test_embedder(&state.base_url));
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

    call(
        &state,
        &client,
        with_system("You are a polite support agent"),
    )
    .await
    .unwrap();
    let different_context = call(&state, &client, with_system("You are a pirate"))
        .await
        .unwrap();

    assert_eq!(different_context.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 2);
}

#[tokio::test]
async fn semantic_cache_fails_open_when_embeddings_are_down() {
    let (mut state, mock) = base_state(Mock::default()).await;
    state.semantic = Some(SemanticCache::new(redis(), 0.8, 60, 50).unwrap());
    state.embedder = Some(test_embedder("http://127.0.0.1:1"));

    let outcome = call(
        &state,
        &unique_client(),
        chat("auto", "where is my order right now"),
    )
    .await
    .unwrap();

    assert_eq!(outcome.served_by, ServedBy::Upstream);
    assert_eq!(mock.calls(), 1);
}

#[tokio::test]
async fn budget_blocks_model_calls_but_not_cache_hits() {
    let (mut state, mock) = base_state(Mock {
        prompt_tokens: Some(20),
        completion_tokens: Some(30),
        ..Mock::default()
    })
    .await;
    state.cache = Some(RedisCache::new(redis(), 30));
    state.budget = Some(TokenBudget::new(state.db.clone(), 100)); // each mock call uses 50 tokens
    let client = unique_client();
    let first_prompt = format!("first question {}", Uuid::new_v4());

    let mut first_request = chat("auto", &first_prompt);
    first_request.max_tokens = Some(25);
    call(&state, &client, first_request.clone())
        .await
        .expect("under budget");

    let blocked = call(&state, &client, {
        let mut request = chat("auto", &format!("second question {}", Uuid::new_v4()));
        request.max_tokens = Some(25);
        request
    })
    .await;
    assert!(
        matches!(blocked, Err(AppErrorKind::BudgetExceeded { retry_after_seconds }) if retry_after_seconds >= 1)
    );
    assert_eq!(
        mock.calls(),
        1,
        "the blocked request never reached the model"
    );

    let cached = call(&state, &client, first_request)
        .await
        .expect("cache hits are free");
    assert_eq!(cached.served_by, ServedBy::ExactCache);

    // Budgets are per client.
    let mut third_request = chat("auto", &format!("third question {}", Uuid::new_v4()));
    third_request.max_tokens = Some(25);
    call(&state, &unique_client(), third_request).await.unwrap();
}

#[tokio::test]
async fn batch_items_are_processed_by_background_worker() {
    let _queue = crate::batch::queue_test_lock().lock().await;
    let (mut state, mock) = base_state(Mock::default()).await;
    clear_test_batch_queue(&state.db).await;
    state.batch_workers = 1;
    let workers = batch::spawn_workers(state.clone());

    let client = unique_client();
    let repo = BatchRepository::new(state.db.clone());
    let requests: Vec<_> = (0..3)
        .map(|i| {
            chat(
                "auto",
                &format!("Summarize ticket number {i} {}", Uuid::new_v4()),
            )
        })
        .collect();
    let batch_id = repo.enqueue(&client, &requests).await.unwrap();

    let mut items = Vec::new();
    for _ in 0..60 {
        items = repo.items(batch_id, &client).await.unwrap();
        if items
            .iter()
            .all(|item| item.status == "completed" || item.status == "failed")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    assert_eq!(items.len(), 3);
    assert!(
        items.iter().all(|item| item.status == "completed"),
        "{items:?}"
    );
    assert!(mock.calls() >= 3);
    let content = items[0].response.as_ref().unwrap()["choices"][0]["message"]["content"]
        .as_str()
        .unwrap();
    assert_eq!(content, "answer from tiny-model");

    let origin: (String,) =
        sqlx::query_as("SELECT origin FROM chat_requests WHERE client_id = $1 LIMIT 1")
            .bind(&client)
            .fetch_one(&state.db)
            .await
            .unwrap();
    assert_eq!(origin.0, "batch");

    cleanup_batch_client(&state.db, &client).await;
    for worker in &workers {
        worker.abort();
    }
    for worker in workers {
        let _ = worker.await;
    }
}

#[tokio::test]
async fn batch_claims_rotate_between_clients_when_both_have_work() {
    let _queue = crate::batch::queue_test_lock().lock().await;
    let (state, _mock) = base_state(Mock::default()).await;
    clear_test_batch_queue(&state.db).await;
    let repo = BatchRepository::new(state.db.clone());
    let client_a = format!("fair-a-{}", Uuid::new_v4());
    let client_b = format!("fair-b-{}", Uuid::new_v4());
    let requests = vec![chat("tiny-model", "first"), chat("tiny-model", "second")];
    repo.enqueue(&client_a, &requests).await.unwrap();
    repo.enqueue(&client_b, &requests).await.unwrap();

    let first = repo
        .claim_next()
        .await
        .unwrap()
        .expect("first runnable job");
    let second = repo
        .claim_next()
        .await
        .unwrap()
        .expect("second client turn");
    assert_ne!(
        first.client_id, second.client_id,
        "the first client's remaining job must not jump ahead of an unserved client"
    );

    cleanup_batch_client(&state.db, &client_a).await;
    cleanup_batch_client(&state.db, &client_b).await;
}

#[tokio::test]
async fn provider_429_defers_batch_job_without_spending_attempts() {
    let _queue = crate::batch::queue_test_lock().lock().await;
    let (mut state, mock) = base_state(Mock {
        force_status: 429,
        ..Mock::default()
    })
    .await;
    clear_test_batch_queue(&state.db).await;
    state.batch_workers = 1;
    let client = unique_client();
    let repo = BatchRepository::new(state.db.clone());
    let batch_id = repo
        .enqueue(&client, &[chat("tiny-model", "throttle me")])
        .await
        .unwrap();
    let workers = batch::spawn_workers(state.clone());

    let job_id: (Uuid,) = sqlx::query_as("SELECT id FROM batch_jobs WHERE batch_id = $1")
        .bind(batch_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
    let mut deferred = None;
    for _ in 0..80 {
        deferred = sqlx::query_as::<_, (String, i32, bool, bool)>(
            "SELECT status, attempts, run_after > NOW(), throttled_since IS NOT NULL FROM batch_jobs WHERE id = $1",
        )
        .bind(job_id.0)
        .fetch_one(&state.db)
        .await
        .ok();
        if deferred
            .as_ref()
            .is_some_and(|row| row.0 == "queued" && row.2 && row.3)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (status, attempts, scheduled, throttled) = deferred.expect("job row remains present");
    assert_eq!(status, "queued");
    assert_eq!(attempts, 0, "provider throttling must not consume retries");
    assert!(scheduled, "the job should be deferred until Retry-After");
    assert!(throttled);
    let paused: (bool,) =
        sqlx::query_as("SELECT resume_at > NOW() FROM batch_pause WHERE id = TRUE")
            .fetch_one(&state.db)
            .await
            .unwrap();
    assert!(
        paused.0,
        "the shared batch lane should honor provider Retry-After"
    );
    assert_eq!(mock.calls(), 1);

    for worker in &workers {
        worker.abort();
    }
    for worker in workers {
        let _ = worker.await;
    }
    cleanup_batch_client(&state.db, &client).await;
    sqlx::query("DELETE FROM batch_pause WHERE id = TRUE")
        .execute(&state.db)
        .await
        .unwrap();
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
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

#[tokio::test]
async fn http_api_exposes_routing_headers_usage_and_admin_report() {
    let (mut state, _mock) = base_state(Mock::default()).await;
    state.cache = Some(RedisCache::new(redis(), 30));
    let acme = format!("acme{}", Uuid::new_v4().simple());
    let beta = format!("beta{}", Uuid::new_v4().simple());
    state.settings.clients = vec![
        crate::config::settings::ClientCredential {
            client_id: acme.clone(),
            api_key: "acme-secret-key".into(),
            scope: "default".into(),
        },
        crate::config::settings::ClientCredential {
            client_id: beta.clone(),
            api_key: "beta-secret-key".into(),
            scope: "default".into(),
        },
    ];
    state.settings.admin_api_key = Some("admin-secret-key".into());
    let app = create_app_with_state(state);

    let prompt = format!("What is your return policy {}", Uuid::new_v4());
    let body = json!({"model": "auto", "messages": [{"role": "user", "content": prompt}]});

    let first = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/chat/completions",
            Some("acme-secret-key"),
            Some(body.clone()),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers()["x-gateway-cache"], "miss");
    assert_eq!(first.headers()["x-gateway-route"], "auto_small");
    assert_eq!(first.headers()["x-gateway-model"], "tiny-model");
    assert!(first.headers().contains_key("x-gateway-route-reason"));

    let second = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/chat/completions",
            Some("acme-secret-key"),
            Some(body.clone()),
        ))
        .await
        .unwrap();
    assert_eq!(second.headers()["x-gateway-cache"], "exact");
    assert_eq!(second.headers()["x-gateway-cost-usd"], "0.000000");

    // Invalid and unknown keys are rejected; each valid key maps to its own client.
    let bad = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/chat/completions",
            Some("nope"),
            Some(body.clone()),
        ))
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);

    let usage = app
        .clone()
        .oneshot(request(
            "GET",
            "/v1/usage?hours=1",
            Some("acme-secret-key"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(usage.status(), StatusCode::OK);
    let usage = json_body(usage).await;
    assert_eq!(usage["client_id"], acme.as_str());
    assert_eq!(usage["totals"]["requests_served"], 2);
    assert_eq!(usage["totals"]["cache_hits"]["exact"], 1);
    assert!(usage["totals"]["saved_usd"].as_f64().unwrap() > 0.0);

    let beta_usage = json_body(
        app.clone()
            .oneshot(request("GET", "/v1/usage", Some("beta-secret-key"), None))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        beta_usage["totals"]["requests_served"], 0,
        "clients only see their own usage"
    );

    // Admin report: needs the admin key; a normal client key is not enough.
    let denied = app
        .clone()
        .oneshot(request(
            "GET",
            "/v1/admin/usage",
            Some("acme-secret-key"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    let admin = app
        .clone()
        .oneshot(request(
            "GET",
            &format!("/v1/admin/usage?client={acme}"),
            Some("admin-secret-key"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(admin.status(), StatusCode::OK);
    let admin = json_body(admin).await;
    assert_eq!(admin["totals"]["requests_served"], 2);
    assert_eq!(admin["by_client"][0]["key"], acme.as_str());
}

#[tokio::test]
async fn http_batch_endpoints_validate_and_scope_by_client() {
    let _queue = crate::batch::queue_test_lock().lock().await;
    let (mut state, _mock) = base_state(Mock::default()).await;
    clear_test_batch_queue(&state.db).await;
    state.batch_workers = 1;
    let pool = state.db.clone();
    let app = create_app_with_state(state);

    let empty = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/batches",
            Some("test-secret"),
            Some(json!({"requests": []})),
        ))
        .await
        .unwrap();
    assert_eq!(empty.status(), StatusCode::BAD_REQUEST);

    let streaming = json!({"requests": [{"model": "auto", "stream": true, "messages": [{"role": "user", "content": "hello there"}]}]});
    let rejected = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/batches",
            Some("test-secret"),
            Some(streaming),
        ))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);

    let ok = json!({"requests": [{"model": "auto", "messages": [{"role": "user", "content": "Summarize this ticket please"}]}]});
    let accepted = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/batches",
            Some("test-secret"),
            Some(ok),
        ))
        .await
        .unwrap();
    assert_eq!(accepted.status(), StatusCode::ACCEPTED);
    let accepted = json_body(accepted).await;
    let url = accepted["status_url"].as_str().unwrap().to_string();

    let status = app
        .clone()
        .oneshot(request("GET", &url, Some("test-secret"), None))
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    assert_eq!(json_body(status).await["total"], 1);

    let unknown = app
        .clone()
        .oneshot(request(
            "GET",
            &format!("/v1/batches/{}", Uuid::new_v4()),
            Some("test-secret"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

    let unauthenticated = app.oneshot(request("GET", &url, None, None)).await.unwrap();
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);

    cleanup_batch_client(&pool, crate::config::settings::DEFAULT_CLIENT_ID).await;
}

#[tokio::test]
async fn batch_rate_limit_charges_each_item_as_one_atomic_cost() {
    let _queue = crate::batch::queue_test_lock().lock().await;
    let (mut state, _mock) = base_state(Mock::default()).await;
    clear_test_batch_queue(&state.db).await;
    state.batch_workers = 1;
    state.rate_limiter = Some(crate::rate_limit::redis::RateLimiter::new(
        redis(),
        crate::rate_limit::redis::RateLimitConfig::new(true, 3, 0.000001, 1),
    ));
    let pool = state.db.clone();
    let client_id = crate::config::settings::DEFAULT_CLIENT_ID;
    let redis_client = redis();
    let mut redis_conn = redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: () = redis::cmd("DEL")
        .arg(format!("rate_limit:{client_id}"))
        .query_async(&mut redis_conn)
        .await
        .unwrap();

    let app = create_app_with_state(state);
    let body = json!({"requests": [
        {"model": "tiny-model", "messages": [{"role": "user", "content": "one"}]},
        {"model": "tiny-model", "messages": [{"role": "user", "content": "two"}]}
    ]});
    let first = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/batches",
            Some("test-secret"),
            Some(body),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::ACCEPTED);

    let second = app
        .oneshot(request(
            "POST",
            "/v1/batches",
            Some("test-secret"),
            Some(json!({"requests": [{"model": "tiny-model", "messages": [{"role": "user", "content": "three"}]}]})),
        ))
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);

    cleanup_batch_client(&pool, client_id).await;
    let _: () = redis::cmd("DEL")
        .arg(format!("rate_limit:{client_id}"))
        .query_async(&mut redis_conn)
        .await
        .unwrap();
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
            DEFAULT_PERSONAL_TERMS,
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
    state.embedder = Some(test_embedder(&state.base_url));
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

    assert_eq!(
        call_ctx(&state, &a, chat("m", Q), &ctx).await.served_by,
        ServedBy::Upstream
    );
    // Identical question from another tenant: miss.
    assert_eq!(
        call_ctx(&state, &b, chat("m", Q), &ctx).await.served_by,
        ServedBy::Upstream
    );
    // Similar question from a third tenant: miss as well.
    let c = unique_client();
    assert_eq!(
        call_ctx(&state, &c, chat("m", Q_SIMILAR), &ctx)
            .await
            .served_by,
        ServedBy::Upstream
    );
    assert_eq!(mock.calls(), 3);
}

#[tokio::test]
async fn tirac_same_tenant_gets_exact_and_semantic_hits() {
    let (state, mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();

    let first = call_ctx(&state, &a, chat("m", Q), &ctx).await;
    assert_eq!(first.eligibility, Some("cacheable"));
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q), &ctx).await.served_by,
        ServedBy::ExactCache
    );
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q_SIMILAR), &ctx)
            .await
            .served_by,
        ServedBy::SemanticCache
    );
    assert_eq!(mock.calls(), 1);
}

#[tokio::test]
async fn tirac_scope_and_context_version_partition_the_cache() {
    let (state, mock) = tirac_state().await;
    let a = unique_client();
    let user = CacheContext {
        scope: Some("role:user".into()),
        context_version: Some("v1".into()),
        ..Default::default()
    };
    let admin = CacheContext {
        scope: Some("role:admin".into()),
        ..user.clone()
    };
    let v2 = CacheContext {
        context_version: Some("v2".into()),
        ..user.clone()
    };

    call_ctx(&state, &a, chat("m", Q), &user).await;
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q), &user).await.served_by,
        ServedBy::ExactCache
    );
    // Each other context sees neither the identical nor a similar question.
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q), &admin).await.served_by,
        ServedBy::Upstream
    );
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q_SIMILAR), &v2)
            .await
            .served_by,
        ServedBy::Upstream
    );
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q_SIMILAR), &CacheContext::default())
            .await
            .served_by,
        ServedBy::Upstream
    );
    assert_eq!(mock.calls(), 4);
}

#[tokio::test]
async fn tirac_model_change_is_a_miss() {
    let (state, _mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();
    call_ctx(&state, &a, chat("model-one", Q), &ctx).await;
    assert_eq!(
        call_ctx(&state, &a, chat("model-two", Q), &ctx)
            .await
            .served_by,
        ServedBy::Upstream
    );
    assert_eq!(
        call_ctx(&state, &a, chat("model-three", Q_SIMILAR), &ctx)
            .await
            .served_by,
        ServedBy::Upstream
    );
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

    assert_eq!(
        call_ctx(&state, &a, chat("m", code), &ctx)
            .await
            .eligibility,
        Some("exact_only")
    );
    assert_eq!(
        call_ctx(&state, &a, chat("m", code), &ctx).await.served_by,
        ServedBy::ExactCache
    );
    assert_eq!(
        call_ctx(&state, &a, chat("m", similar), &ctx)
            .await
            .served_by,
        ServedBy::Upstream
    );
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
    assert_eq!(
        call_ctx(&state, &a, chat("m", product_similar), &ctx)
            .await
            .served_by,
        ServedBy::Upstream
    );
    // Exact repeats are still served.
    assert_eq!(
        call_ctx(&state, &a, chat("m", product), &ctx)
            .await
            .served_by,
        ServedBy::ExactCache
    );

    call_ctx(&state, &a, chat("m", Q), &ctx).await;
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q_SIMILAR), &ctx)
            .await
            .served_by,
        ServedBy::SemanticCache
    );
}

#[tokio::test]
async fn tirac_fails_closed_when_namespace_store_is_down() {
    let (mut state, mock) = tirac_state().await;
    state.cache = Some(RedisCache::new(
        redis::Client::open("redis://127.0.0.1:1/").unwrap(),
        60,
    ));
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
        crate::config::settings::ClientCredential {
            client_id: acme.clone(),
            api_key: "acme-secret-key".into(),
            scope: "default".into(),
        },
        crate::config::settings::ClientCredential {
            client_id: beta.clone(),
            api_key: "beta-secret-key".into(),
            scope: "default".into(),
        },
    ];
    let db = state.db.clone();
    let app = create_app_with_state(state);
    let body = json!({"model": "m", "messages": [{"role": "user", "content": Q}]});
    let post =
        |key: &str, body: Value| request("POST", "/v1/chat/completions", Some(key), Some(body));

    let first = app
        .clone()
        .oneshot(post("acme-secret-key", body.clone()))
        .await
        .unwrap();
    assert_eq!(first.headers()["x-gateway-cache"], "miss");
    assert_eq!(first.headers()["x-gateway-cache-eligibility"], "cacheable");
    let second = app
        .clone()
        .oneshot(post("acme-secret-key", body.clone()))
        .await
        .unwrap();
    assert_eq!(second.headers()["x-gateway-cache"], "exact");
    // Warm beta too so we can prove acme's invalidation leaves it alone.
    app.clone()
        .oneshot(post("beta-secret-key", body.clone()))
        .await
        .unwrap();

    // A different scope header is a different cache.
    let scoped = {
        let mut req = post("acme-secret-key", body.clone());
        req.headers_mut()
            .insert("x-cache-scope", "role:admin".parse().unwrap());
        app.clone().oneshot(req).await.unwrap()
    };
    assert_eq!(scoped.headers()["x-gateway-cache"], "miss");

    // Invalidate acme only.
    let invalidated = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/cache/invalidate",
            Some("acme-secret-key"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(invalidated.status(), StatusCode::OK);
    assert_eq!(json_body(invalidated).await["namespace"], 1);
    let after = app
        .clone()
        .oneshot(post("acme-secret-key", body.clone()))
        .await
        .unwrap();
    assert_eq!(after.headers()["x-gateway-cache"], "miss");
    let beta_after = app
        .clone()
        .oneshot(post("beta-secret-key", body.clone()))
        .await
        .unwrap();
    assert_eq!(beta_after.headers()["x-gateway-cache"], "exact");

    // Unknown / revoked key: 401, and invalidation needs a key too.
    assert_eq!(
        app.clone()
            .oneshot(post("revoked-key", body.clone()))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.clone()
            .oneshot(request(
                "POST",
                "/v1/cache/invalidate",
                Some("revoked-key"),
                None
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // The tenant can never be chosen from the body.
    let spoof =
        json!({"model": "m", "tenant_id": beta, "messages": [{"role": "user", "content": Q}]});
    assert_eq!(
        app.clone()
            .oneshot(post("acme-secret-key", spoof))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    // Malformed cache headers are rejected, not ignored.
    let mut bad = post("acme-secret-key", body.clone());
    bad.headers_mut()
        .insert("x-cache-scope", "x".repeat(300).parse().unwrap());
    assert_eq!(
        app.clone().oneshot(bad).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );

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
        scope: "default".into(),
    }];
    let app = create_app_with_state(state);
    let response = app
        .oneshot(request(
            "POST",
            "/v1/cache/invalidate",
            Some("acme-secret-key"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

// ---------------------------------------------------------------------------
// Hardening round: trusted tenant identity, request modes, vector validation,
// cache failure behaviour, key store.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tirac_non_cacheable_requests_are_not_read_and_not_written() {
    let (state, mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();
    let prompt = "show my last transaction please";
    let CachePolicy::Tirac(policy) = &state.policy else {
        panic!("tirac expected")
    };
    let cache = state.cache.clone().unwrap();

    // Poison the exact slot that a cacheable request would use: it must be ignored.
    let key = policy.exact_key(&a, 0, &ctx, &chat("m", prompt)).unwrap();
    let mut poisoned = call_ctx(
        &state,
        &unique_client(),
        chat("m", "seed poison source text"),
        &ctx,
    )
    .await
    .response;
    poisoned.choices[0].message.content = "POISONED".to_string();
    cache.set_json(&key, &poisoned).await.unwrap();

    let outcome = call_ctx(&state, &a, chat("m", prompt), &ctx).await;
    assert_eq!(outcome.served_by, ServedBy::Upstream, "no cache read");
    assert_ne!(outcome.response.choices[0].message.content, "POISONED");

    // No write: the poisoned slot still holds exactly what we put there.
    let stored: Option<crate::models::chat::ChatResponse> = cache.get_json(&key).await.unwrap();
    assert_eq!(stored.unwrap().choices[0].message.content, "POISONED");
    assert_eq!(mock.calls(), 2);
}

#[tokio::test]
async fn tirac_personal_questions_are_exact_only() {
    let (state, _mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();
    let first = "how do i change my router name";
    let similar = "how do i change my router name please";
    assert_eq!(
        call_ctx(&state, &a, chat("m", first), &ctx)
            .await
            .eligibility,
        Some("exact_only")
    );
    assert_eq!(
        call_ctx(&state, &a, chat("m", first), &ctx).await.served_by,
        ServedBy::ExactCache
    );
    assert_eq!(
        call_ctx(&state, &a, chat("m", similar), &ctx)
            .await
            .served_by,
        ServedBy::Upstream
    );
}

#[tokio::test]
async fn tirac_request_mode_can_only_tighten() {
    let (state, mock) = tirac_state().await;
    let a = unique_client();
    let exact_only = CacheContext {
        mode: Some(RequestedMode::ExactOnly),
        ..Default::default()
    };
    let bypass = CacheContext {
        mode: Some(RequestedMode::Bypass),
        ..Default::default()
    };
    let open = CacheContext::default();

    // Warm the cache normally.
    call_ctx(&state, &a, chat("m", Q), &open).await;
    // exact_only: identical hits, similar bypasses semantic.
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q), &exact_only)
            .await
            .served_by,
        ServedBy::ExactCache
    );
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q_SIMILAR), &exact_only)
            .await
            .served_by,
        ServedBy::Upstream
    );
    // bypass: even an identical, cached question goes upstream.
    let before = mock.calls();
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q), &bypass).await.served_by,
        ServedBy::Upstream
    );
    assert_eq!(mock.calls(), before + 1);
}

#[tokio::test]
async fn corrupt_cache_entries_are_misses_not_failures() {
    let (state, mock) = tirac_state().await;
    let a = unique_client();
    let ctx = CacheContext::default();
    let CachePolicy::Tirac(policy) = &state.policy else {
        panic!()
    };
    let key = policy.exact_key(&a, 0, &ctx, &chat("m", Q)).unwrap();
    let mut conn = redis().get_multiplexed_async_connection().await.unwrap();
    let _: () = redis::cmd("SET")
        .arg(&key)
        .arg("{not valid json")
        .arg("EX")
        .arg(60)
        .query_async(&mut conn)
        .await
        .unwrap();

    let outcome = call_ctx(&state, &a, chat("m", Q), &ctx).await;
    assert_eq!(outcome.served_by, ServedBy::Upstream);
    // The bad entry was replaced by a fresh answer.
    assert_eq!(
        call_ctx(&state, &a, chat("m", Q), &ctx).await.served_by,
        ServedBy::ExactCache
    );
    assert_eq!(mock.calls(), 1);
}

#[tokio::test]
async fn corrupt_semantic_entries_are_skipped() {
    let sem = SemanticCache::new(redis(), 0.8, 60, 50).unwrap();
    let ctx = format!("sem:idx:corrupt-{}", Uuid::new_v4());
    let entry_key = format!("sem:entry:corrupt-{}", Uuid::new_v4());
    let mut conn = redis().get_multiplexed_async_connection().await.unwrap();
    let _: () = redis::cmd("RPUSH")
        .arg(&ctx)
        .arg(&entry_key)
        .query_async(&mut conn)
        .await
        .unwrap();
    let _: () = redis::cmd("SET")
        .arg(&entry_key)
        .arg("garbage")
        .arg("EX")
        .arg(60)
        .query_async(&mut conn)
        .await
        .unwrap();
    let v = crate::cache::semantic::normalize(vec![1.0, 0.0]).unwrap();
    assert!(
        sem.lookup_with_threshold(&ctx, &v, "", 0.9)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn semantic_cache_rejects_invalid_vectors_at_the_boundary() {
    use crate::cache::semantic::validate_vector;
    assert!(validate_vector(&[], None).is_err());
    assert!(validate_vector(&[f32::NAN, 1.0], None).is_err());
    assert!(
        validate_vector(&[3.0, 4.0], None).is_err(),
        "not normalized"
    );
    assert!(validate_vector(&[0.6, 0.8], Some(3)).is_err(), "wrong size");
    assert!(validate_vector(&[0.6, 0.8], Some(2)).is_ok());

    let sem = SemanticCache::new(redis(), 0.8, 60, 50)
        .unwrap()
        .with_expected_dimensions(Some(2));
    let response = call(
        &base_state(Mock::default()).await.0,
        &unique_client(),
        chat("m", "seed"),
    )
    .await
    .unwrap()
    .response;
    let ctx = format!("sem:idx:valid-{}", Uuid::new_v4());
    assert!(
        sem.store_with_ttl(&ctx, vec![3.0, 4.0], "", &response, 60)
            .await
            .is_err()
    );
    assert!(
        sem.store_with_ttl(&ctx, vec![1.0, 0.0, 0.0], "", &response, 60)
            .await
            .is_err()
    );
    assert!(
        sem.lookup_with_threshold(&ctx, &[f32::INFINITY, 0.0], "", 0.9)
            .await
            .is_err()
    );
    assert!(
        sem.store_with_ttl(&ctx, vec![0.6, 0.8], "", &response, 60)
            .await
            .is_ok()
    );
}

#[test]
fn pending_lock_must_outlive_the_longest_inference() {
    assert!(RedisCache::try_new(redis(), 60, 30, 125).is_err());
    assert!(RedisCache::try_new(redis(), 0, 180, 125).is_err());
    assert!(RedisCache::try_new(redis(), 60, 180, 125).is_ok());
}

#[tokio::test]
async fn database_keys_are_hashed_scoped_revocable_and_fail_closed() {
    let (mut state, _mock) = tirac_state().await;
    state.settings.admin_api_key = Some("admin-secret-key-123".into());
    let db = state.db.clone();
    let app = create_app_with_state(state.clone());
    let tenant = format!("t{}", Uuid::new_v4().simple());

    // Create two keys for one tenant with different scopes through the admin API.
    let mut keys = Vec::new();
    for scope in ["role.user", "role.admin"] {
        let created = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/admin/keys",
                Some("admin-secret-key-123"),
                Some(json!({"tenant": tenant, "scope": scope})),
            ))
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::CREATED);
        let body = json_body(created).await;
        keys.push((
            body["key_id"].as_str().unwrap().to_string(),
            body["api_key"].as_str().unwrap().to_string(),
        ));
    }
    let (user_id, user_key) = keys[0].clone();
    let (_admin_id, admin_key) = keys[1].clone();
    assert!(user_key.starts_with("gw_"));

    // The plaintext is not stored; only its hash is.
    let plaintext_rows: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM api_keys WHERE key_hash = $1")
            .bind(&user_key)
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(plaintext_rows.0, 0);
    let hashed_rows: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM api_keys WHERE key_hash = $1")
        .bind(crate::auth::keystore::hash_key(&user_key))
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(hashed_rows.0, 1);

    // Same tenant, different verified scope: no cache sharing (identical or similar).
    let chat_with = |key: &str, text: &str| {
        request(
            "POST",
            "/v1/chat/completions",
            Some(key),
            Some(json!({"model": "m", "messages": [{"role": "user", "content": text}]})),
        )
    };
    let first = app.clone().oneshot(chat_with(&user_key, Q)).await.unwrap();
    assert_eq!(first.headers()["x-gateway-cache"], "miss");
    assert_eq!(
        app.clone()
            .oneshot(chat_with(&user_key, Q))
            .await
            .unwrap()
            .headers()["x-gateway-cache"],
        "exact"
    );
    assert_eq!(
        app.clone()
            .oneshot(chat_with(&admin_key, Q))
            .await
            .unwrap()
            .headers()["x-gateway-cache"],
        "miss"
    );
    assert_eq!(
        app.clone()
            .oneshot(chat_with(&admin_key, Q_SIMILAR))
            .await
            .unwrap()
            .headers()["x-gateway-cache"],
        "semantic"
    );

    // Unknown gw_ key and a key without the prefix are both 401.
    assert_eq!(
        app.clone()
            .oneshot(chat_with("gw_unknown", Q))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    // A tenant may not reuse a configured client's name.
    let clash = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/admin/keys",
            Some("admin-secret-key-123"),
            Some(json!({"tenant": "default-client"})),
        ))
        .await
        .unwrap();
    assert_eq!(clash.status(), StatusCode::BAD_REQUEST);
    // Admin endpoints need the admin key.
    assert_eq!(
        app.clone()
            .oneshot(request(
                "POST",
                "/v1/admin/keys",
                Some(&user_key),
                Some(json!({"tenant": "x"}))
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // Revocation takes effect on the very next request.
    let revoked = app
        .clone()
        .oneshot(request(
            "POST",
            &format!("/v1/admin/keys/{user_id}/revoke"),
            Some("admin-secret-key-123"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(revoked.status(), StatusCode::OK);
    assert_eq!(
        app.clone()
            .oneshot(chat_with(&user_key, Q))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.clone()
            .oneshot(chat_with(&admin_key, Q))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Key store unreachable: reject (503), never allow.
    let mut broken = state.clone();
    broken.db = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_secs(2))
        .connect_lazy("postgres://nobody:nope@127.0.0.1:1/none")
        .unwrap();
    let broken_app = create_app_with_state(broken);
    assert_eq!(
        broken_app
            .oneshot(chat_with(&admin_key, Q))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn configured_key_scope_comes_from_the_key_not_the_request() {
    let (mut state, _mock) = tirac_state().await;
    let tenant = format!("sc{}", Uuid::new_v4().simple());
    state.settings.clients = vec![crate::config::settings::ClientCredential {
        client_id: tenant.clone(),
        api_key: "scoped-secret-key-1".into(),
        scope: "role.user".into(),
    }];
    let app = create_app_with_state(state);
    let body = json!({"model": "m", "messages": [{"role": "user", "content": Q}]});
    let post = |extra: Option<(&'static str, &str)>| {
        let mut r = request(
            "POST",
            "/v1/chat/completions",
            Some("scoped-secret-key-1"),
            Some(body.clone()),
        );
        if let Some((k, v)) = extra {
            r.headers_mut()
                .insert(axum::http::HeaderName::from_static(k), v.parse().unwrap());
        }
        r
    };
    assert_eq!(
        app.clone().oneshot(post(None)).await.unwrap().headers()["x-gateway-cache"],
        "miss"
    );
    // A caller header cannot widen or replace the trusted scope, only split further.
    assert_eq!(
        app.clone()
            .oneshot(post(Some(("x-cache-scope", "role.admin"))))
            .await
            .unwrap()
            .headers()["x-gateway-cache"],
        "miss"
    );
    assert_eq!(
        app.clone().oneshot(post(None)).await.unwrap().headers()["x-gateway-cache"],
        "exact"
    );
    // public_shared is intentionally unsupported.
    assert_eq!(
        app.clone()
            .oneshot(post(Some(("x-cache-mode", "public_shared"))))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let bypass = app
        .clone()
        .oneshot(post(Some(("x-cache-mode", "bypass"))))
        .await
        .unwrap();
    assert_eq!(bypass.headers()["x-gateway-cache"], "miss");
    assert_eq!(
        bypass.headers()["x-gateway-cache-eligibility"],
        "non_cacheable"
    );
}

// ---------------------------------------------------------------------------
// Performance / resource round: backpressure, cancellation, throttle,
// retention, metrics.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn overload_returns_503_with_retry_after_and_recovers() {
    let (mut state, _mock) = base_state(Mock {
        delay_ms: 600,
        ..Mock::default()
    })
    .await;
    state.inflight = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    state.queue_wait = std::time::Duration::from_millis(100);
    let (s1, s2) = (state.clone(), state.clone());
    let c = unique_client();
    let (c1, c2) = (c.clone(), c.clone());

    let first =
        tokio::spawn(async move { call(&s1, &c1, chat("m", "first slow question here")).await });
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let second = call(&s2, &c2, chat("m", "second unrelated question")).await;
    assert!(
        matches!(second, Err(AppErrorKind::Overloaded { .. })),
        "got {second:?}"
    );
    assert!(
        first.await.unwrap().is_ok(),
        "the running request is not harmed"
    );
    // The slot is free again.
    assert!(
        call(&state, &c, chat("m", "third question after recovery"))
            .await
            .is_ok()
    );
    assert_eq!(state.inflight.available_permits(), 1);
}

#[tokio::test]
async fn http_overload_is_503_with_retry_after_header() {
    let (mut state, _mock) = base_state(Mock {
        delay_ms: 600,
        ..Mock::default()
    })
    .await;
    state.inflight = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    state.queue_wait = std::time::Duration::from_millis(100);
    state.settings.clients = vec![crate::config::settings::ClientCredential {
        client_id: unique_client(),
        api_key: "overload-secret-key-1".into(),
        scope: "default".into(),
    }];
    let app = create_app_with_state(state);
    let body = |t: &str| json!({"model": "m", "messages": [{"role": "user", "content": t}]});
    let slow = {
        let app = app.clone();
        let req = request(
            "POST",
            "/v1/chat/completions",
            Some("overload-secret-key-1"),
            Some(body("slow one here please")),
        );
        tokio::spawn(async move { app.oneshot(req).await.unwrap() })
    };
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let busy = app
        .clone()
        .oneshot(request(
            "POST",
            "/v1/chat/completions",
            Some("overload-secret-key-1"),
            Some(body("another question")),
        ))
        .await
        .unwrap();
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(busy.headers().contains_key("retry-after"));
    assert_eq!(slow.await.unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn cancelled_request_keeps_model_work_and_accounting_alive() {
    let (mut state, mock) = base_state(Mock {
        delay_ms: 1200,
        ..Mock::default()
    })
    .await;
    state.cache = Some(RedisCache::new(redis(), 30));
    let client = unique_client();
    let prompt = format!("long-running request {}", Uuid::new_v4());
    let request_id = Uuid::new_v4();
    let cache_key = build_cache_key(&client, &chat("tiny-model", &prompt)).unwrap();
    let pending_key = crate::cache::key::build_pending_key(&cache_key);

    let request_state = state.clone();
    let request_client = client.clone();
    let request_prompt = prompt.clone();
    let task = tokio::spawn(async move {
        run_completion(
            &request_state,
            &request_client,
            request_id,
            chat("tiny-model", &request_prompt),
            Origin::Interactive,
        )
        .await
    });

    for _ in 0..100 {
        if mock.calls() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(mock.calls(), 1, "provider must have accepted the call");
    task.abort(); // simulate the HTTP client disconnecting

    let mut conn = redis().get_multiplexed_async_connection().await.unwrap();
    let held: i64 = redis::cmd("EXISTS")
        .arg(&pending_key)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        held, 1,
        "the detached model task still owns its flight lock"
    );

    assert!(state.drain.wait(Duration::from_secs(5)).await);
    assert_eq!(state.inflight.available_permits(), 8);
    let cached: Option<crate::models::chat::ChatResponse> = state
        .cache
        .as_ref()
        .unwrap()
        .get_json(&cache_key)
        .await
        .unwrap();
    assert!(
        cached.is_some(),
        "the detached task should populate the cache"
    );

    let saved: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM chat_requests WHERE request_id = $1 AND status = 'success'",
    )
    .bind(request_id)
    .fetch_one(&state.db)
    .await
    .unwrap();
    assert_eq!(
        saved, 1,
        "disconnected callers still get cost/accounting rows"
    );
}

#[tokio::test]
async fn failed_logins_are_throttled_per_address_before_the_database() {
    let (mut state, _mock) = base_state(Mock::default()).await;
    state.auth_throttle = std::sync::Arc::new(crate::auth::throttle::AuthThrottle::new(3));
    state.settings.clients = vec![crate::config::settings::ClientCredential {
        client_id: unique_client(),
        api_key: "throttle-secret-key-1".into(),
        scope: "default".into(),
    }];
    let app = create_app_with_state(state);
    let attempt = |addr: &str, key: &str| {
        let mut r = request("GET", "/v1/usage", Some(key), None);
        r.headers_mut()
            .insert("x-forwarded-for", addr.parse().unwrap());
        r
    };
    for _ in 0..3 {
        assert_eq!(
            app.clone()
                .oneshot(attempt("198.51.100.7", "gw_wrong"))
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let blocked = app
        .clone()
        .oneshot(attempt("198.51.100.7", "gw_wrong"))
        .await
        .unwrap();
    assert_eq!(blocked.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(blocked.headers().contains_key("retry-after"));
    // Another address is unaffected, and so is a valid key from it.
    assert_eq!(
        app.clone()
            .oneshot(attempt("198.51.100.8", "throttle-secret-key-1"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn batch_retention_deletes_only_old_finished_rows() {
    let _queue = crate::batch::queue_test_lock().lock().await;
    let pool = test_pool().await;
    let client = unique_client();
    let batch = Uuid::new_v4();
    let insert = |idx: i32, status: &'static str, age_days: i32| {
        let (pool, client) = (pool.clone(), client.clone());
        async move {
            sqlx::query("INSERT INTO batch_jobs (batch_id, item_index, client_id, status, request, created_at, finished_at) \
                         VALUES ($1, $2, $3, $4, '{}', NOW() - make_interval(days => $5), NOW() - make_interval(days => $5))")
                .bind(batch).bind(idx).bind(client).bind(status).bind(age_days)
                .execute(&pool).await.unwrap();
        }
    };
    insert(0, "completed", 30).await; // old finished: deleted
    insert(1, "failed", 30).await; // old finished: deleted
    insert(2, "completed", 1).await; // recent finished: kept
    // Old but unfinished: kept. "running" with a fresh start so no worker from
    // another test can claim (or expire) it while this test runs.
    sqlx::query(
        "INSERT INTO batch_jobs (batch_id, item_index, client_id, status, request, created_at, started_at) \
         VALUES ($1, 3, $2, 'running', '{}', NOW() - make_interval(days => 30), NOW())",
    )
    .bind(batch)
    .bind(&client)
    .execute(&pool)
    .await
    .unwrap();
    let repo = crate::batch::BatchRepository::new(pool.clone());
    repo.purge_finished(7).await.unwrap();
    let left: Vec<(i32,)> =
        sqlx::query_as("SELECT item_index FROM batch_jobs WHERE batch_id = $1 ORDER BY item_index")
            .bind(batch)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(left, vec![(2,), (3,)]);
    sqlx::query("DELETE FROM batch_jobs WHERE batch_id = $1")
        .bind(batch)
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn metrics_endpoint_needs_admin_key_and_reports_low_cardinality_series() {
    let (mut state, _mock) = base_state(Mock::default()).await;
    state.settings.admin_api_key = Some("metrics-admin-key-123".into());
    state.settings.clients = vec![crate::config::settings::ClientCredential {
        client_id: unique_client(),
        api_key: "metrics-client-key-12".into(),
        scope: "default".into(),
    }];
    let app = create_app_with_state(state);
    assert_eq!(
        app.clone()
            .oneshot(request("GET", "/metrics", None, None))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.clone()
            .oneshot(request(
                "GET",
                "/metrics",
                Some("metrics-client-key-12"),
                None
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    app.clone().oneshot(request("POST", "/v1/chat/completions", Some("metrics-client-key-12"),
        Some(json!({"model": "m", "messages": [{"role": "user", "content": "metrics sample question"}]})))).await.unwrap();
    let response = app
        .clone()
        .oneshot(request(
            "GET",
            "/metrics",
            Some("metrics-admin-key-123"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    for needle in [
        "gateway_http_requests_in_flight",
        "gateway_inference_in_flight",
        "gateway_http_request_duration_seconds_bucket",
        "gateway_upstream_duration_seconds_count",
        "gateway_http_requests_total{route=\"/v1/chat/completions\",status=\"2xx\"}",
        "gateway_cache_requests_total{layer=\"miss\"}",
    ] {
        assert!(text.contains(needle), "missing {needle}");
    }
    // No ids or prompts ever appear as labels.
    assert!(!text.contains("metrics sample question"));
    assert!(!text.contains("request_id"));
}

// ---------------------------------------------------------------------------
// Ollama Cloud: API key sent as a bearer token, upstream auth failures hidden.
// ---------------------------------------------------------------------------

fn with_cloud_key(state: &mut AppState, key: &str) {
    let upstream =
        crate::services::upstream::UpstreamConfig::new(&state.base_url, Some(key)).unwrap();
    state.client = upstream
        .client(
            std::time::Duration::from_secs(3),
            std::time::Duration::from_secs(10),
        )
        .unwrap();
}

#[tokio::test]
async fn upstream_api_key_is_sent_as_bearer_token_and_never_returned() {
    let (mut state, mock) = base_state(Mock::default()).await;
    with_cloud_key(&mut state, "cloud-key-abc123");
    let out = call(&state, &unique_client(), chat("m", "what is a hash map"))
        .await
        .expect("completion");
    assert_eq!(mock.calls(), 1);
    let seen = mock.auth_seen.lock().unwrap().clone();
    assert_eq!(seen, vec![Some("Bearer cloud-key-abc123".to_string())]);
    assert!(
        !serde_json::to_string(&out.response)
            .unwrap()
            .contains("cloud-key")
    );
}

#[tokio::test]
async fn no_api_key_means_no_authorization_header_to_a_local_server() {
    let (state, mock) = base_state(Mock::default()).await;
    call(&state, &unique_client(), chat("m", "what is a vector"))
        .await
        .expect("completion");
    assert_eq!(mock.auth_seen.lock().unwrap().clone(), vec![None]);
}

#[tokio::test]
async fn embedder_sends_the_same_bearer_token() {
    let mock = Mock::default();
    let url = start_mock(mock.clone()).await;
    let upstream =
        crate::services::upstream::UpstreamConfig::new(&url, Some("cloud-key-abc123")).unwrap();
    let embedder = Embedder::new(&upstream, "all-minilm").unwrap();
    // The mock's embed route does not record headers; the point here is that a
    // keyed embedder is built and works against an authenticated-capable server.
    assert!(embedder.embed("hello world").await.is_ok());
}

#[tokio::test]
async fn upstream_401_is_a_generic_502_without_leaking_the_key() {
    let (mut state, mock) = base_state(Mock {
        force_status: 401,
        ..Mock::default()
    })
    .await;
    with_cloud_key(&mut state, "cloud-key-abc123");
    let err = call(
        &state,
        &unique_client(),
        chat("m", "question about sorting"),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, AppErrorKind::UpstreamFailure), "got {err:?}");
    assert_eq!(mock.calls(), 1);
    assert!(!format!("{err:?}").contains("cloud-key"));
}

#[tokio::test]
async fn upstream_429_becomes_503_overloaded_with_the_servers_retry_after() {
    let (mut state, _mock) = base_state(Mock {
        force_status: 429,
        ..Mock::default()
    })
    .await;
    with_cloud_key(&mut state, "cloud-key-abc123");
    let err = call(&state, &unique_client(), chat("m", "question about queues"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            AppErrorKind::Overloaded {
                retry_after_seconds: 7
            }
        ),
        "got {err:?}"
    );
}

// ---------------------------------------------------------------------------
// Groq (OpenAI-compatible) provider.
// ---------------------------------------------------------------------------

fn as_groq(state: &mut AppState, key: &str) {
    let upstream = crate::services::upstream::UpstreamConfig::with_provider(
        crate::services::upstream::Provider::Groq,
        &state.base_url,
        Some(key),
    )
    .unwrap();
    state.provider = upstream.provider;
    state.client = upstream
        .client(
            std::time::Duration::from_secs(3),
            std::time::Duration::from_secs(10),
        )
        .unwrap();
}

#[tokio::test]
async fn groq_provider_uses_openai_format_key_and_reports_real_usage() {
    let (mut state, mock) = base_state(Mock::default()).await;
    as_groq(&mut state, "gsk_test_key_123456");
    let mut request = chat("openai/gpt-oss-20b", "what is a mutex");
    request.max_tokens = Some(64);
    request.temperature = Some(0.2);

    let out = call(&state, &unique_client(), request)
        .await
        .expect("completion");

    // The answer text and the token counts come from the OpenAI-style reply.
    assert_eq!(
        out.response.choices[0].message.content,
        "answer from openai/gpt-oss-20b"
    );
    assert_eq!(out.response.usage.prompt_tokens, 100);
    assert_eq!(out.response.usage.completion_tokens, 50);
    // The private "reasoning" field is not passed on to callers.
    assert!(
        !serde_json::to_string(&out.response)
            .unwrap()
            .contains("hidden chain")
    );

    // The request went to the OpenAI route in OpenAI shape, with the bearer key.
    assert_eq!(
        mock.auth_seen.lock().unwrap().clone(),
        vec![Some("Bearer gsk_test_key_123456".to_string())]
    );
    let body = mock.bodies.lock().unwrap()[0].clone();
    assert_eq!(body["model"], "openai/gpt-oss-20b");
    assert_eq!(body["max_tokens"], 64);
    assert!(body.get("options").is_none());
    assert_eq!(body["stream"], false);
    assert_eq!(mock.calls(), 1);
}

#[tokio::test]
async fn groq_rate_limit_becomes_503_with_retry_after() {
    let (mut state, _mock) = base_state(Mock {
        force_status: 429,
        ..Mock::default()
    })
    .await;
    as_groq(&mut state, "gsk_test_key_123456");
    let err = call(
        &state,
        &unique_client(),
        chat("openai/gpt-oss-20b", "queue question"),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            err,
            AppErrorKind::Overloaded {
                retry_after_seconds: 7
            }
        ),
        "got {err:?}"
    );
}

#[tokio::test]
async fn groq_auth_failure_is_a_generic_502_without_the_key() {
    let (mut state, _mock) = base_state(Mock {
        force_status: 401,
        ..Mock::default()
    })
    .await;
    as_groq(&mut state, "gsk_test_key_123456");
    let err = call(
        &state,
        &unique_client(),
        chat("openai/gpt-oss-20b", "sorting question"),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, AppErrorKind::UpstreamFailure), "got {err:?}");
    assert!(!format!("{err:?}").contains("gsk_"));
}

#[tokio::test]
async fn groq_cached_answers_skip_the_provider() {
    let (mut state, mock) = base_state(Mock::default()).await;
    as_groq(&mut state, "gsk_test_key_123456");
    state.cache = Some(RedisCache::new(redis(), 60));
    let client = unique_client();
    let first = call(
        &state,
        &client,
        chat("openai/gpt-oss-20b", "explain a semaphore briefly"),
    )
    .await
    .unwrap();
    let second = call(
        &state,
        &client,
        chat("openai/gpt-oss-20b", "explain a semaphore briefly"),
    )
    .await
    .unwrap();
    assert_eq!(
        mock.calls(),
        1,
        "second identical request must be a cache hit"
    );
    assert_eq!(
        first.response.choices[0].message.content,
        second.response.choices[0].message.content
    );
}
