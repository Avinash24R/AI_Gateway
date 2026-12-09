//! Semantic cache: reuse an answer when a *similar* question was answered
//! before, not only an identical one.
//!
//! Safety rules that keep wrong answers out:
//! * entries are grouped by a context hash (client, resolved model, sampling
//!   parameters and every message except the final user turn), so a hit is
//!   only possible inside the same system prompt / conversation history;
//! * only the final user message is compared, using cosine similarity over
//!   embeddings with a strict default threshold (0.92);
//! * each group is bounded (`max_entries`) and expires after `ttl_seconds`.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::conn::RedisConn;
use crate::models::chat::{ChatCompletionRequest, ChatResponse, ChatRole};

const MIN_QUERY_CHARS: usize = 8;

#[derive(Clone)]
pub struct SemanticCache {
    client: RedisConn,
    ttl_seconds: u64,
    max_entries: usize,
    threshold: f32,
    expected_dimensions: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Entry {
    embedding: Vec<f32>,
    /// Identifiers (anything containing a digit) from the original question.
    /// Embeddings barely notice "ticket 1234" vs "ticket 5678", so a hit also
    /// requires these to match exactly.
    #[serde(default)]
    guard: String,
    response: ChatResponse,
}

#[derive(Debug, Clone)]
pub struct SemanticHit {
    pub response: ChatResponse,
    pub similarity: f32,
}

/// Scales a vector to unit length. Returns `None` for zero or non-finite input.
pub fn normalize(mut vector: Vec<f32>) -> Option<Vec<f32>> {
    if vector.is_empty() || vector.iter().any(|value| !value.is_finite()) {
        return None;
    }
    let norm = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
    if norm <= f32::EPSILON {
        return None;
    }
    vector.iter_mut().for_each(|value| *value /= norm);
    Some(vector)
}

/// Dot product; equals cosine similarity when both vectors are normalized.
pub fn similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() {
        return 0.0;
    }
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

/// The text that is embedded and compared: the last message, if it is a
/// user turn that is long enough to be meaningful.
pub fn query_text(request: &ChatCompletionRequest) -> Option<&str> {
    let last = request.messages.last()?;
    (last.role == ChatRole::User && last.content.trim().chars().count() >= MIN_QUERY_CHARS)
        .then_some(last.content.trim())
}

/// Sorted, de-duplicated tokens that contain a digit (order numbers, ids,
/// dates, amounts). Two questions may share a cached answer only if these agree.
pub fn guard_tokens(text: &str) -> String {
    let mut tokens: Vec<String> = text
        .split(|c: char| !(c.is_alphanumeric() || c == '-' || c == '_' || c == '.' || c == '@'))
        .map(|token| token.trim_matches(|c: char| c == '.' || c == '-' || c == '_'))
        .filter(|token| token.chars().any(|c| c.is_ascii_digit()))
        .map(str::to_lowercase)
        .collect();
    tokens.sort();
    tokens.dedup();
    tokens.join("|")
}

/// Hash of everything that must match exactly for two requests to share
/// semantic entries. `None` when the request is not eligible.
/// Legacy (`CACHE_POLICY=basic`) group key. Only the basic arm of the cache
/// planner calls this; TIRAC uses `TiracPolicy::semantic_context`, which is
/// keyed, namespaced and scoped. Do not call this in TIRAC mode.
pub(crate) fn context_key(client_id: &str, request: &ChatCompletionRequest) -> Option<String> {
    query_text(request)?;

    let history = &request.messages[..request.messages.len() - 1];
    let payload = serde_json::to_vec(&(
        client_id,
        &request.model,
        request.max_tokens,
        request.temperature,
        history,
    ))
    .ok()?;

    Some(format!("sem:idx:{:x}", Sha256::digest(payload)))
}

/// Cache-boundary check: non-empty, finite, unit length, expected size.
pub fn validate_vector(
    vector: &[f32],
    expected_dimensions: Option<usize>,
) -> Result<(), &'static str> {
    if vector.is_empty() {
        return Err("embedding is empty");
    }
    if let Some(expected) = expected_dimensions {
        if vector.len() != expected {
            return Err("embedding has the wrong number of dimensions");
        }
    }
    if vector.iter().any(|v| !v.is_finite()) {
        return Err("embedding contains non-finite values");
    }
    let norm = vector.iter().map(|v| v * v).sum::<f32>().sqrt();
    if (norm - 1.0).abs() > 1e-3 {
        return Err("embedding is not normalized");
    }
    Ok(())
}

fn invalid_vector(reason: &'static str) -> redis::RedisError {
    redis::RedisError::from((
        redis::ErrorKind::TypeError,
        "invalid embedding",
        reason.to_string(),
    ))
}

fn best_match(
    query: &[f32],
    guard: &str,
    entries: Vec<Entry>,
    threshold: f32,
) -> Option<SemanticHit> {
    entries
        .into_iter()
        .filter(|entry| entry.guard == guard && entry.embedding.len() == query.len())
        .map(|entry| (similarity(query, &entry.embedding), entry))
        .filter(|(score, _)| *score >= threshold)
        .max_by(|a, b| a.0.total_cmp(&b.0))
        .map(|(score, entry)| SemanticHit {
            response: entry.response,
            similarity: score,
        })
}

impl SemanticCache {
    pub fn new(
        client: redis::Client,
        threshold: f32,
        ttl_seconds: u64,
        max_entries: usize,
    ) -> Result<Self, String> {
        if !(0.5..=1.0).contains(&threshold) {
            return Err("SEMANTIC_CACHE_THRESHOLD must be between 0.5 and 1.0".to_string());
        }
        if ttl_seconds == 0 || max_entries == 0 {
            return Err(
                "SEMANTIC_CACHE_TTL_SECONDS and SEMANTIC_CACHE_MAX_ENTRIES must be greater than zero"
                    .to_string(),
            );
        }
        Ok(Self {
            client: RedisConn::new(client),
            ttl_seconds,
            max_entries,
            threshold,
            expected_dimensions: None,
        })
    }

    pub fn ttl_seconds(&self) -> u64 {
        self.ttl_seconds
    }

    /// Pins the embedding size (`EMBEDDING_DIMENSIONS`). Vectors of any other
    /// size are rejected at the cache boundary.
    pub fn with_expected_dimensions(mut self, dimensions: Option<usize>) -> Self {
        self.expected_dimensions = dimensions;
        self
    }

    /// `embedding` must already be normalized (see [`normalize`]).
    #[cfg(test)]
    pub async fn lookup(
        &self,
        context: &str,
        embedding: &[f32],
        guard: &str,
    ) -> redis::RedisResult<Option<SemanticHit>> {
        self.lookup_with_threshold(context, embedding, guard, self.threshold)
            .await
    }

    /// Like [`lookup`](Self::lookup) with a caller-chosen threshold, never
    /// lower than the configured one (a stricter category can only tighten it).
    pub async fn lookup_with_threshold(
        &self,
        context: &str,
        embedding: &[f32],
        guard: &str,
        threshold: f32,
    ) -> redis::RedisResult<Option<SemanticHit>> {
        validate_vector(embedding, self.expected_dimensions).map_err(invalid_vector)?;
        let threshold = threshold.max(self.threshold);
        let mut conn = self.client.get().await?;
        let keys: Vec<String> = redis::cmd("LRANGE")
            .arg(context)
            .arg(0)
            .arg(-1)
            .query_async(&mut conn)
            .await?;

        if keys.is_empty() {
            return Ok(None);
        }

        let raws: Vec<Option<String>> =
            redis::cmd("MGET").arg(&keys).query_async(&mut conn).await?;

        // Expired or corrupt entries are skipped instead of failing the lookup.
        let entries = raws
            .into_iter()
            .flatten()
            .filter_map(|raw| serde_json::from_str::<Entry>(&raw).ok())
            .collect();

        Ok(best_match(embedding, guard, entries, threshold))
    }

    #[cfg(test)]
    pub async fn store(
        &self,
        context: &str,
        embedding: Vec<f32>,
        guard: &str,
        response: &ChatResponse,
    ) -> redis::RedisResult<()> {
        self.store_with_ttl(context, embedding, guard, response, self.ttl_seconds)
            .await
    }

    pub async fn store_with_ttl(
        &self,
        context: &str,
        embedding: Vec<f32>,
        guard: &str,
        response: &ChatResponse,
        ttl_seconds: u64,
    ) -> redis::RedisResult<()> {
        validate_vector(&embedding, self.expected_dimensions).map_err(invalid_vector)?;
        let payload = serde_json::to_string(&Entry {
            embedding,
            guard: guard.to_string(),
            response: response.clone(),
        })
        .map_err(|error| {
            redis::RedisError::from((
                redis::ErrorKind::TypeError,
                "semantic entry could not be serialized",
                error.to_string(),
            ))
        })?;

        let entry_key = format!("sem:e:{}", uuid::Uuid::new_v4());
        let mut conn = self.client.get().await?;

        let _: () = redis::pipe()
            .atomic()
            .cmd("SET")
            .arg(&entry_key)
            .arg(payload)
            .arg("EX")
            .arg(ttl_seconds)
            .ignore()
            .cmd("LPUSH")
            .arg(context)
            .arg(&entry_key)
            .ignore()
            .cmd("LTRIM")
            .arg(context)
            .arg(0)
            .arg(self.max_entries as i64 - 1)
            .ignore()
            .cmd("EXPIRE")
            .arg(context)
            .arg(ttl_seconds)
            .ignore()
            .query_async(&mut conn)
            .await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::chat::{ChatChoice, ChatMessageRequest, ChatMessageResponse, Usage};

    fn request(content: &str) -> ChatCompletionRequest {
        ChatCompletionRequest {
            model: "small".to_string(),
            messages: vec![
                ChatMessageRequest {
                    role: ChatRole::System,
                    content: "You are a support agent".to_string(),
                },
                ChatMessageRequest {
                    role: ChatRole::User,
                    content: content.to_string(),
                },
            ],
            stream: false,
            max_tokens: Some(128),
            temperature: Some(0.2),
        }
    }

    fn response(text: &str) -> ChatResponse {
        ChatResponse {
            id: "chat.completion-test".to_string(),
            object: "chat.completion".to_string(),
            created: 1,
            model: "small".to_string(),
            choices: vec![ChatChoice {
                index: 0,
                message: ChatMessageResponse {
                    role: "assistant".to_string(),
                    content: text.to_string(),
                },
                finish_reason: "stop".to_string(),
            }],
            usage: Usage {
                prompt_tokens: 5,
                completion_tokens: 5,
                total_tokens: 10,
            },
        }
    }

    #[test]
    fn normalize_produces_unit_vector_and_rejects_bad_input() {
        let unit = normalize(vec![3.0, 4.0]).unwrap();
        assert!((similarity(&unit, &unit) - 1.0).abs() < 1e-6);
        assert!(normalize(vec![0.0, 0.0]).is_none());
        assert!(normalize(vec![]).is_none());
        assert!(normalize(vec![f32::NAN, 1.0]).is_none());
    }

    #[test]
    fn similarity_is_zero_for_mismatched_lengths() {
        assert_eq!(similarity(&[1.0, 0.0], &[1.0]), 0.0);
    }

    #[test]
    fn orthogonal_vectors_are_not_similar() {
        let a = normalize(vec![1.0, 0.0]).unwrap();
        let b = normalize(vec![0.0, 1.0]).unwrap();
        assert!(similarity(&a, &b).abs() < 1e-6);
    }

    #[test]
    fn best_match_respects_threshold_and_picks_closest() {
        let query = normalize(vec![1.0, 0.0]).unwrap();
        let near = Entry {
            embedding: normalize(vec![1.0, 0.1]).unwrap(),
            guard: String::new(),
            response: response("near"),
        };
        let nearer = Entry {
            embedding: normalize(vec![1.0, 0.01]).unwrap(),
            guard: String::new(),
            response: response("nearer"),
        };
        let far = Entry {
            embedding: normalize(vec![0.0, 1.0]).unwrap(),
            guard: String::new(),
            response: response("far"),
        };

        let hit = best_match(&query, "", vec![near.clone(), far.clone(), nearer], 0.9).unwrap();
        assert_eq!(hit.response.choices[0].message.content, "nearer");

        assert!(best_match(&query, "", vec![far], 0.9).is_none());
        assert!(best_match(&query, "", vec![near], 0.9999).is_none());
    }

    #[test]
    fn guard_captures_identifiers_but_ignores_plain_words() {
        assert_eq!(guard_tokens("What is the status of ticket 1234?"), "1234");
        assert_eq!(
            guard_tokens("Ticket 77 and order AB-12 for bob@x.com on 2026-12-01"),
            "2026-12-01|77|ab-12"
        );
        assert_eq!(guard_tokens("where is my order"), "");
        assert_eq!(guard_tokens("order 1234 / ORDER 1234"), "1234");
        assert_ne!(guard_tokens("ticket 1234"), guard_tokens("ticket 5678"));
    }

    #[test]
    fn best_match_requires_matching_identifiers() {
        let query = normalize(vec![1.0, 0.0]).unwrap();
        let entry = Entry {
            embedding: query.clone(),
            guard: "1234".to_string(),
            response: response("ticket 1234 answer"),
        };
        assert!(best_match(&query, "5678", vec![entry.clone()], 0.9).is_none());
        assert!(best_match(&query, "", vec![entry.clone()], 0.9).is_none());
        assert!(best_match(&query, "1234", vec![entry], 0.9).is_some());
    }

    #[test]
    fn short_or_non_user_queries_are_not_eligible() {
        assert!(context_key("c", &request("hi")).is_none());

        let mut assistant_last = request("a long enough question here");
        assistant_last.messages[1].role = ChatRole::Assistant;
        assert!(context_key("c", &assistant_last).is_none());
    }

    #[test]
    fn context_ignores_final_question_but_not_history_or_parameters() {
        let base = context_key("c", &request("Where is my order today?")).unwrap();
        assert_eq!(
            base,
            context_key("c", &request("Where can I track my order?")).unwrap()
        );

        let mut other_system = request("Where is my order today?");
        other_system.messages[0].content = "You are a pirate".to_string();
        assert_ne!(base, context_key("c", &other_system).unwrap());

        let mut other_temp = request("Where is my order today?");
        other_temp.temperature = Some(1.0);
        assert_ne!(base, context_key("c", &other_temp).unwrap());

        assert_ne!(
            base,
            context_key("other-client", &request("Where is my order today?")).unwrap()
        );
    }

    fn cache(threshold: f32, max_entries: usize) -> SemanticCache {
        SemanticCache::new(
            redis::Client::open(crate::config::test_redis_url()).unwrap(),
            threshold,
            60,
            max_entries,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn stored_entry_is_found_by_similar_embedding_only() {
        let ctx = format!("sem:idx:test-{}", uuid::Uuid::new_v4());
        let cache = cache(0.9, 10);

        cache
            .store(
                &ctx,
                normalize(vec![1.0, 0.0, 0.0]).unwrap(),
                "",
                &response("answer"),
            )
            .await
            .unwrap();

        let similar = normalize(vec![1.0, 0.05, 0.0]).unwrap();
        let hit = cache
            .lookup(&ctx, &similar, "")
            .await
            .unwrap()
            .expect("should hit");
        assert_eq!(hit.response.choices[0].message.content, "answer");
        assert!(hit.similarity > 0.9);

        let different = normalize(vec![0.0, 1.0, 0.0]).unwrap();
        assert!(cache.lookup(&ctx, &different, "").await.unwrap().is_none());

        let other_ctx = format!("sem:idx:test-{}", uuid::Uuid::new_v4());
        assert!(
            cache
                .lookup(&other_ctx, &similar, "")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn group_size_is_bounded() {
        let ctx = format!("sem:idx:test-{}", uuid::Uuid::new_v4());
        let cache = cache(0.9, 3);

        for i in 0..6 {
            cache
                .store(
                    &ctx,
                    normalize(vec![1.0, i as f32]).unwrap(),
                    "",
                    &response("x"),
                )
                .await
                .unwrap();
        }

        let client = redis::Client::open(crate::config::test_redis_url()).unwrap();
        let mut conn = client.get_multiplexed_async_connection().await.unwrap();
        let len: usize = redis::cmd("LLEN")
            .arg(&ctx)
            .query_async(&mut conn)
            .await
            .unwrap();
        assert_eq!(len, 3);
    }

    #[test]
    fn rejects_invalid_configuration() {
        let client = redis::Client::open(crate::config::test_redis_url()).unwrap();
        assert!(SemanticCache::new(client.clone(), 0.2, 60, 10).is_err());
        assert!(SemanticCache::new(client.clone(), 0.9, 0, 10).is_err());
        assert!(SemanticCache::new(client, 0.9, 60, 0).is_err());
    }
}
