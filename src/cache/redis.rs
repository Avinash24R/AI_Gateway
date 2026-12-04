use std::time::Duration;

use serde::{Serialize, de::DeserializeOwned};
use tokio::time::sleep;

use super::key::build_pending_key;

#[derive(Clone)]
pub struct RedisCache {
    client: redis::Client,
    ttl_seconds: u64,
    pending_lock_ttl_seconds: u64,
}

impl RedisCache {
    pub fn new(client: redis::Client, ttl_seconds: u64) -> Self {
        Self::new_with_pending_ttl(client, ttl_seconds, 180)
    }

    pub fn new_with_pending_ttl(
        client: redis::Client,
        ttl_seconds: u64,
        pending_lock_ttl_seconds: u64,
    ) -> Self {
        // Configuration is validated by `try_new` (used at startup); this
        // constructor never panics and clamps to a usable minimum instead.
        Self {
            client,
            ttl_seconds: ttl_seconds.max(1),
            pending_lock_ttl_seconds: pending_lock_ttl_seconds.max(1),
        }
    }

    /// Validating constructor used when reading configuration.
    pub fn try_new(
        client: redis::Client,
        ttl_seconds: u64,
        pending_lock_ttl_seconds: u64,
        min_pending_lock_ttl_seconds: u64,
    ) -> Result<Self, String> {
        if ttl_seconds == 0 {
            return Err("CACHE_TTL_SECONDS must be greater than zero".to_string());
        }
        if pending_lock_ttl_seconds < min_pending_lock_ttl_seconds {
            return Err(format!(
                "PENDING_LOCK_TTL_SECONDS ({pending_lock_ttl_seconds}) must be at least \
                 {min_pending_lock_ttl_seconds}: the lock has to outlive the longest inference \
                 (upstream deadline, plus one escalation), otherwise a second identical request \
                 can start a duplicate, paid inference"
            ));
        }
        Ok(Self::new_with_pending_ttl(client, ttl_seconds, pending_lock_ttl_seconds))
    }

    pub async fn get_json<T>(&self, key: &str) -> redis::RedisResult<Option<T>>
    where
        T: DeserializeOwned,
    {
        let mut conn = self.client.get_multiplexed_async_connection().await?;
        let raw: Option<String> = redis::cmd("GET")
            .arg(key)
            .query_async(&mut conn)
            .await?;

        match raw {
            Some(value) => match serde_json::from_str(&value) {
                Ok(parsed) => Ok(Some(parsed)),
                Err(error) => {
                    // A corrupt entry is a miss, never an application error.
                    // Remove it so it is rewritten with a fresh answer.
                    eprintln!("corrupt cache entry for key={key} ignored: {error}");
                    let _: redis::RedisResult<usize> =
                        redis::cmd("DEL").arg(key).query_async(&mut conn).await;
                    Ok(None)
                }
            },
            None => Ok(None),
        }
    }

    pub async fn set_json<T>(&self, key: &str, value: &T) -> redis::RedisResult<()>
    where
        T: Serialize,
    {
        self.set_json_ttl(key, value, self.ttl_seconds).await
    }

    /// Reads a per-tenant namespace counter (0 when never invalidated).
    pub async fn counter(&self, key: &str) -> redis::RedisResult<u64> {
        let mut conn = self.client.get_multiplexed_async_connection().await?;
        let value: Option<u64> = redis::cmd("GET").arg(key).query_async(&mut conn).await?;
        Ok(value.unwrap_or(0))
    }

    /// Atomically increments a counter and returns the new value.
    pub async fn increment(&self, key: &str) -> redis::RedisResult<u64> {
        let mut conn = self.client.get_multiplexed_async_connection().await?;
        redis::cmd("INCR").arg(key).query_async(&mut conn).await
    }

    pub async fn set_json_ttl<T>(&self, key: &str, value: &T, ttl_seconds: u64) -> redis::RedisResult<()>
    where
        T: Serialize,
    {
        let payload = serde_json::to_string(value).map_err(|error| {
            redis::RedisError::from((
                redis::ErrorKind::TypeError,
                "cache value could not be serialized",
                error.to_string(),
            ))
        })?;

        let mut conn = self.client.get_multiplexed_async_connection().await?;
        let _: () = redis::cmd("SET")
            .arg(key)
            .arg(payload)
            .arg("EX")
            .arg(ttl_seconds)
            .query_async(&mut conn)
            .await?;

        Ok(())
    }

    pub async fn delete(&self, key: &str) -> redis::RedisResult<()> {
        let mut conn = self.client.get_multiplexed_async_connection().await?;
        let _: usize = redis::cmd("DEL")
            .arg(key)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Acquires a distributed lock and returns a unique ownership token.
    pub async fn acquire_pending(&self, cache_key: &str) -> redis::RedisResult<Option<String>> {
        let pending_key = build_pending_key(cache_key);
        let ownership_token = uuid::Uuid::new_v4().to_string();
        let mut conn = self.client.get_multiplexed_async_connection().await?;

        let acquired: Option<String> = redis::cmd("SET")
            .arg(&pending_key)
            .arg(&ownership_token)
            .arg("NX")
            .arg("EX")
            .arg(self.pending_lock_ttl_seconds)
            .query_async(&mut conn)
            .await?;

        Ok(acquired.map(|_| ownership_token))
    }

    /// Releases the lock only when the stored ownership token matches.
    pub async fn release_pending(
        &self,
        cache_key: &str,
        ownership_token: &str,
    ) -> redis::RedisResult<bool> {
        let pending_key = build_pending_key(cache_key);
        let mut conn = self.client.get_multiplexed_async_connection().await?;

        let script = redis::Script::new(
            r#"
            if redis.call("GET", KEYS[1]) == ARGV[1] then
                return redis.call("DEL", KEYS[1])
            end
            return 0
            "#,
        );

        let released: i32 = script
            .key(pending_key)
            .arg(ownership_token)
            .invoke_async(&mut conn)
            .await?;

        Ok(released == 1)
    }

    pub async fn wait_for_json<T>(
        &self,
        cache_key: &str,
        timeout: Duration,
    ) -> redis::RedisResult<Option<T>>
    where
        T: DeserializeOwned,
    {
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            if let Some(value) = self.get_json::<T>(cache_key).await? {
                return Ok(Some(value));
            }

            if tokio::time::Instant::now() >= deadline {
                return Ok(None);
            }

            sleep(Duration::from_millis(50)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn redis_cache() -> RedisCache {
        let client = redis::Client::open("redis://127.0.0.1:6379/0")
            .expect("invalid Redis URL");
        RedisCache::new(client, 2)
    }

    #[tokio::test]
    async fn cache_miss_then_hit_returns_json() {
        let cache = redis_cache();
        let key = "cache:test-hit-miss";
        let mut conn = cache
            .client
            .get_multiplexed_async_connection()
            .await
            .expect("Redis must be running for cache integration tests");

        let _: () = redis::cmd("DEL")
            .arg(key)
            .query_async(&mut conn)
            .await
            .unwrap();

        let miss: Option<serde_json::Value> = cache.get_json(key).await.unwrap();
        assert!(miss.is_none());

        cache
            .set_json(key, &serde_json::json!({"answer":"cached"}))
            .await
            .unwrap();

        let hit: Option<serde_json::Value> = cache.get_json(key).await.unwrap();
        assert_eq!(hit, Some(serde_json::json!({"answer":"cached"})));
    }

    #[tokio::test]
    async fn pending_lock_is_owned_by_only_one_request() {
        let cache = redis_cache();
        let cache_key = "cache:test-pending-lock";

        cache.delete(&build_pending_key(cache_key)).await.unwrap();
        let token1 = cache.acquire_pending(cache_key).await.unwrap();
        assert!(token1.is_some());
        let token2 = cache.acquire_pending(cache_key).await.unwrap();
        assert!(token2.is_none());

        assert!(cache.release_pending(cache_key, token1.as_ref().unwrap()).await.unwrap());
        let token3 = cache.acquire_pending(cache_key).await.unwrap();
        assert!(token3.is_some());
    }

    #[tokio::test]
    async fn ttl_expiration_removes_cache_key() {
        let cache = redis_cache();
        let key = "cache:test-ttl-expiration";

        cache
            .set_json(key, &serde_json::json!({"answer":"expires"}))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(2200)).await;

        let expired: Option<serde_json::Value> = cache.get_json(key).await.unwrap();
        assert!(expired.is_none());
    }

    #[tokio::test]
    async fn one_request_cannot_release_another_request_lock() {
        let cache = redis_cache();
        let cache_key = "cache:test-lock-ownership";

        cache.delete(&build_pending_key(cache_key)).await.unwrap();
        let owner = cache.acquire_pending(cache_key).await.unwrap().unwrap();

        let wrong_owner = uuid::Uuid::new_v4().to_string();
        assert!(!cache.release_pending(cache_key, &wrong_owner).await.unwrap());
        assert!(cache.acquire_pending(cache_key).await.unwrap().is_none());

        assert!(cache.release_pending(cache_key, &owner).await.unwrap());
    }

    #[tokio::test]
    async fn concurrent_identical_requests_have_one_lock_owner() {
        let cache = redis_cache();
        let cache_key = "cache:test-concurrent-identical";

        cache.delete(&build_pending_key(cache_key)).await.unwrap();

        let first_owner = cache.acquire_pending(cache_key).await.unwrap();
        let second_owner = cache.acquire_pending(cache_key).await.unwrap();

        assert!(first_owner.is_some());
        assert!(second_owner.is_none());

        cache
            .set_json(cache_key, &serde_json::json!({"answer":"shared"}))
            .await
            .unwrap();

        let shared: Option<serde_json::Value> = cache
            .wait_for_json(cache_key, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(shared, Some(serde_json::json!({"answer":"shared"})));

        cache
            .release_pending(cache_key, first_owner.as_deref().unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn redis_unavailable_follows_fallback_policy() {
        let client = redis::Client::open("redis://127.0.0.1:6399/0")
            .expect("invalid Redis URL");
        let cache = RedisCache::new(client, 2);

        let result: redis::RedisResult<Option<serde_json::Value>> =
            cache.get_json("cache:test-unavailable").await;

        assert!(result.is_err());
    }
}
