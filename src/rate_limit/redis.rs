use crate::cache::conn::RedisConn;
use redis::Script;

use crate::rate_limit::token_bucket::RateLimitDecision;

#[derive(Debug, Clone)]
pub struct RateLimitConfig {
    enabled: bool,
    capacity: u64,
    refill_per_second: f64,
    cost_per_request: u64,
}

impl RateLimitConfig {
    pub fn new(
        enabled: bool,
        capacity: u64,
        refill_per_second: f64,
        cost_per_request: u64,
    ) -> Self {
        assert!(capacity > 0, "capacity must be greater than zero");
        assert!(
            refill_per_second.is_finite() && refill_per_second > 0.0,
            "refill_per_second must be finite and greater than zero"
        );
        assert!(
            cost_per_request > 0,
            "cost_per_request must be greater than zero"
        );
        assert!(
            cost_per_request <= capacity,
            "cost_per_request cannot exceed capacity"
        );

        Self {
            enabled,
            capacity,
            refill_per_second,
            cost_per_request,
        }
    }

    pub fn ttl_seconds(&self) -> u64 {
        let seconds = (self.capacity as f64 / self.refill_per_second) * 1.25;
        seconds.ceil() as u64 + 3
    }
}

#[derive(Debug, Clone)]
pub struct RateLimiter {
    redis: RedisConn,
    config: RateLimitConfig,
}

impl RateLimiter {
    pub fn new(redis: redis::Client, config: RateLimitConfig) -> Self {
        Self {
            redis: RedisConn::new(redis),
            config,
        }
    }

    pub fn enabled(&self) -> bool {
        self.config.enabled
    }

    pub async fn check_and_consume(
        &self,
        client_id: &str,
    ) -> Result<RateLimitDecision, redis::RedisError> {
        if !self.config.enabled {
            return Ok(RateLimitDecision {
                allowed: true,
                retry_after_seconds: None,
            });
        }

        let mut conn = self.redis.get().await?;
        let key = format!("rate_limit:{client_id}");
        let ttl = self.config.ttl_seconds();

        let script = Script::new(
            r#"
            local key = KEYS[1]
            local capacity = tonumber(ARGV[1])
            local refill_per_second = tonumber(ARGV[2])
            local cost = tonumber(ARGV[3])
            local ttl_seconds = tonumber(ARGV[4])

            if type(capacity) ~= 'number' or capacity <= 0 then
                return cjson.encode({ ok = false, allowed = false, retry_after = 1, error = 'invalid_capacity' })
            end

            if type(refill_per_second) ~= 'number' or refill_per_second <= 0 or refill_per_second ~= refill_per_second then
                return cjson.encode({ ok = false, allowed = false, retry_after = 1, error = 'invalid_refill_rate' })
            end

            if type(cost) ~= 'number' or cost <= 0 then
                return cjson.encode({ ok = false, allowed = false, retry_after = 1, error = 'invalid_cost' })
            end

            local redis_time = redis.call('TIME')
            local now_ms = tonumber(redis_time[1]) * 1000 + math.floor(tonumber(redis_time[2]) / 1000)

            local raw = redis.call('GET', key)
            local bucket = { tokens = capacity, last_refill_unix_ms = now_ms }

            if raw then
                local ok, decoded = pcall(cjson.decode, raw)
                if ok and type(decoded) == 'table' then
                    local tokens = decoded.tokens
                    local last_refill = decoded.last_refill_unix_ms

                    if type(tokens) == 'number' and tokens == tokens and tokens >= 0 and tokens <= capacity then
                        bucket.tokens = tokens
                    end

                    if type(last_refill) == 'number' and last_refill == last_refill and last_refill >= 0 and last_refill <= now_ms then
                        bucket.last_refill_unix_ms = last_refill
                    end
                end
            end

            local elapsed_ms = math.max(0, now_ms - bucket.last_refill_unix_ms)
            local next_tokens = bucket.tokens + ((elapsed_ms / 1000.0) * refill_per_second)
            bucket.tokens = math.min(capacity, next_tokens)
            bucket.last_refill_unix_ms = now_ms

            if bucket.tokens >= cost then
                bucket.tokens = bucket.tokens - cost
                local payload = cjson.encode(bucket)
                redis.call('SET', key, payload, 'EX', ttl_seconds)
                return cjson.encode({ ok = true, allowed = true, retry_after = 0 })
            end

            local deficit = cost - bucket.tokens
            local retry_after = math.max(1, math.ceil(deficit / refill_per_second))
            local payload = cjson.encode(bucket)
            redis.call('SET', key, payload, 'EX', ttl_seconds)
            return cjson.encode({ ok = true, allowed = false, retry_after = retry_after })
            "#,
        );

        let raw: String = script
            .key(&key)
            .arg(self.config.capacity)
            .arg(self.config.refill_per_second)
            .arg(self.config.cost_per_request)
            .arg(ttl)
            .invoke_async(&mut conn)
            .await?;

        let parsed: serde_json::Value = serde_json::from_str(&raw).map_err(|_| {
            redis::RedisError::from((
                redis::ErrorKind::ResponseError,
                "invalid rate limit response from Redis",
            ))
        })?;

        if parsed.get("ok").and_then(|value| value.as_bool()) == Some(false) {
            return Err(redis::RedisError::from((
                redis::ErrorKind::ResponseError,
                "rate limiter configuration is invalid",
            )));
        }

        let allowed = parsed["allowed"].as_bool().unwrap_or(false);

        Ok(RateLimitDecision {
            allowed,
            retry_after_seconds: if allowed {
                None
            } else {
                Some(parsed["retry_after"].as_u64().unwrap_or(1))
            },
        })
    }
}

fn current_time_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn redis_client_isolation_works() {
        let client = redis::Client::open(crate::config::test_redis_url()).expect("invalid Redis URL");

        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .expect("Redis must be running for this integration test");

        let _: () = redis::cmd("DEL")
            .arg("rate_limit:client-a")
            .arg("rate_limit:client-b")
            .query_async(&mut conn)
            .await
            .unwrap();

        let limiter_a =
            RateLimiter::new(client.clone(), RateLimitConfig::new(true, 1, 0.000001, 1));
        let limiter_b = RateLimiter::new(client, RateLimitConfig::new(true, 1, 0.000001, 1));

        let first_a = limiter_a.check_and_consume("client-a").await.unwrap();
        let second_a = limiter_a.check_and_consume("client-a").await.unwrap();
        let first_b = limiter_b.check_and_consume("client-b").await.unwrap();

        assert!(first_a.allowed);
        assert!(!second_a.allowed);
        assert!(first_b.allowed);
    }

    #[tokio::test]
    async fn redis_concurrent_requests_do_not_exceed_capacity() {
        let client = redis::Client::open(crate::config::test_redis_url()).expect("invalid Redis URL");

        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .expect("Redis must be running for this integration test");

        let _: () = redis::cmd("DEL")
            .arg("rate_limit:concurrent-client")
            .query_async(&mut conn)
            .await
            .unwrap();

        let limiter = RateLimiter::new(client, RateLimitConfig::new(true, 10, 0.000001, 1));

        let mut allowed = 0usize;
        let mut handles = Vec::new();

        for _ in 0..100 {
            let limiter = limiter.clone();
            handles.push(tokio::spawn(async move {
                limiter.check_and_consume("concurrent-client").await
            }));
        }

        for handle in handles {
            let decision = handle.await.unwrap().unwrap();
            if decision.allowed {
                allowed += 1;
            }
        }

        assert_eq!(allowed, 10);
    }
}
