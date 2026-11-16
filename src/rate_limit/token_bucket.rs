use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TokenBucket {
    pub capacity: u64,
    pub refill_per_second: f64,
    pub tokens: f64,
    pub last_refill_unix_ms: i64,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RateLimitDecision {
    pub allowed: bool,
    pub retry_after_seconds: Option<u64>,
}

impl TokenBucket {
    pub fn new(capacity: u64, refill_per_second: f64) -> Self {
        assert!(capacity > 0, "capacity must be greater than zero");
        assert!(
            refill_per_second.is_finite() && refill_per_second > 0.0,
            "refill_per_second must be finite and greater than zero"
        );

        let now_ms = current_time_ms();
        Self {
            capacity,
            refill_per_second,
            tokens: capacity as f64,
            last_refill_unix_ms: now_ms,
        }
    }

    pub fn with_state(
        capacity: u64,
        refill_per_second: f64,
        tokens: f64,
        last_refill_unix_ms: i64,
    ) -> Self {
        assert!(capacity > 0, "capacity must be greater than zero");
        assert!(
            refill_per_second.is_finite() && refill_per_second > 0.0,
            "refill_per_second must be finite and greater than zero"
        );
        assert!(tokens.is_finite(), "tokens must be finite");
        assert!(tokens >= 0.0, "tokens cannot be negative");
        assert!(tokens <= capacity as f64, "tokens cannot exceed capacity");

        Self {
            capacity,
            refill_per_second,
            tokens,
            last_refill_unix_ms,
        }
    }

    pub fn consume_one(&mut self) -> RateLimitDecision {
        let now_ms = current_time_ms();
        self.refill(now_ms);

        if self.tokens >= 1.0 {
            self.tokens -= 1.0;

            RateLimitDecision {
                allowed: true,
                retry_after_seconds: None,
            }
        } else {
            let shortage = 1.0 - self.tokens;
            let retry_after = if self.refill_per_second > 0.0 {
                (shortage / self.refill_per_second).ceil() as u64
            } else {
                1
            };

            RateLimitDecision {
                allowed: false,
                retry_after_seconds: Some(retry_after.max(1)),
            }
        }
    }

    fn refill(&mut self, now_ms: i64) {
        let elapsed_ms = (now_ms - self.last_refill_unix_ms).max(0) as f64;
        if elapsed_ms <= 0.0 {
            return;
        }

        let refill_amount = (elapsed_ms / 1000.0) * self.refill_per_second;
        if !refill_amount.is_finite() || refill_amount <= 0.0 {
            return;
        }

        self.tokens = (self.tokens + refill_amount).min(self.capacity as f64);
        self.last_refill_unix_ms = now_ms;
    }

    pub fn to_redis_value(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| {
            format!(
                "{{\"capacity\":{},\"refill_per_second\":{},\"tokens\":{},\"last_refill_unix_ms\":{}}}",
                self.capacity,
                self.refill_per_second,
                self.tokens,
                self.last_refill_unix_ms
            )
        })
    }

    pub fn from_redis_value(raw: &str, capacity: u64, refill_per_second: f64) -> Self {
        match serde_json::from_str::<TokenBucket>(raw) {
            Ok(bucket) => bucket,
            Err(_) => Self::new(capacity, refill_per_second),
        }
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
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn allows_when_tokens_are_available() {
        let mut bucket = TokenBucket::new(5, 2.0);
        let result = bucket.consume_one();

        assert!(result.allowed);
        assert_eq!(result.retry_after_seconds, None);
    }

    #[test]
    fn rejects_when_bucket_is_empty() {
        let mut bucket = TokenBucket::with_state(1, 1.0, 0.0, current_time_ms());
        let result = bucket.consume_one();

        assert!(!result.allowed);
        assert!(result.retry_after_seconds.is_some());
    }

    #[test]
    fn refill_after_waiting_allows_request() {
        let mut bucket = TokenBucket::new(2, 1.0);
        assert!(bucket.consume_one().allowed);
        assert!(bucket.consume_one().allowed);

        std::thread::sleep(std::time::Duration::from_millis(1200));
        let third = bucket.consume_one();
        assert!(third.allowed);
    }

    #[test]
    #[should_panic(expected = "capacity must be greater than zero")]
    fn rejects_zero_capacity() {
        let _ = TokenBucket::new(0, 1.0);
    }

    #[test]
    #[should_panic(expected = "refill_per_second must be finite and greater than zero")]
    fn rejects_negative_refill_rate() {
        let _ = TokenBucket::new(2, -1.0);
    }

    #[test]
    fn different_client_ids_have_independent_limits() {
        let mut bucket_a = TokenBucket::new(1, 1.0);
        let mut bucket_b = TokenBucket::new(1, 1.0);

        let first = bucket_a.consume_one();
        let second = bucket_b.consume_one();

        assert!(first.allowed);
        assert!(second.allowed);
    }

    #[test]
    fn concurrent_requests_do_not_exceed_capacity() {
        let bucket = Arc::new(Mutex::new(TokenBucket::new(10, 0.001)));
        let start = Arc::new(std::sync::Barrier::new(101));
        let mut handles = Vec::new();

        for _ in 0..100 {
            let shared = Arc::clone(&bucket);
            let barrier = Arc::clone(&start);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                let mut guard = shared.lock().unwrap();
                guard.consume_one().allowed
            }));
        }

        start.wait();
        let allowed_count = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .filter(|allowed| *allowed)
            .count();

        assert_eq!(allowed_count, 10);
    }
}