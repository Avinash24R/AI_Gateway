//! Per-client daily token budgets.
//!
//! Usage is counted in Redis per UTC day. The check happens *before* an
//! upstream call and usage is recorded *after* it, so concurrent in-flight
//! requests can overshoot the limit slightly (a soft cap). Cache hits never
//! consume budget because they never reach a model.

use chrono::{Duration, TimeZone, Utc};

use crate::cache::conn::RedisConn;

#[derive(Clone)]
pub struct TokenBudget {
    client: RedisConn,
    daily_limit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BudgetStatus {
    Available {
        used: u64,
        limit: u64,
    },
    Exhausted {
        used: u64,
        limit: u64,
        retry_after_seconds: u64,
    },
}

impl TokenBudget {
    pub fn new(client: redis::Client, daily_limit: u64) -> Self {
        assert!(
            daily_limit > 0,
            "daily token budget must be greater than zero"
        );
        Self {
            client: RedisConn::new(client),
            daily_limit,
        }
    }

    pub fn daily_limit(&self) -> u64 {
        self.daily_limit
    }

    fn key(client_id: &str, day: &str) -> String {
        format!("budget:{client_id}:{day}")
    }

    fn today() -> String {
        Utc::now().format("%Y%m%d").to_string()
    }

    fn seconds_until_utc_midnight() -> u64 {
        let now = Utc::now();
        let tomorrow = (now + Duration::days(1))
            .date_naive()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        let midnight = Utc.from_utc_datetime(&tomorrow);
        (midnight - now).num_seconds().max(1) as u64
    }

    pub async fn check(&self, client_id: &str) -> redis::RedisResult<BudgetStatus> {
        let mut conn = self.client.get().await?;
        let used: Option<u64> = redis::cmd("GET")
            .arg(Self::key(client_id, &Self::today()))
            .query_async(&mut conn)
            .await?;
        let used = used.unwrap_or(0);

        Ok(if used >= self.daily_limit {
            BudgetStatus::Exhausted {
                used,
                limit: self.daily_limit,
                retry_after_seconds: Self::seconds_until_utc_midnight(),
            }
        } else {
            BudgetStatus::Available {
                used,
                limit: self.daily_limit,
            }
        })
    }

    pub async fn record(&self, client_id: &str, tokens: u64) -> redis::RedisResult<u64> {
        if tokens == 0 {
            return Ok(0);
        }

        let mut conn = self.client.get().await?;
        let key = Self::key(client_id, &Self::today());
        let (total,): (u64,) = redis::pipe()
            .atomic()
            .cmd("INCRBY")
            .arg(&key)
            .arg(tokens)
            .cmd("EXPIRE")
            .arg(&key)
            .arg(60 * 60 * 48)
            .ignore()
            .query_async(&mut conn)
            .await?;

        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget(limit: u64) -> TokenBudget {
        TokenBudget::new(
            redis::Client::open(crate::config::test_redis_url()).unwrap(),
            limit,
        )
    }

    async fn reset(client_id: &str) {
        let client = redis::Client::open(crate::config::test_redis_url()).unwrap();
        let mut conn = client.get_multiplexed_async_connection().await.unwrap();
        let _: () = redis::cmd("DEL")
            .arg(TokenBudget::key(client_id, &TokenBudget::today()))
            .query_async(&mut conn)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn budget_is_available_until_limit_is_reached() {
        reset("budget-test-a").await;
        let budget = budget(100);

        assert!(matches!(
            budget.check("budget-test-a").await.unwrap(),
            BudgetStatus::Available { used: 0, .. }
        ));

        budget.record("budget-test-a", 60).await.unwrap();
        assert!(matches!(
            budget.check("budget-test-a").await.unwrap(),
            BudgetStatus::Available { used: 60, .. }
        ));

        budget.record("budget-test-a", 40).await.unwrap();
        match budget.check("budget-test-a").await.unwrap() {
            BudgetStatus::Exhausted {
                used,
                retry_after_seconds,
                ..
            } => {
                assert_eq!(used, 100);
                assert!(retry_after_seconds >= 1 && retry_after_seconds <= 86_400);
            }
            other => panic!("expected exhausted, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn budgets_are_isolated_per_client() {
        reset("budget-test-b").await;
        reset("budget-test-c").await;
        let budget = budget(10);

        budget.record("budget-test-b", 50).await.unwrap();

        assert!(matches!(
            budget.check("budget-test-b").await.unwrap(),
            BudgetStatus::Exhausted { .. }
        ));
        assert!(matches!(
            budget.check("budget-test-c").await.unwrap(),
            BudgetStatus::Available { .. }
        ));
    }
}
