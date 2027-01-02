//! Per-client daily token budgets.
//!
//! PostgreSQL stores daily committed usage, reservations, and idempotent usage
//! events. Reservation updates are atomic, so concurrent requests cannot each
//! spend the same remaining capacity. Cache hits never reserve budget.

use chrono::{Duration, NaiveDate, TimeZone, Utc};
use sqlx::PgPool;
use uuid::Uuid;

pub const DEFAULT_MAX_OUTPUT_TOKENS: u32 = 2_048;

#[derive(Clone)]
pub struct TokenBudget {
    db: PgPool,
    daily_limit: u64,
    max_output_tokens: u32,
}

#[derive(Debug, Clone)]
pub struct BudgetReservation {
    pub attempt_id: Uuid,
    pub reservation_id: Uuid,
    pub event_id: Uuid,
    pub reserved_tokens: u64,
}

#[derive(Debug, Clone)]
pub enum ReservationResult {
    Reserved(BudgetReservation),
    Exhausted { retry_after_seconds: u64 },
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
    pub fn new(db: PgPool, daily_limit: u64) -> Self {
        assert!(
            daily_limit > 0,
            "daily token budget must be greater than zero"
        );
        assert!(
            daily_limit <= i64::MAX as u64,
            "daily token budget exceeds PostgreSQL BIGINT range"
        );
        Self {
            db,
            daily_limit,
            max_output_tokens: DEFAULT_MAX_OUTPUT_TOKENS,
        }
    }

    pub fn with_max_output_tokens(mut self, max_output_tokens: u32) -> Self {
        assert!(
            max_output_tokens > 0,
            "budgeted output-token cap must be positive"
        );
        self.max_output_tokens = max_output_tokens;
        self
    }

    pub fn max_output_tokens(&self) -> u32 {
        self.max_output_tokens
    }

    pub fn daily_limit(&self) -> u64 {
        self.daily_limit
    }

    fn today() -> NaiveDate {
        Utc::now().date_naive()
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

    pub async fn check(&self, client_id: &str) -> Result<BudgetStatus, sqlx::Error> {
        let row: Option<(i64, i64)> = sqlx::query_as(
            "SELECT used_tokens, reserved_tokens FROM token_budget_daily WHERE client_id = $1 AND budget_date = $2",
        )
        .bind(client_id)
        .bind(Self::today())
        .fetch_optional(&self.db)
        .await?;
        let used = row.map_or(0, |(used, reserved)| {
            used.saturating_add(reserved).max(0) as u64
        });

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

    pub async fn reserve(
        &self,
        client_id: &str,
        request_id: Uuid,
        tokens: u64,
    ) -> Result<ReservationResult, sqlx::Error> {
        self.reconcile_stale_reservations(client_id).await?;
        let tokens = i64::try_from(tokens).map_err(|_| {
            sqlx::Error::Protocol("token reservation exceeds PostgreSQL BIGINT range".into())
        })?;
        if tokens <= 0 {
            return Err(sqlx::Error::Protocol(
                "token reservation must be positive".into(),
            ));
        }
        let day = Self::today();
        let reservation = BudgetReservation {
            attempt_id: Uuid::new_v4(),
            reservation_id: Uuid::new_v4(),
            event_id: Uuid::new_v4(),
            reserved_tokens: tokens as u64,
        };
        let mut tx = self.db.begin().await?;
        sqlx::query(
            "INSERT INTO token_budget_daily (client_id, budget_date) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        .bind(client_id)
        .bind(day)
        .execute(&mut *tx)
        .await?;

        let admitted: Option<i64> = sqlx::query_scalar(
            "UPDATE token_budget_daily SET reserved_tokens = reserved_tokens + $3 WHERE client_id = $1 AND budget_date = $2 AND used_tokens + reserved_tokens + $3 <= $4 RETURNING reserved_tokens",
        )
        .bind(client_id)
        .bind(day)
        .bind(tokens)
        .bind(self.daily_limit as i64)
        .fetch_optional(&mut *tx)
        .await?;

        if admitted.is_none() {
            tx.rollback().await?;
            return Ok(ReservationResult::Exhausted {
                retry_after_seconds: Self::seconds_until_utc_midnight(),
            });
        }

        sqlx::query(
            "INSERT INTO budget_reservations (reservation_id, attempt_id, event_id, request_id, client_id, budget_date, reserved_tokens) VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(reservation.reservation_id)
        .bind(reservation.attempt_id)
        .bind(reservation.event_id)
        .bind(request_id)
        .bind(client_id)
        .bind(day)
        .bind(tokens)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(ReservationResult::Reserved(reservation))
    }

    /// Recover reservations left unresolved by a process crash or database
    /// outage. After the upstream deadline has long passed, charge the full
    /// conservative reservation once and release its held capacity.
    async fn reconcile_stale_reservations(&self, client_id: &str) -> Result<(), sqlx::Error> {
        let stale: Vec<(Uuid, Uuid, Uuid, i64)> = sqlx::query_as(
            "SELECT reservation_id, attempt_id, event_id, reserved_tokens FROM budget_reservations WHERE client_id = $1 AND status IN ('reserved', 'unknown') AND created_at < NOW() - INTERVAL '30 minutes' ORDER BY created_at",
        )
        .bind(client_id)
        .fetch_all(&self.db)
        .await?;
        for (reservation_id, attempt_id, event_id, reserved_tokens) in stale {
            let reservation = BudgetReservation {
                attempt_id,
                reservation_id,
                event_id,
                reserved_tokens: reserved_tokens as u64,
            };
            self.settle(
                &reservation,
                reservation.reserved_tokens,
                "conservative_estimate",
            )
            .await?;
        }
        Ok(())
    }

    /// Atomically writes one durable usage event and settles its reservation.
    /// Repeating the same settlement is a no-op because each reservation/event
    /// can transition from reserved to settled only once.
    pub async fn settle(
        &self,
        reservation: &BudgetReservation,
        tokens: u64,
        usage_source: &str,
    ) -> Result<bool, sqlx::Error> {
        let tokens = i64::try_from(tokens).map_err(|_| {
            sqlx::Error::Protocol("recorded token count exceeds PostgreSQL BIGINT range".into())
        })?;
        if tokens < 0 {
            return Err(sqlx::Error::Protocol(
                "recorded tokens cannot be negative".into(),
            ));
        }
        let mut tx = self.db.begin().await?;
        let row: Option<(Uuid, Uuid, Uuid, String, NaiveDate, i64, String)> = sqlx::query_as(
            "SELECT attempt_id, event_id, request_id, client_id, budget_date, reserved_tokens, status FROM budget_reservations WHERE reservation_id = $1 FOR UPDATE",
        )
        .bind(reservation.reservation_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((attempt_id, event_id, request_id, client_id, day, reserved, status)) = row else {
            return Err(sqlx::Error::RowNotFound);
        };
        if status != "reserved" && status != "unknown" {
            tx.rollback().await?;
            return Ok(false);
        }

        let inserted: Option<Uuid> = sqlx::query_scalar(
            "INSERT INTO usage_events (event_id, reservation_id, attempt_id, request_id, client_id, budget_date, tokens, usage_source) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
        )
        .bind(event_id)
        .bind(reservation.reservation_id)
        .bind(attempt_id)
        .bind(request_id)
        .bind(&client_id)
        .bind(day)
        .bind(tokens)
        .bind(usage_source)
        .fetch_optional(&mut *tx)
        .await?;
        if inserted.is_none() {
            tx.rollback().await?;
            return Ok(false);
        }

        sqlx::query(
            "UPDATE token_budget_daily SET reserved_tokens = reserved_tokens - $3, used_tokens = used_tokens + $4 WHERE client_id = $1 AND budget_date = $2",
        )
        .bind(&client_id)
        .bind(day)
        .bind(reserved)
        .bind(tokens)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE budget_reservations SET status = 'settled', actual_tokens = $2, settled_at = NOW() WHERE reservation_id = $1",
        )
        .bind(reservation.reservation_id)
        .bind(tokens)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Keep a potentially billable attempt's capacity reserved until its usage
    /// can be reconciled after an upstream disconnect or missing usage report.
    pub async fn mark_unknown(&self, reservation: &BudgetReservation) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE budget_reservations SET status = 'unknown' WHERE reservation_id = $1 AND status = 'reserved'",
        )
        .bind(reservation.reservation_id)
        .execute(&self.db)
        .await?;
        Ok(())
    }

    /// Release capacity only when the upstream definitively rejected the
    /// model before generation (currently model-not-found).
    pub async fn release(&self, reservation: &BudgetReservation) -> Result<(), sqlx::Error> {
        let mut tx = self.db.begin().await?;
        let row: Option<(String, NaiveDate, i64, String)> = sqlx::query_as(
            "SELECT client_id, budget_date, reserved_tokens, status FROM budget_reservations WHERE reservation_id = $1 FOR UPDATE",
        )
        .bind(reservation.reservation_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((client_id, day, reserved, status)) = row else {
            return Err(sqlx::Error::RowNotFound);
        };
        if status != "reserved" && status != "unknown" {
            tx.rollback().await?;
            return Ok(());
        }
        sqlx::query(
            "UPDATE token_budget_daily SET reserved_tokens = reserved_tokens - $3 WHERE client_id = $1 AND budget_date = $2",
        )
        .bind(client_id)
        .bind(day)
        .bind(reserved)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE budget_reservations SET status = 'released' WHERE reservation_id = $1")
            .bind(reservation.reservation_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn budget(limit: u64) -> TokenBudget {
        TokenBudget::new(crate::config::test_database_pool().await, limit)
    }

    #[tokio::test]
    async fn budget_is_available_until_limit_is_reached() {
        let client = format!("budget-test-{}", Uuid::new_v4());
        let budget = budget(100).await;

        assert!(matches!(
            budget.check(&client).await.unwrap(),
            BudgetStatus::Available { used: 0, .. }
        ));

        let ReservationResult::Reserved(first) =
            budget.reserve(&client, Uuid::new_v4(), 60).await.unwrap()
        else {
            panic!("first reservation should be admitted");
        };
        assert!(
            budget
                .settle(&first, 60, "provider_reported")
                .await
                .unwrap()
        );
        assert!(matches!(
            budget.check(&client).await.unwrap(),
            BudgetStatus::Available { used: 60, .. }
        ));

        let ReservationResult::Reserved(second) =
            budget.reserve(&client, Uuid::new_v4(), 40).await.unwrap()
        else {
            panic!("second reservation should be admitted");
        };
        assert!(
            budget
                .settle(&second, 40, "provider_reported")
                .await
                .unwrap()
        );
        match budget.check(&client).await.unwrap() {
            BudgetStatus::Exhausted {
                used,
                retry_after_seconds,
                ..
            } => {
                assert_eq!(used, 100);
                assert!((1..=86_400).contains(&retry_after_seconds));
            }
            other => panic!("expected exhausted, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn budgets_are_isolated_per_client() {
        let budget = budget(10).await;
        let client_a = format!("budget-test-{}", Uuid::new_v4());
        let client_b = format!("budget-test-{}", Uuid::new_v4());
        let ReservationResult::Reserved(reservation) =
            budget.reserve(&client_a, Uuid::new_v4(), 10).await.unwrap()
        else {
            panic!("reservation should be admitted");
        };
        budget
            .settle(&reservation, 10, "provider_reported")
            .await
            .unwrap();

        assert!(matches!(
            budget.check(&client_a).await.unwrap(),
            BudgetStatus::Exhausted { .. }
        ));
        assert!(matches!(
            budget.check(&client_b).await.unwrap(),
            BudgetStatus::Available { .. }
        ));
    }

    #[tokio::test]
    async fn concurrent_reservations_cannot_overspend_remaining_budget() {
        let budget = budget(100).await;
        let client = format!("budget-test-{}", Uuid::new_v4());
        let first = budget.clone();
        let second = budget.clone();
        let (a, b) = tokio::join!(
            first.reserve(&client, Uuid::new_v4(), 60),
            second.reserve(&client, Uuid::new_v4(), 60),
        );
        let admitted = [a.unwrap(), b.unwrap()]
            .into_iter()
            .filter(|result| matches!(result, ReservationResult::Reserved(_)))
            .count();
        assert_eq!(admitted, 1);
    }

    #[tokio::test]
    async fn settling_the_same_usage_event_twice_only_counts_once() {
        let budget = budget(100).await;
        let client = format!("budget-test-{}", Uuid::new_v4());
        let ReservationResult::Reserved(reservation) =
            budget.reserve(&client, Uuid::new_v4(), 80).await.unwrap()
        else {
            panic!("reservation should be admitted");
        };

        assert!(
            budget
                .settle(&reservation, 30, "provider_reported")
                .await
                .unwrap()
        );
        assert!(
            !budget
                .settle(&reservation, 30, "provider_reported")
                .await
                .unwrap()
        );
        assert!(matches!(
            budget.check(&client).await.unwrap(),
            BudgetStatus::Available { used: 30, .. }
        ));
    }

    #[tokio::test]
    async fn unknown_usage_keeps_capacity_reserved_until_reconciliation() {
        let budget = budget(100).await;
        let client = format!("budget-test-{}", Uuid::new_v4());
        let ReservationResult::Reserved(reservation) =
            budget.reserve(&client, Uuid::new_v4(), 80).await.unwrap()
        else {
            panic!("reservation should be admitted");
        };

        budget.mark_unknown(&reservation).await.unwrap();
        assert!(matches!(
            budget.check(&client).await.unwrap(),
            BudgetStatus::Available { used: 80, .. }
        ));
        assert!(matches!(
            budget.reserve(&client, Uuid::new_v4(), 21).await.unwrap(),
            ReservationResult::Exhausted { .. }
        ));

        assert!(
            budget
                .settle(&reservation, 60, "provider_reported")
                .await
                .unwrap()
        );
        assert!(matches!(
            budget.check(&client).await.unwrap(),
            BudgetStatus::Available { used: 60, .. }
        ));
    }
}
