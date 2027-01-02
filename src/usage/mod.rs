//! Cost and savings reporting.
//!
//! `saved_usd` is always "what this traffic would have cost if every request
//! had gone to the baseline model, minus what it actually cost". It combines
//! three effects: cache hits (cost 0), cheaper routed models, and budgets.

use axum::{
    Json,
    extract::{Extension, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::{
    auth::middleware::AuthenticatedClient,
    budget::BudgetStatus,
    errors::app_error::{AppError, AppErrorKind},
    services::ollama::AppState,
};

const DEFAULT_WINDOW_HOURS: u32 = 24;
const MAX_WINDOW_HOURS: u32 = 24 * 90;

#[derive(Debug, Deserialize)]
pub struct UsageQuery {
    pub hours: Option<u32>,
    /// Admin endpoint only: restrict the report to one client.
    pub client: Option<String>,
}

impl UsageQuery {
    fn window(&self) -> u32 {
        self.hours
            .unwrap_or(DEFAULT_WINDOW_HOURS)
            .clamp(1, MAX_WINDOW_HOURS)
    }
}

#[derive(Debug, Default, sqlx::FromRow)]
pub struct Totals {
    pub served: i64,
    pub upstream_calls: i64,
    pub exact_hits: i64,
    pub semantic_hits: i64,
    pub failed: i64,
    pub tokens_served: i64,
    pub tokens_avoided: i64,
    pub cost_usd: f64,
    pub baseline_cost_usd: f64,
    pub avg_latency_hit_ms: Option<f64>,
    pub avg_latency_upstream_ms: Option<f64>,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct Breakdown {
    pub key: String,
    pub requests: i64,
    pub tokens: i64,
    pub cost_usd: f64,
    pub baseline_cost_usd: f64,
}

pub fn totals_json(t: &Totals) -> Value {
    let hits = t.exact_hits + t.semantic_hits;
    let saved = (t.baseline_cost_usd - t.cost_usd).max(0.0);
    let ratio = |part: f64, whole: f64| if whole > 0.0 { part / whole } else { 0.0 };

    json!({
        "requests_served": t.served,
        "upstream_model_calls": t.upstream_calls,
        "cache_hits": { "exact": t.exact_hits, "semantic": t.semantic_hits, "total": hits },
        "cache_hit_rate": ratio(hits as f64, t.served as f64),
        "failed_requests": t.failed,
        "tokens_served_by_models": t.tokens_served,
        "tokens_avoided_by_cache": t.tokens_avoided,
        "cost_usd": t.cost_usd,
        "baseline_cost_usd": t.baseline_cost_usd,
        "saved_usd": saved,
        "savings_pct": ratio(saved, t.baseline_cost_usd) * 100.0,
        "avg_latency_ms": {
            "cache_hit": t.avg_latency_hit_ms,
            "model_call": t.avg_latency_upstream_ms,
        },
    })
}

async fn totals(pool: &PgPool, hours: u32, client: Option<&str>) -> Result<Totals, sqlx::Error> {
    sqlx::query_as::<_, Totals>(
        r#"
        SELECT
            COUNT(*) FILTER (WHERE status IN ('success', 'cache_hit'))::BIGINT AS served,
            COUNT(*) FILTER (WHERE status = 'success')::BIGINT AS upstream_calls,
            COUNT(*) FILTER (WHERE cache_layer = 'exact')::BIGINT AS exact_hits,
            COUNT(*) FILTER (WHERE cache_layer = 'semantic')::BIGINT AS semantic_hits,
            COUNT(*) FILTER (WHERE status = 'failed')::BIGINT AS failed,
            (
                COALESCE((
                    SELECT SUM(event.tokens)
                    FROM usage_events event
                    WHERE event.created_at >= NOW() - make_interval(hours => $1)
                      AND ($2::TEXT IS NULL OR event.client_id = $2)
                ), 0)
                +
                COALESCE((
                    SELECT SUM(request.total_tokens)
                    FROM chat_requests request
                    WHERE request.created_at >= NOW() - make_interval(hours => $1)
                      AND ($2::TEXT IS NULL OR request.client_id = $2)
                      AND request.status IN ('success', 'failed', 'cache_hit')
                      AND NOT EXISTS (
                          SELECT 1 FROM usage_events event
                          WHERE event.request_id = request.request_id
                      )
                ), 0)
            )::BIGINT AS tokens_served,
            COALESCE(SUM(total_tokens) FILTER (WHERE status = 'cache_hit'), 0)::BIGINT AS tokens_avoided,
            COALESCE(SUM(cost_usd), 0)::DOUBLE PRECISION AS cost_usd,
            COALESCE(SUM(baseline_cost_usd) FILTER (WHERE status IN ('success', 'failed', 'cache_hit')), 0)::DOUBLE PRECISION AS baseline_cost_usd,
            (AVG(latency_ms) FILTER (WHERE status = 'cache_hit'))::DOUBLE PRECISION AS avg_latency_hit_ms,
            (AVG(latency_ms) FILTER (WHERE status = 'success'))::DOUBLE PRECISION AS avg_latency_upstream_ms
        FROM chat_requests
        WHERE created_at >= NOW() - make_interval(hours => $1)
          AND ($2::TEXT IS NULL OR client_id = $2)
        "#,
    )
    .bind(hours as i32)
    .bind(client)
    .fetch_one(pool)
    .await
}

#[derive(Clone, Copy)]
enum BreakdownColumn {
    Model,
    Route,
    ClientId,
}

impl BreakdownColumn {
    fn as_sql(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Route => "route",
            Self::ClientId => "client_id",
        }
    }
}

async fn breakdown(
    pool: &PgPool,
    column: BreakdownColumn,
    hours: u32,
    client: Option<&str>,
) -> Result<Vec<Breakdown>, sqlx::Error> {
    // The enum restricts this interpolated identifier to known-safe columns.
    let column = column.as_sql();
    let sql = format!(
        r#"
        SELECT
            cr.{column} AS key,
            COUNT(*) FILTER (WHERE cr.status IN ('success', 'cache_hit'))::BIGINT AS requests,
            COALESCE(SUM(CASE
                WHEN cr.status = 'cache_hit' THEN cr.total_tokens
                ELSE COALESCE(usage.tokens, cr.total_tokens)
            END), 0)::BIGINT AS tokens,
            COALESCE(SUM(cr.cost_usd), 0)::DOUBLE PRECISION AS cost_usd,
            COALESCE(SUM(cr.baseline_cost_usd), 0)::DOUBLE PRECISION AS baseline_cost_usd
        FROM chat_requests cr
        LEFT JOIN (
            SELECT request_id, SUM(tokens)::BIGINT AS tokens
            FROM usage_events
            GROUP BY request_id
        ) usage ON usage.request_id = cr.request_id
        WHERE cr.status IN ('success', 'failed', 'cache_hit')
          AND cr.created_at >= NOW() - make_interval(hours => $1)
          AND ($2::TEXT IS NULL OR cr.client_id = $2)
        GROUP BY {column}
        ORDER BY requests DESC
        "#
    );

    sqlx::query_as::<_, Breakdown>(sqlx::AssertSqlSafe(sql))
        .bind(hours as i32)
        .bind(client)
        .fetch_all(pool)
        .await
}

fn internal_error(request_id: String, err: sqlx::Error) -> Response {
    eprintln!("usage query failed for request_id={request_id}: {err}");
    AppError {
        kind: AppErrorKind::InternalServerError,
        request_id,
    }
    .into_response()
}

/// `GET /v1/usage` — the calling client's own cost and savings.
pub async fn client_usage(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    Extension(client): Extension<AuthenticatedClient>,
    Query(query): Query<UsageQuery>,
) -> Response {
    let hours = query.window();
    let id = Some(client.client_id.as_str());

    let (totals, by_model, by_route) = match tokio::try_join!(
        totals(&state.db, hours, id),
        breakdown(&state.db, BreakdownColumn::Model, hours, id),
        breakdown(&state.db, BreakdownColumn::Route, hours, id),
    ) {
        Ok(result) => result,
        Err(err) => return internal_error(request_id, err),
    };

    let budget = match &state.budget {
        Some(budget) => match budget.check(&client.client_id).await {
            Ok(BudgetStatus::Available { used, limit })
            | Ok(BudgetStatus::Exhausted { used, limit, .. }) => {
                json!({ "daily_limit": limit, "used_today": used, "remaining": limit.saturating_sub(used) })
            }
            Err(_) => Value::Null,
        },
        None => Value::Null,
    };

    (
        StatusCode::OK,
        Json(json!({
            "client_id": client.client_id,
            "window_hours": hours,
            "baseline_model": state.pricing.baseline_model(),
            "totals": totals_json(&totals),
            "by_model": by_model,
            "by_route": by_route,
            "token_budget": budget,
        })),
    )
        .into_response()
}

/// `GET /v1/admin/usage` — all clients (needs GATEWAY_ADMIN_KEY).
pub async fn admin_usage(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    Query(query): Query<UsageQuery>,
) -> Response {
    let hours = query.window();
    let id = query.client.as_deref();

    let (totals, by_model, by_route, by_client) = match tokio::try_join!(
        totals(&state.db, hours, id),
        breakdown(&state.db, BreakdownColumn::Model, hours, id),
        breakdown(&state.db, BreakdownColumn::Route, hours, id),
        breakdown(&state.db, BreakdownColumn::ClientId, hours, id),
    ) {
        Ok(result) => result,
        Err(err) => return internal_error(request_id, err),
    };

    (
        StatusCode::OK,
        Json(json!({
            "window_hours": hours,
            "baseline_model": state.pricing.baseline_model(),
            "totals": totals_json(&totals),
            "by_model": by_model,
            "by_route": by_route,
            "by_client": by_client,
        })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn savings_are_derived_from_baseline_minus_cost() {
        let totals = Totals {
            served: 10,
            upstream_calls: 4,
            exact_hits: 3,
            semantic_hits: 3,
            cost_usd: 2.0,
            baseline_cost_usd: 10.0,
            ..Totals::default()
        };
        let json = totals_json(&totals);
        assert_eq!(json["saved_usd"], 8.0);
        assert_eq!(json["savings_pct"], 80.0);
        assert_eq!(json["cache_hit_rate"], 0.6);
        assert_eq!(json["cache_hits"]["total"], 6);
    }

    #[test]
    fn empty_window_does_not_divide_by_zero() {
        let json = totals_json(&Totals::default());
        assert_eq!(json["cache_hit_rate"], 0.0);
        assert_eq!(json["savings_pct"], 0.0);
    }

    #[test]
    fn window_is_clamped() {
        let q = |hours| UsageQuery {
            hours,
            client: None,
        };
        assert_eq!(q(None).window(), 24);
        assert_eq!(q(Some(0)).window(), 1);
        assert_eq!(q(Some(1_000_000)).window(), MAX_WINDOW_HOURS);
    }
}
