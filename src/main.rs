mod auth;
mod batch;
mod budget;
mod cache;
mod config;
mod cost;
mod db;
mod errors;
mod metrics;
mod models;
mod rate_limit;
mod router;
mod services;
mod usage;

use crate::{
    config::{AppSettings, get_optional_env, load_env},
    services::ollama::{AppState, create_app_with_state},
};

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    println!("shutdown signal received, draining connections");
}

/// Reads a pool setting; an invalid value stops startup with a clear message.
fn db_setting(name: &str, default: u32) -> u32 {
    match crate::config::settings::env_parse::<u32>(name, default) {
        Ok(value) => value,
        Err(message) => {
            eprintln!("invalid configuration: {message}");
            std::process::exit(1);
        }
    }
}

#[tokio::main]
async fn main() {
    load_env();
    // Validate secrets first so a weak or placeholder key fails immediately,
    // before the service touches the database.
    let settings = AppSettings::from_env();

    let database_url = get_optional_env(
        "DATABASE_URL",
        "postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai",
    );

    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(db_setting("DB_MAX_CONNECTIONS", 8))
        .min_connections(db_setting("DB_MIN_CONNECTIONS", 0))
        .acquire_timeout(std::time::Duration::from_secs(u64::from(db_setting(
            "DB_ACQUIRE_TIMEOUT_SECONDS",
            5,
        ))))
        .idle_timeout(std::time::Duration::from_secs(u64::from(db_setting(
            "DB_IDLE_TIMEOUT_SECONDS",
            600,
        ))))
        .max_lifetime(std::time::Duration::from_secs(u64::from(db_setting(
            "DB_MAX_LIFETIME_SECONDS",
            1800,
        ))))
        .connect(&database_url)
        .await
        .expect("failed to connect to postgres");

    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .expect("failed to apply migrations");

    let provider = services::upstream::provider_from_env()
        .unwrap_or_else(|message| panic!("invalid configuration: {message}"));
    let state = AppState::try_new(
        services::upstream::base_url_from_env(provider),
        pool,
        settings,
    )
    .unwrap_or_else(|message| panic!("invalid configuration: {message}"));

    println!(
        "router: small={} large={} baseline={} | cache_policy={} | semantic_cache={} | token_budget={} | batch_workers={}",
        state.router.small_model(),
        state.router.large_model(),
        state.pricing.baseline_model(),
        match state.policy {
            crate::cache::policy::CachePolicy::Basic => "basic",
            crate::cache::policy::CachePolicy::Tirac(_) => "tirac",
        },
        state.semantic.is_some(),
        state
            .budget
            .as_ref()
            .map(|budget| budget.daily_limit().to_string())
            .unwrap_or_else(|| "off".to_string()),
        state.batch_workers,
    );

    println!(
        "model server ({}): {} | api_key={}",
        state.provider.name(),
        state.base_url,
        if state.upstream_uses_key {
            "set"
        } else {
            "none"
        }
    );

    let batch_workers = batch::spawn_workers(state.clone());
    let drain = state.drain.clone();
    let app = create_app_with_state(state);

    let bind_addr = get_optional_env("BIND_ADDR", "0.0.0.0:3421");
    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .unwrap_or_else(|err| panic!("failed to bind to {bind_addr}: {err}"));

    println!("gateway is running on http://{bind_addr}");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .unwrap();

    for worker in &batch_workers {
        worker.abort();
    }
    for worker in batch_workers {
        let _ = worker.await;
    }

    if !drain.wait(std::time::Duration::from_secs(125)).await {
        eprintln!("shutdown: some model calls finished without being recorded");
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn app_module_builds() {
        let _ = 1;
    }
}
