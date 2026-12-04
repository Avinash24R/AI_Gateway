mod auth;
mod batch;
mod budget;
mod cache;
mod config;
mod cost;
mod db;
mod errors;
mod models;
mod rate_limit;
mod router;
mod services;
mod usage;

use crate::{
    config::{get_optional_env, load_env, AppSettings},
    services::ollama::{create_app_with_state, AppState},
};

#[cfg(test)]
mod tests {
    #[test]
    fn app_module_builds() {
        let _ = 1;
    }
}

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
        .max_connections(8)
        .acquire_timeout(std::time::Duration::from_secs(5))
        .connect(&database_url)
        .await
        .expect("failed to connect to postgres");

    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .expect("failed to apply migrations");

    let ollama_base_url = get_optional_env("OLLAMA_BASE_URL", "http://localhost:11434");
    let state = AppState::try_new(ollama_base_url, pool, settings)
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

    batch::spawn_workers(state.clone());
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
}
