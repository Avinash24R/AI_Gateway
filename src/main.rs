mod auth;
mod cache;
mod config;
mod db;
mod errors;
mod models;
mod rate_limit;
mod services;

use crate::config::{get_optional_env, load_env, AppSettings};
use tracing_subscriber::{EnvFilter, fmt};

fn init_logging() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"));

    fmt()
        .json()
        .with_env_filter(filter)
        .with_target(true)
        .with_thread_ids(true)
        .init();
}

#[cfg(test)]
mod tests {
    #[test]
    fn app_module_builds() {
        let _ = 1;
    }
}

#[tokio::main]
async fn main() {
    init_logging();
    load_env();

    tracing::info!("Starting Rust AI Gateway");

    let database_url = get_optional_env(
        "DATABASE_URL",
        "postgresql://rust_ai:rust_ai_password@localhost:5433/rust_ai",
    );

    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await
        .expect("failed to connect to postgres");

    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .expect("failed to apply migrations");

    let settings = AppSettings::from_env();
    let ollama_base_url = get_optional_env("OLLAMA_BASE_URL", "http://localhost:11434");
    let app = services::ollama::create_app(ollama_base_url, pool, settings);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3421")
        .await
        .expect("failed to bind to port 3421");

    tracing::info!(address = "0.0.0.0:3421", "Gateway listening");

    axum::serve(listener, app).await.unwrap();
}

