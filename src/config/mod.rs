pub mod settings;

pub use self::settings::{
    AppSettings, DEFAULT_CLIENT_ID, env_bool, env_parse, get_optional_env, load_env,
};

#[cfg(test)]
pub use self::settings::get_required_env;

#[cfg(test)]
pub fn test_database_url() -> String {
    load_env();
    get_required_env("TEST_DATABASE_URL")
}

#[cfg(test)]
pub async fn test_database_pool() -> sqlx::PgPool {
    let pool = sqlx::PgPool::connect(&test_database_url())
        .await
        .expect("test database must be running");
    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .expect("test migrations must succeed");
    pool
}

#[cfg(test)]
pub fn test_redis_url() -> String {
    load_env();
    std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/0".to_string())
}
