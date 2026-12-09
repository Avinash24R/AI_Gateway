pub mod settings;

pub use self::settings::{
    AppSettings, DEFAULT_CLIENT_ID, env_bool, env_parse, get_optional_env, get_required_env,
    load_env,
};

#[cfg(test)]
pub fn test_redis_url() -> String {
    load_env();
    std::env::var("REDIS_URL")
        .unwrap_or_else(|_| "redis://127.0.0.1:6379/0".to_string())
}
