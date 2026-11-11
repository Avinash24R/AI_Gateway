use std::env;

pub fn load_env() {
    dotenvy::dotenv().ok();
}

pub fn get_required_env(name: &str) -> String {
    load_env();
    env::var(name).unwrap_or_else(|_| panic!("{name} must be set in the environment or .env file"))
}

pub fn get_optional_env(name: &str, default: &str) -> String {
    load_env();
    env::var(name).unwrap_or_else(|_| default.to_string())
}
