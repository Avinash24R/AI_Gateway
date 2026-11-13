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

#[derive(Clone, Debug)]
pub struct AppSettings {
    pub gateway_api_key: String,
}

impl AppSettings {
    pub fn new(gateway_api_key: impl Into<String>) -> Self {
        let gateway_api_key = gateway_api_key.into();
        let trimmed = gateway_api_key.trim();

        if trimmed.is_empty() {
            panic!("GATEWAY_API_KEY must be configured with a non-empty secret");
        }

        Self {
            gateway_api_key: trimmed.to_string(),
        }
    }
    pub fn from_env() -> Self {
        load_env();
        Self::new(get_required_env("GATEWAY_API_KEY"))
    }
}
