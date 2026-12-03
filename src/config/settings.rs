use std::{env, str::FromStr};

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

/// Reads a boolean flag ("true"/"1" are truthy). Missing means `default`.
pub fn env_bool(name: &str, default: bool) -> bool {
    match env::var(name) {
        Ok(value) => value.eq_ignore_ascii_case("true") || value == "1",
        Err(_) => default,
    }
}

/// Reads and parses an environment variable, returning a readable error
/// instead of panicking so startup failures explain themselves.
pub fn env_parse<T: FromStr>(name: &str, default: T) -> Result<T, String> {
    match env::var(name) {
        Ok(raw) => raw
            .trim()
            .parse::<T>()
            .map_err(|_| format!("{name} has an invalid value: '{raw}'")),
        Err(_) => Ok(default),
    }
}

pub const DEFAULT_CLIENT_ID: &str = "default-client";
const PLACEHOLDER_KEY: &str = "replace-with-a-long-random-secret";
const MIN_SECRET_LEN: usize = 16;

/// Returns true for empty, short, or clearly placeholder secrets.
///
/// This is shared by API-key and HMAC-secret validation so all configuration
/// paths enforce the same baseline strength requirements.
pub fn is_weak_secret(secret: &str) -> bool {
    let secret = secret.trim();
    if secret.is_empty() || secret.len() < MIN_SECRET_LEN {
        return true;
    }

    let lower = secret.to_lowercase();
    secret == PLACEHOLDER_KEY
        || lower.contains("change-me")
        || lower.contains("replace-with")
        || lower.contains("placeholder")
        || lower.contains("example-secret")
}

#[derive(Clone, Debug)]
pub struct ClientCredential {
    pub client_id: String,
    pub api_key: String,
}

#[derive(Clone, Debug)]
pub struct AppSettings {
    /// Kept for backwards compatibility: the key of the default client.
    pub gateway_api_key: String,
    /// Every client allowed to call the gateway (always at least one).
    pub clients: Vec<ClientCredential>,
    /// Optional key that unlocks `/v1/admin/usage` (all clients).
    pub admin_api_key: Option<String>,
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
            clients: vec![ClientCredential {
                client_id: DEFAULT_CLIENT_ID.to_string(),
                api_key: trimmed.to_string(),
            }],
            admin_api_key: None,
        }
    }

    pub fn from_env() -> Self {
        load_env();
        Self::try_from_env().unwrap_or_else(|message| panic!("{message}"))
    }

    pub fn try_from_env() -> Result<Self, String> {
        let allow_insecure = env_bool("ALLOW_INSECURE_DEV_KEY", false);
        let mut clients = Vec::new();

        if let Ok(spec) = env::var("GATEWAY_API_KEYS") {
            clients = parse_client_keys(&spec)?;
        }

        let single_key = env::var("GATEWAY_API_KEY")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());

        if let Some(key) = &single_key {
            if !clients.iter().any(|c| c.client_id == DEFAULT_CLIENT_ID) {
                clients.push(ClientCredential {
                    client_id: DEFAULT_CLIENT_ID.to_string(),
                    api_key: key.clone(),
                });
            }
        }

        if clients.is_empty() {
            return Err(
                "set GATEWAY_API_KEY (single client) or GATEWAY_API_KEYS (client:key,client:key)"
                    .to_string(),
            );
        }

        let admin_api_key = env::var("GATEWAY_ADMIN_KEY")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());

        let weak = is_weak_secret;

        if !allow_insecure {
            for client in &clients {
                if weak(&client.api_key) {
                    return Err(format!(
                        "API key for client '{}' is weak; \
                         generate one with `openssl rand -hex 32` (or set ALLOW_INSECURE_DEV_KEY=true for local dev only)",
                        client.client_id
                    ));
                }
            }
            if let Some(admin) = &admin_api_key {
                if weak(admin) {
                    return Err(format!(
                        "GATEWAY_ADMIN_KEY must be at least {MIN_SECRET_LEN} characters"
                    ));
                }
            }
        }

        let gateway_api_key = clients
            .iter()
            .find(|c| c.client_id == DEFAULT_CLIENT_ID)
            .or_else(|| clients.first())
            .map(|c| c.api_key.clone())
            .unwrap_or_default();

        Ok(Self {
            gateway_api_key,
            clients,
            admin_api_key,
        })
    }
}

/// Parses `client:key,client:key`. Client ids are restricted to a safe
/// character set because they end up in Redis keys and SQL rows.
pub fn parse_client_keys(spec: &str) -> Result<Vec<ClientCredential>, String> {
    let mut clients: Vec<ClientCredential> = Vec::new();

    for entry in spec.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        let (client_id, api_key) = entry
            .split_once(':')
            .ok_or_else(|| format!("GATEWAY_API_KEYS entry '{entry}' must look like client:key"))?;
        let client_id = client_id.trim();
        let api_key = api_key.trim();

        if client_id.is_empty()
            || client_id.len() > 64
            || !client_id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Err(format!(
                "client id '{client_id}' must be 1-64 characters of letters, digits, '-' or '_'"
            ));
        }
        if api_key.is_empty() {
            return Err(format!("client '{client_id}' has an empty API key"));
        }
        if clients.iter().any(|c| c.client_id == client_id) {
            return Err(format!("client id '{client_id}' is listed twice"));
        }
        if clients.iter().any(|c| c.api_key == api_key) {
            return Err("two clients share the same API key".to_string());
        }

        clients.push(ClientCredential {
            client_id: client_id.to_string(),
            api_key: api_key.to_string(),
        });
    }

    Ok(clients)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multiple_clients() {
        let clients = parse_client_keys("acme:key-one, beta:key-two").unwrap();
        assert_eq!(clients.len(), 2);
        assert_eq!(clients[0].client_id, "acme");
        assert_eq!(clients[1].api_key, "key-two");
    }

    #[test]
    fn rejects_duplicates_and_bad_ids() {
        assert!(parse_client_keys("acme:k1,acme:k2").is_err());
        assert!(parse_client_keys("a:same,b:same").is_err());
        assert!(parse_client_keys("bad id:k1").is_err());
        assert!(parse_client_keys("nocolon").is_err());
        assert!(parse_client_keys("acme:").is_err());
    }

    #[test]
    fn new_creates_default_client() {
        let settings = AppSettings::new("  secret-value  ");
        assert_eq!(settings.clients.len(), 1);
        assert_eq!(settings.clients[0].client_id, DEFAULT_CLIENT_ID);
        assert_eq!(settings.gateway_api_key, "secret-value");
    }

    #[test]
    fn weak_secret_validation_covers_placeholders() {
        assert!(is_weak_secret(""));
        assert!(is_weak_secret("short"));
        assert!(is_weak_secret("replace-with-a-long-random-secret"));
        assert!(is_weak_secret("change-me-please-now-0000"));
        assert!(!is_weak_secret("unit-test-secret-0123456789"));
    }
}
