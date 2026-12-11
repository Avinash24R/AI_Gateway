//! Connection settings for the model server: a local Ollama, or Ollama Cloud
//! (`https://ollama.com`) with an API key sent as a bearer token.
//!
//! The key is read once from `OLLAMA_API_KEY`, is marked sensitive (reqwest
//! never prints it in debug output) and is never logged or put in an error.

use std::time::Duration;

use reqwest::{
    Client,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
    redirect::Policy,
};

const MAX_KEY_LEN: usize = 512;

/// Which kind of model server the gateway talks to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provider {
    /// Ollama's native API (`/api/chat`): local server or Ollama Cloud.
    Ollama,
    /// Groq's OpenAI-compatible API (`/openai/v1/chat/completions`).
    Groq,
}

impl Provider {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "ollama" => Ok(Self::Ollama),
            "groq" => Ok(Self::Groq),
            _ => Err("LLM_PROVIDER must be \"groq\" or \"ollama\"".to_string()),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Ollama => "ollama",
            Self::Groq => "groq",
        }
    }

    pub fn default_base_url(self) -> &'static str {
        match self {
            Self::Ollama => "http://localhost:11434",
            Self::Groq => "https://api.groq.com",
        }
    }

    /// Path of the chat endpoint, appended to the base URL.
    pub fn chat_path(self) -> &'static str {
        match self {
            Self::Ollama => "/api/chat",
            Self::Groq => "/openai/v1/chat/completions",
        }
    }

    /// Groq has no embeddings endpoint, so the semantic cache cannot use it.
    pub fn supports_embeddings(self) -> bool {
        matches!(self, Self::Ollama)
    }
}

fn env_nonempty(name: &str) -> Option<String> {
    // get_optional_env also loads a local .env file when one exists.
    let value = crate::config::get_optional_env(name, "");
    let value = value.trim();
    (!value.is_empty()).then(|| value.to_string())
}

/// Provider from `LLM_PROVIDER` (default `ollama`, so old setups keep working).
pub fn provider_from_env() -> Result<Provider, String> {
    Provider::parse(&env_nonempty("LLM_PROVIDER").unwrap_or_default())
}

/// Base URL: `LLM_BASE_URL`, else (Ollama only) the legacy `OLLAMA_BASE_URL`,
/// else the provider's default. Empty values count as unset.
pub fn base_url_from_env(provider: Provider) -> String {
    env_nonempty("LLM_BASE_URL")
        .or_else(|| {
            (provider == Provider::Ollama)
                .then(|| env_nonempty("OLLAMA_BASE_URL"))
                .flatten()
        })
        .unwrap_or_else(|| provider.default_base_url().to_string())
}

/// API key: `LLM_API_KEY`, else the provider's own variable
/// (`GROQ_API_KEY` or the legacy `OLLAMA_API_KEY`).
pub fn api_key_from_env(provider: Provider) -> Option<String> {
    env_nonempty("LLM_API_KEY").or_else(|| match provider {
        Provider::Groq => env_nonempty("GROQ_API_KEY"),
        Provider::Ollama => env_nonempty("OLLAMA_API_KEY"),
    })
}

/// Validated, normalised upstream settings.
#[derive(Clone)]
pub struct UpstreamConfig {
    pub provider: Provider,
    pub base_url: String,
    api_key: Option<String>,
}

impl std::fmt::Debug for UpstreamConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpstreamConfig")
            .field("provider", &self.provider.name())
            .field("base_url", &self.base_url)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// Splits `scheme://host[:port]/...` into (scheme, host). No new dependency.
fn scheme_and_host(url: &str) -> Option<(&str, String)> {
    let (scheme, rest) = url.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    if authority.contains('@') {
        return None; // credentials in a URL would end up in logs
    }
    let host = if let Some(stripped) = authority.strip_prefix('[') {
        stripped.split(']').next()?.to_string()
    } else {
        authority.split(':').next()?.to_string()
    };
    if host.is_empty() {
        return None;
    }
    Some((scheme, host.to_ascii_lowercase()))
}

fn is_loopback(host: &str) -> bool {
    host == "localhost" || host == "::1" || host == "127.0.0.1" || host.starts_with("127.")
}

fn is_hosted_service(host: &str) -> bool {
    ["ollama.com", "groq.com"]
        .iter()
        .any(|d| host == *d || host.ends_with(&format!(".{d}")))
}

impl UpstreamConfig {
    /// Ollama (local or cloud). Kept for callers and tests that predate providers.
    pub fn new(base_url: &str, api_key: Option<&str>) -> Result<Self, String> {
        Self::with_provider(Provider::Ollama, base_url, api_key)
    }

    /// Validates the URL and key. Error messages never contain the key.
    pub fn with_provider(
        provider: Provider,
        base_url: &str,
        api_key: Option<&str>,
    ) -> Result<Self, String> {
        let base_url = base_url.trim().trim_end_matches('/').to_string();
        let (scheme, host) = scheme_and_host(&base_url).ok_or_else(|| {
            "OLLAMA_BASE_URL must look like http(s)://host[:port] with no credentials inside"
                .to_string()
        })?;
        if scheme != "http" && scheme != "https" {
            return Err("LLM_BASE_URL must start with http:// or https://".to_string());
        }

        let api_key = api_key.map(str::trim).filter(|k| !k.is_empty());
        if let Some(key) = api_key {
            if key.len() > MAX_KEY_LEN || !key.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(
                    "the API key must be printable ASCII without spaces (check for a stray quote or newline)"
                        .to_string(),
                );
            }
            if scheme == "http" && !is_loopback(&host) {
                return Err(
                    "the API key would be sent in clear text: use an https:// LLM_BASE_URL (loopback http is allowed)"
                        .to_string(),
                );
            }
        } else if is_hosted_service(&host) || provider == Provider::Groq {
            return Err(match provider {
                Provider::Groq => {
                    "LLM_PROVIDER=groq requires an API key: set GROQ_API_KEY (create one at console.groq.com/keys)"
                }
                Provider::Ollama => {
                    "LLM_BASE_URL points at Ollama Cloud, which requires OLLAMA_API_KEY (create one at ollama.com/settings/keys)"
                }
            }
            .to_string());
        }

        Ok(Self {
            provider,
            base_url,
            api_key: api_key.map(str::to_string),
        })
    }

    /// Full chat endpoint URL for this provider.
    pub fn chat_url(&self) -> String {
        format!("{}{}", self.base_url, self.provider.chat_path())
    }

    /// Reads provider, URL and key from the environment (see `*_from_env`).
    pub fn from_env() -> Result<Self, String> {
        let provider = provider_from_env()?;
        Self::with_provider(
            provider,
            &base_url_from_env(provider),
            api_key_from_env(provider).as_deref(),
        )
    }

    pub fn uses_api_key(&self) -> bool {
        self.api_key.is_some()
    }

    /// Default headers for every upstream request (the bearer token, marked
    /// sensitive so it is excluded from debug output).
    pub fn headers(&self) -> Result<HeaderMap, String> {
        let mut headers = HeaderMap::new();
        if let Some(key) = &self.api_key {
            let mut value = HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| {
                "OLLAMA_API_KEY contains characters not allowed in a header".to_string()
            })?;
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
        }
        Ok(headers)
    }

    /// HTTP client for upstream calls. Redirects are disabled so the key can
    /// never be forwarded to another host.
    pub fn client(&self, connect: Duration, total: Duration) -> Result<Client, String> {
        Client::builder()
            .connect_timeout(connect)
            .timeout(total)
            .redirect(Policy::none())
            .default_headers(self.headers()?)
            .build()
            .map_err(|_| "failed to build the upstream HTTP client".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_http_without_key_is_fine() {
        let c = UpstreamConfig::new("http://localhost:11434/", None).unwrap();
        assert_eq!(c.base_url, "http://localhost:11434");
        assert!(!c.uses_api_key());
        assert!(c.headers().unwrap().is_empty());
    }

    #[test]
    fn cloud_without_key_is_refused() {
        let err = UpstreamConfig::new("https://ollama.com", None).unwrap_err();
        assert!(err.contains("OLLAMA_API_KEY"));
        assert!(UpstreamConfig::new("https://ollama.com", Some("  ")).is_err());
    }

    #[test]
    fn cloud_with_key_sends_a_sensitive_bearer_header() {
        let c = UpstreamConfig::new("https://ollama.com/", Some("abc123.secret")).unwrap();
        assert_eq!(c.base_url, "https://ollama.com");
        let headers = c.headers().unwrap();
        let value = headers.get(AUTHORIZATION).unwrap();
        assert!(value.is_sensitive());
        assert_eq!(value.to_str().unwrap(), "Bearer abc123.secret");
    }

    #[test]
    fn key_is_never_sent_over_remote_plain_http() {
        let err =
            UpstreamConfig::new("http://203.0.113.5:11434", Some("abc123.secret")).unwrap_err();
        assert!(err.contains("clear text"));
        assert!(!err.contains("abc123"));
        // loopback is allowed (local reverse proxy, tests)
        assert!(UpstreamConfig::new("http://127.0.0.1:9", Some("abc123.secret")).is_ok());
    }

    #[test]
    fn bad_urls_and_keys_are_rejected_without_echoing_the_key() {
        assert!(UpstreamConfig::new("ollama.com", Some("k")).is_err());
        assert!(UpstreamConfig::new("ftp://ollama.com", Some("k")).is_err());
        assert!(UpstreamConfig::new("https://user:pw@ollama.com", Some("k")).is_err());
        let err = UpstreamConfig::new("https://ollama.com", Some("has space")).unwrap_err();
        assert!(!err.contains("has space"));
        assert!(UpstreamConfig::new("https://ollama.com", Some("quote\"d")).is_ok()); // printable; server decides
        assert!(UpstreamConfig::new("https://ollama.com", Some("new\nline")).is_err());
    }

    #[test]
    fn debug_output_hides_the_key() {
        let c = UpstreamConfig::new("https://ollama.com", Some("topsecretvalue")).unwrap();
        let shown = format!("{c:?}");
        assert!(!shown.contains("topsecretvalue"));
        assert!(shown.contains("redacted"));
    }

    #[test]
    fn host_detection_handles_ports_paths_and_case() {
        assert_eq!(
            scheme_and_host("https://API.Ollama.com:443/x").unwrap().1,
            "api.ollama.com"
        );
        assert!(is_hosted_service("api.ollama.com") && is_hosted_service("api.groq.com"));
        assert!(!is_hosted_service("notollama.com") && !is_hosted_service("notgroq.com"));
        assert!(is_loopback("127.0.0.1") && is_loopback("localhost") && !is_loopback("10.0.0.1"));
    }

    #[test]
    fn provider_parsing_and_paths() {
        assert_eq!(Provider::parse("").unwrap(), Provider::Ollama);
        assert_eq!(Provider::parse(" Groq ").unwrap(), Provider::Groq);
        assert!(Provider::parse("openai").is_err());
        assert_eq!(Provider::Ollama.chat_path(), "/api/chat");
        assert_eq!(Provider::Groq.chat_path(), "/openai/v1/chat/completions");
        assert!(Provider::Ollama.supports_embeddings());
        assert!(!Provider::Groq.supports_embeddings());
    }

    #[test]
    fn groq_requires_a_key_and_https() {
        let err = UpstreamConfig::with_provider(Provider::Groq, "https://api.groq.com", None)
            .unwrap_err();
        assert!(err.contains("GROQ_API_KEY"));
        // Even a custom URL needs a key when the provider is Groq.
        assert!(
            UpstreamConfig::with_provider(Provider::Groq, "https://proxy.example.net", None)
                .is_err()
        );
        let err = UpstreamConfig::with_provider(
            Provider::Groq,
            "http://203.0.113.5",
            Some("gsk_abcdef123456"),
        )
        .unwrap_err();
        assert!(err.contains("clear text") && !err.contains("gsk_"));
        let ok = UpstreamConfig::with_provider(
            Provider::Groq,
            "https://api.groq.com/",
            Some("gsk_abcdef123456"),
        )
        .unwrap();
        assert_eq!(
            ok.chat_url(),
            "https://api.groq.com/openai/v1/chat/completions"
        );
        assert!(
            ok.headers()
                .unwrap()
                .get(AUTHORIZATION)
                .unwrap()
                .is_sensitive()
        );
    }

    #[test]
    fn ollama_chat_url_is_unchanged() {
        let c = UpstreamConfig::new("http://localhost:11434", None).unwrap();
        assert_eq!(c.chat_url(), "http://localhost:11434/api/chat");
    }
}
