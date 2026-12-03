//! TIRAC: Tenant-Isolated, Risk-Aware Caching.
//!
//! Selected with `CACHE_POLICY=tirac` (default `basic` keeps the original
//! behaviour). Three ideas make caching safer:
//!
//! 1. **Eligibility first.** Every request is classified *before* any cache is
//!    touched: `Cacheable`, `ExactOnly` (never fuzzy-matched, e.g. code) or
//!    `NonCacheable` (personal or time-sensitive data). The classifier is
//!    deterministic and its term lists come from environment variables.
//! 2. **Tenant-isolated, keyed keys.** Cache keys are HMAC-SHA256 over the
//!    tenant (taken from the API key, never from the body), a per-tenant
//!    *namespace version*, an optional authorization scope, an optional context
//!    version and the full request. Without the secret nobody can compute or
//!    probe a key, and bumping the namespace instantly orphans everything the
//!    tenant had cached.
//! 3. **Risk-aware thresholds.** Categories such as product/pricing questions
//!    use a stricter similarity threshold and a shorter TTL than general ones.

use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::models::chat::{ChatCompletionRequest, ChatRole};

type HmacSha256 = Hmac<Sha256>;

const MAX_HEADER_VALUE: usize = 128;

pub const DEFAULT_NON_CACHEABLE: &str = "my balance,account balance,my order,order status,my account,\
password,otp,one-time code,ssn,social security,credit card,card number,my salary,my invoice,\
my appointment,my booking,my refund,right now,today's,current balance";
pub const DEFAULT_EXACT_ONLY: &str = "```,def ,fn ,select ,function ,class ,traceback,exception,import ,#include";
pub const DEFAULT_PRODUCT_TERMS: &str =
    "price,pricing,in stock,availability,discount,subscription,shipping,plan";

/// Caller-supplied hints that become part of every key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CacheContext {
    /// Authorization scope (e.g. a role). Different scope, different cache.
    pub scope: Option<String>,
    /// Version of the knowledge the answer depends on (e.g. a doc revision).
    pub context_version: Option<String>,
}

impl CacheContext {
    /// Validates a header value: short, printable ASCII.
    pub fn sanitize(value: &str) -> Result<String, &'static str> {
        let value = value.trim();
        if value.is_empty()
            || value.len() > MAX_HEADER_VALUE
            || !value.chars().all(|c| c.is_ascii_graphic() || c == ' ')
        {
            return Err("x-cache-scope / x-context-version must be 1-128 printable ASCII characters");
        }
        Ok(value.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Eligibility {
    Cacheable,
    ExactOnly,
    NonCacheable,
}

impl Eligibility {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cacheable => "cacheable",
            Self::ExactOnly => "exact_only",
            Self::NonCacheable => "non_cacheable",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Decision {
    pub eligibility: Eligibility,
    pub category: &'static str,
    /// The term that triggered a restriction, if any.
    pub reason: Option<String>,
}

#[derive(Clone)]
pub struct TiracPolicy {
    secret: Vec<u8>,
    non_cacheable: Vec<String>,
    exact_only: Vec<String>,
    product_terms: Vec<String>,
    pub product_threshold: f32,
    pub product_ttl_seconds: u64,
}

#[derive(Clone)]
pub enum CachePolicy {
    Basic,
    Tirac(Box<TiracPolicy>),
}

fn split_terms(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(|term| term.to_lowercase())
        .filter(|term| !term.trim().is_empty())
        .collect()
}

impl TiracPolicy {
    pub fn new(
        secret: &str,
        non_cacheable: &str,
        exact_only: &str,
        product_terms: &str,
        product_threshold: f32,
        product_ttl_seconds: u64,
    ) -> Result<Self, String> {
        if crate::config::settings::is_weak_secret(secret) {
            return Err(
                "CACHE_KEY_HMAC_SECRET must be at least 16 characters and not a placeholder \
                 (generate one with: openssl rand -hex 32)"
                    .to_string(),
            );
        }
        if !(0.5..=1.0).contains(&product_threshold) {
            return Err("TIRAC_PRODUCT_THRESHOLD must be between 0.5 and 1.0".to_string());
        }
        if product_ttl_seconds == 0 {
            return Err("TIRAC_PRODUCT_TTL_SECONDS must be greater than zero".to_string());
        }
        Ok(Self {
            secret: secret.as_bytes().to_vec(),
            non_cacheable: split_terms(non_cacheable),
            exact_only: split_terms(exact_only),
            product_terms: split_terms(product_terms),
            product_threshold,
            product_ttl_seconds,
        })
    }

    /// Deterministic, order-of-severity classification of the whole conversation.
    pub fn classify(&self, request: &ChatCompletionRequest) -> Decision {
        let text: String = request
            .messages
            .iter()
            .map(|m| m.content.to_lowercase())
            .collect::<Vec<_>>()
            .join("\n");

        if let Some(term) = self.non_cacheable.iter().find(|t| text.contains(t.as_str())) {
            return Decision {
                eligibility: Eligibility::NonCacheable,
                category: "sensitive",
                reason: Some(term.clone()),
            };
        }
        if let Some(term) = self.exact_only.iter().find(|t| text.contains(t.as_str())) {
            return Decision {
                eligibility: Eligibility::ExactOnly,
                category: "code",
                reason: Some(term.clone()),
            };
        }
        let last = request
            .messages
            .last()
            .filter(|m| m.role == ChatRole::User)
            .map(|m| m.content.to_lowercase())
            .unwrap_or_default();
        if let Some(term) = self.product_terms.iter().find(|t| last.contains(t.as_str())) {
            return Decision {
                eligibility: Eligibility::Cacheable,
                category: "product",
                reason: Some(term.clone()),
            };
        }
        Decision {
            eligibility: Eligibility::Cacheable,
            category: "general",
            reason: None,
        }
    }

    fn mac(&self, payload: &[u8]) -> String {
        let mut mac = HmacSha256::new_from_slice(&self.secret).expect("HMAC accepts any key size");
        mac.update(payload);
        hex(&mac.finalize().into_bytes())
    }

    /// Redis key of a tenant's namespace counter. The tenant id is hashed so it
    /// never appears in Redis.
    pub fn namespace_key(&self, tenant: &str) -> String {
        let payload = serde_json::to_vec(&("tirac-ns", tenant)).unwrap_or_default();
        format!("tirac:ns:{}", self.mac(&payload))
    }

    /// Exact-cache key. Keeps the `cache:` prefix so the single-flight lock key
    /// derives from it exactly as in basic mode.
    pub fn exact_key(
        &self,
        tenant: &str,
        namespace: u64,
        ctx: &CacheContext,
        request: &ChatCompletionRequest,
    ) -> Result<String, serde_json::Error> {
        let payload = serde_json::to_vec(&(
            "tirac-exact",
            tenant,
            namespace,
            &ctx.scope,
            &ctx.context_version,
            &request.model,
            request.max_tokens,
            request.temperature,
            &request.messages,
        ))?;
        Ok(format!("cache:{}", self.mac(&payload)))
    }

    /// Group key for semantic entries: everything except the last user turn.
    pub fn semantic_context(
        &self,
        tenant: &str,
        namespace: u64,
        ctx: &CacheContext,
        request: &ChatCompletionRequest,
    ) -> Option<String> {
        crate::cache::semantic::query_text(request)?;
        let history = &request.messages[..request.messages.len() - 1];
        let payload = serde_json::to_vec(&(
            "tirac-sem",
            tenant,
            namespace,
            &ctx.scope,
            &ctx.context_version,
            &request.model,
            request.max_tokens,
            request.temperature,
            history,
        ))
        .ok()?;
        Some(format!("sem:idx:{}", self.mac(&payload)))
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::chat::ChatMessageRequest;

    fn policy() -> TiracPolicy {
        TiracPolicy::new(
            "unit-test-secret-0123456789",
            DEFAULT_NON_CACHEABLE,
            DEFAULT_EXACT_ONLY,
            DEFAULT_PRODUCT_TERMS,
            0.97,
            900,
        )
        .unwrap()
    }

    fn req(text: &str) -> ChatCompletionRequest {
        ChatCompletionRequest {
            model: "m".into(),
            messages: vec![ChatMessageRequest {
                role: ChatRole::User,
                content: text.into(),
            }],
            stream: false,
            max_tokens: None,
            temperature: None,
        }
    }

    #[test]
    fn classifies_by_risk() {
        let p = policy();
        assert_eq!(p.classify(&req("What is my balance?")).eligibility, Eligibility::NonCacheable);
        assert_eq!(
            p.classify(&req("What is my account balance please")).eligibility,
            Eligibility::NonCacheable
        );
        assert_eq!(
            p.classify(&req("Explain this: ```let x = 1;```")).eligibility,
            Eligibility::ExactOnly
        );
        let product = p.classify(&req("What is the pricing for the team tier?"));
        assert_eq!((product.eligibility, product.category), (Eligibility::Cacheable, "product"));
        assert_eq!(p.classify(&req("How do I reset a router?")).category, "general");
    }

    #[test]
    fn sensitive_wins_over_code_and_scans_history() {
        let p = policy();
        let mut r = req("hello there friend");
        r.messages.insert(
            0,
            ChatMessageRequest { role: ChatRole::System, content: "User password is x".into() },
        );
        assert_eq!(p.classify(&r).eligibility, Eligibility::NonCacheable);
        assert_eq!(
            p.classify(&req("my order ```code```")).eligibility,
            Eligibility::NonCacheable
        );
    }

    #[test]
    fn keys_depend_on_every_isolation_input() {
        let p = policy();
        let r = req("How do I reset a router?");
        let base = CacheContext::default();
        let k = |t: &str, ns: u64, c: &CacheContext| p.exact_key(t, ns, c, &r).unwrap();
        let reference = k("a", 0, &base);
        assert!(reference.starts_with("cache:"));
        assert_eq!(reference, k("a", 0, &base));
        assert_ne!(reference, k("b", 0, &base));
        assert_ne!(reference, k("a", 1, &base));
        assert_ne!(reference, k("a", 0, &CacheContext { scope: Some("admin".into()), ..base.clone() }));
        assert_ne!(reference, k("a", 0, &CacheContext { context_version: Some("v2".into()), ..base.clone() }));
        let mut other_model = r.clone();
        other_model.model = "n".into();
        assert_ne!(reference, p.exact_key("a", 0, &base, &other_model).unwrap());
    }

    #[test]
    fn different_secret_gives_different_keys_and_tenant_is_hidden() {
        let a = policy();
        let b = TiracPolicy::new("another-secret-9876543210", "", "", "", 0.97, 900).unwrap();
        let r = req("How do I reset a router?");
        let c = CacheContext::default();
        assert_ne!(a.exact_key("t", 0, &c, &r).unwrap(), b.exact_key("t", 0, &c, &r).unwrap());
        assert!(!a.namespace_key("tenant-xyz").contains("tenant-xyz"));
    }

    #[test]
    fn weak_secret_and_bad_values_are_rejected() {
        assert!(TiracPolicy::new("change-me-please-now-0000", "", "", "", 0.97, 900).is_err());
        assert!(TiracPolicy::new("short", "", "", "", 0.97, 900).is_err());
        assert!(TiracPolicy::new("unit-test-secret-0123456789", "", "", "", 0.2, 900).is_err());
        assert!(TiracPolicy::new("unit-test-secret-0123456789", "", "", "", 0.97, 0).is_err());
    }

    #[test]
    fn header_values_are_validated() {
        assert_eq!(CacheContext::sanitize(" role:admin ").unwrap(), "role:admin");
        assert!(CacheContext::sanitize("").is_err());
        assert!(CacheContext::sanitize("bad\nvalue").is_err());
        assert!(CacheContext::sanitize(&"x".repeat(200)).is_err());
    }
}
