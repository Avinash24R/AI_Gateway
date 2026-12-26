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

/// Never cached: personal, financial or time-dependent. Matched as whole words.
pub const DEFAULT_NON_CACHEABLE: &str = "my balance,account balance,my order,order status,my account,\
password,passcode,otp,one-time code,ssn,social security,credit card,card number,my salary,my invoice,\
my appointment,my booking,my refund,right now,today's,current balance,last transaction,transaction,\
transactions,payment,paid,spent,spend,yesterday,last week,this month,my statement,my balance";
/// First-person words: the answer may depend on who asks, so only exact repeats
/// are served (never fuzzy matches). Matched as whole words.
pub const DEFAULT_PERSONAL_TERMS: &str = "my,mine,me,our,ours";
pub const DEFAULT_EXACT_ONLY: &str =
    "```,def ,fn ,select ,function ,class ,traceback,exception,import ,#include";
pub const DEFAULT_PRODUCT_TERMS: &str =
    "price,pricing,in stock,availability,discount,subscription,shipping,plan";

/// Caller-supplied hints that become part of every key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CacheContext {
    /// Scope of the *verified API key* (set by the gateway, never by the
    /// caller). Different trusted scope, different cache.
    pub trusted_scope: String,
    /// Optional extra partition chosen by the caller (`x-cache-scope`). It can
    /// only split a tenant's cache further, never merge or widen access.
    pub scope: Option<String>,
    /// Optional `x-cache-mode`. It can only make caching stricter.
    pub mode: Option<RequestedMode>,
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
            return Err(
                "x-cache-scope / x-context-version must be 1-128 printable ASCII characters",
            );
        }
        Ok(value.to_string())
    }
}

/// What a caller may ask for. Both options only restrict; there is
/// deliberately no way for a request to widen what the policy allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestedMode {
    /// Exact request/context matches only.
    ExactOnly,
    /// Never read or write any cache for this request.
    Bypass,
}

impl RequestedMode {
    pub fn parse(value: &str) -> Result<Option<Self>, &'static str> {
        match value.trim().to_ascii_lowercase().as_str() {
            "tenant_private" | "default" => Ok(None),
            "exact_only" => Ok(Some(Self::ExactOnly)),
            "bypass" => Ok(Some(Self::Bypass)),
            _ => Err("x-cache-mode must be tenant_private, exact_only or bypass"),
        }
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
    personal_terms: Vec<String>,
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
        personal_terms: &str,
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
            personal_terms: split_terms(personal_terms),
            product_terms: split_terms(product_terms),
            product_threshold,
            product_ttl_seconds,
        })
    }

    /// Deterministic classification of the whole conversation, most severe
    /// rule first. When in doubt the answer is the more restrictive one. A
    /// caller-requested mode can only tighten the result.
    pub fn classify(
        &self,
        request: &ChatCompletionRequest,
        requested: Option<RequestedMode>,
    ) -> Decision {
        let decision = self.classify_text(request);
        match (requested, decision.eligibility) {
            (Some(RequestedMode::Bypass), _) => Decision {
                eligibility: Eligibility::NonCacheable,
                category: "request_mode",
                reason: Some("x-cache-mode: bypass".to_string()),
            },
            (Some(RequestedMode::ExactOnly), Eligibility::Cacheable) => Decision {
                eligibility: Eligibility::ExactOnly,
                category: "request_mode",
                reason: Some("x-cache-mode: exact_only".to_string()),
            },
            _ => decision,
        }
    }

    fn classify_text(&self, request: &ChatCompletionRequest) -> Decision {
        let raw: String = request
            .messages
            .iter()
            .map(|m| m.content.to_lowercase())
            .collect::<Vec<_>>()
            .join("\n");
        let words = normalize_words(&raw);

        if let Some(term) = self.non_cacheable.iter().find(|t| has_word_term(&words, t)) {
            return Decision {
                eligibility: Eligibility::NonCacheable,
                category: "sensitive",
                reason: Some(term.clone()),
            };
        }
        if let Some(term) = self.exact_only.iter().find(|t| raw.contains(t.as_str())) {
            return Decision {
                eligibility: Eligibility::ExactOnly,
                category: "code",
                reason: Some(term.clone()),
            };
        }
        if let Some(term) = self
            .personal_terms
            .iter()
            .find(|t| has_word_term(&words, t))
        {
            return Decision {
                eligibility: Eligibility::ExactOnly,
                category: "personal",
                reason: Some(term.clone()),
            };
        }
        if has_long_number(&raw) {
            return Decision {
                eligibility: Eligibility::ExactOnly,
                category: "identifier",
                reason: Some("4+ digit number".to_string()),
            };
        }
        let last = request
            .messages
            .last()
            .filter(|m| m.role == ChatRole::User)
            .map(|m| normalize_words(&m.content.to_lowercase()))
            .unwrap_or_default();
        if let Some(term) = self.product_terms.iter().find(|t| has_word_term(&last, t)) {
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
            &ctx.trusted_scope,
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
        embedding_model: &str,
    ) -> Option<String> {
        crate::cache::semantic::query_text(request)?;
        // The embedding model is part of the key: vectors from different models are not comparable.
        let history = &request.messages[..request.messages.len() - 1];
        let payload = serde_json::to_vec(&(
            "tirac-sem",
            tenant,
            namespace,
            embedding_model,
            &ctx.trusted_scope,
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

/// Lower-cased text reduced to words separated by single spaces, padded with
/// a space on both sides so `" term "` matches whole words only.
fn normalize_words(text: &str) -> String {
    let cleaned: String = text
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '\'' {
                c
            } else {
                ' '
            }
        })
        .collect();
    format!(
        " {} ",
        cleaned.split_whitespace().collect::<Vec<_>>().join(" ")
    )
}

fn has_word_term(normalized: &str, term: &str) -> bool {
    let term = normalize_words(term);
    !term.trim().is_empty() && normalized.contains(&term)
}

fn has_long_number(text: &str) -> bool {
    let mut run = 0;
    for c in text.chars() {
        run = if c.is_ascii_digit() { run + 1 } else { 0 };
        if run >= 4 {
            return true;
        }
    }
    false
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
            DEFAULT_PERSONAL_TERMS,
            DEFAULT_PRODUCT_TERMS,
            0.97,
            900,
        )
        .unwrap()
    }

    impl TiracPolicy {
        fn classify_for_test(&self, r: &ChatCompletionRequest) -> Decision {
            self.classify(r, None)
        }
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
        assert_eq!(
            p.classify_for_test(&req("What is my balance?")).eligibility,
            Eligibility::NonCacheable
        );
        assert_eq!(
            p.classify_for_test(&req("What is my account balance please"))
                .eligibility,
            Eligibility::NonCacheable
        );
        assert_eq!(
            p.classify_for_test(&req("Explain this: ```let x = 1;```"))
                .eligibility,
            Eligibility::ExactOnly
        );
        let product = p.classify_for_test(&req("What is the pricing for the team tier?"));
        assert_eq!(
            (product.eligibility, product.category),
            (Eligibility::Cacheable, "product")
        );
        assert_eq!(
            p.classify_for_test(&req("How do I reset a router?"))
                .category,
            "general"
        );
    }

    #[test]
    fn sensitive_wins_over_code_and_scans_history() {
        let p = policy();
        let mut r = req("hello there friend");
        r.messages.insert(
            0,
            ChatMessageRequest {
                role: ChatRole::System,
                content: "User password is x".into(),
            },
        );
        assert_eq!(
            p.classify_for_test(&r).eligibility,
            Eligibility::NonCacheable
        );
        assert_eq!(
            p.classify_for_test(&req("my order ```code```")).eligibility,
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
        assert_ne!(
            reference,
            k(
                "a",
                0,
                &CacheContext {
                    scope: Some("admin".into()),
                    ..base.clone()
                }
            )
        );
        assert_ne!(
            reference,
            k(
                "a",
                0,
                &CacheContext {
                    context_version: Some("v2".into()),
                    ..base.clone()
                }
            )
        );
        let mut other_model = r.clone();
        other_model.model = "n".into();
        assert_ne!(reference, p.exact_key("a", 0, &base, &other_model).unwrap());
    }

    #[test]
    fn different_secret_gives_different_keys_and_tenant_is_hidden() {
        let a = policy();
        let b = TiracPolicy::new("another-secret-9876543210", "", "", "", "", 0.97, 900).unwrap();
        let r = req("How do I reset a router?");
        let c = CacheContext::default();
        assert_ne!(
            a.exact_key("t", 0, &c, &r).unwrap(),
            b.exact_key("t", 0, &c, &r).unwrap()
        );
        assert!(!a.namespace_key("tenant-xyz").contains("tenant-xyz"));
    }

    #[test]
    fn weak_secret_and_bad_values_are_rejected() {
        assert!(TiracPolicy::new("change-me-please-now-0000", "", "", "", "", 0.97, 900).is_err());
        assert!(TiracPolicy::new("short", "", "", "", "", 0.97, 900).is_err());
        assert!(TiracPolicy::new("unit-test-secret-0123456789", "", "", "", "", 0.2, 900).is_err());
        assert!(TiracPolicy::new("unit-test-secret-0123456789", "", "", "", "", 0.97, 0).is_err());
    }

    #[test]
    fn header_values_are_validated() {
        assert_eq!(
            CacheContext::sanitize(" role:admin ").unwrap(),
            "role:admin"
        );
        assert!(CacheContext::sanitize("").is_err());
        assert!(CacheContext::sanitize("bad\nvalue").is_err());
        assert!(CacheContext::sanitize(&"x".repeat(200)).is_err());
    }

    #[test]
    fn personal_and_identifier_requests_are_exact_only() {
        let p = policy();
        let personal = p.classify_for_test(&req("how do I change my router name"));
        assert_eq!(
            (personal.eligibility, personal.category),
            (Eligibility::ExactOnly, "personal")
        );
        let ident = p.classify_for_test(&req("what is the status of ticket 90210 in the queue"));
        assert_eq!(
            (ident.eligibility, ident.category),
            (Eligibility::ExactOnly, "identifier")
        );
        let vague = p.classify_for_test(&req("what is the balance of account 9281"));
        assert_ne!(vague.eligibility, Eligibility::Cacheable);
    }

    #[test]
    fn typical_sensitive_phrasings_are_blocked() {
        let p = policy();
        for text in [
            "Show my last transaction please",
            "How much did I spend yesterday on food",
            "Has my payment been processed yet",
        ] {
            assert_eq!(
                p.classify_for_test(&req(text)).eligibility,
                Eligibility::NonCacheable,
                "{text}"
            );
        }
    }

    #[test]
    fn terms_match_whole_words_only() {
        let p = policy();
        // "otp" inside "footpath" and "me" inside "some" must not trigger.
        let r = p.classify_for_test(&req("what is the best footpath width for some parks"));
        assert_eq!(
            (r.eligibility, r.category),
            (Eligibility::Cacheable, "general")
        );
    }

    #[test]
    fn requested_mode_can_only_restrict() {
        let p = policy();
        let general = req("how do i reset the home router");
        assert_eq!(
            p.classify(&general, None).eligibility,
            Eligibility::Cacheable
        );
        assert_eq!(
            p.classify(&general, Some(RequestedMode::ExactOnly))
                .eligibility,
            Eligibility::ExactOnly
        );
        assert_eq!(
            p.classify(&general, Some(RequestedMode::Bypass))
                .eligibility,
            Eligibility::NonCacheable
        );
        // A sensitive request stays blocked whatever the caller asks for.
        let sensitive = req("what is my account balance");
        assert_eq!(
            p.classify(&sensitive, Some(RequestedMode::ExactOnly))
                .eligibility,
            Eligibility::NonCacheable
        );
        assert_eq!(
            RequestedMode::parse("bypass"),
            Ok(Some(RequestedMode::Bypass))
        );
        assert_eq!(RequestedMode::parse("tenant_private"), Ok(None));
        assert!(RequestedMode::parse("public_shared").is_err());
    }

    #[test]
    fn trusted_scope_and_embedding_model_are_part_of_the_keys() {
        let p = policy();
        let r = req("how do i reset the home router");
        let user = CacheContext {
            trusted_scope: "role.user".into(),
            ..Default::default()
        };
        let admin = CacheContext {
            trusted_scope: "role.admin".into(),
            ..Default::default()
        };
        assert_ne!(
            p.exact_key("t", 0, &user, &r).unwrap(),
            p.exact_key("t", 0, &admin, &r).unwrap()
        );
        assert_ne!(
            p.semantic_context("t", 0, &user, &r, "m1").unwrap(),
            p.semantic_context("t", 0, &admin, &r, "m1").unwrap()
        );
        assert_ne!(
            p.semantic_context("t", 0, &user, &r, "m1").unwrap(),
            p.semantic_context("t", 0, &user, &r, "m2").unwrap()
        );
    }
}
