//! Cost-aware model routing.
//!
//! A request with `"model": "auto"` is scored for complexity with cheap,
//! deterministic heuristics and sent to the small model unless it looks hard.
//! Any other model name is passed through untouched. If the small model is
//! missing upstream the pipeline escalates to the large one.

use crate::models::chat::{ChatCompletionRequest, ChatRole};

pub const AUTO_MODEL: &str = "auto";

pub const ROUTE_EXPLICIT: &str = "explicit";
pub const ROUTE_AUTO_SMALL: &str = "auto_small";
pub const ROUTE_AUTO_LARGE: &str = "auto_large";

const REASONING_KEYWORDS: &[&str] = &[
    "analyze",
    "analyse",
    "compare",
    "contrast",
    "step by step",
    "step-by-step",
    "explain why",
    "prove",
    "derive",
    "design",
    "architecture",
    "trade-off",
    "tradeoff",
    "evaluate",
    "critique",
    "refactor",
    "optimize",
    "optimise",
    "debug",
    "plan ",
    "strategy",
];

const CODE_MARKERS: &[&str] = &[
    "```",
    "fn ",
    "def ",
    "class ",
    "select ",
    "#include",
    "function ",
];

#[derive(Debug, Clone)]
pub struct ModelRouter {
    small_model: String,
    large_model: String,
    large_threshold: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteDecision {
    pub model: String,
    pub route: &'static str,
    pub reason: String,
}

impl ModelRouter {
    pub fn new(
        small_model: impl Into<String>,
        large_model: impl Into<String>,
        large_threshold: u32,
    ) -> Self {
        Self {
            small_model: small_model.into(),
            large_model: large_model.into(),
            large_threshold: large_threshold.max(1),
        }
    }

    pub fn small_model(&self) -> &str {
        &self.small_model
    }

    pub fn large_model(&self) -> &str {
        &self.large_model
    }

    pub fn route(&self, request: &ChatCompletionRequest) -> RouteDecision {
        if request.model != AUTO_MODEL {
            return RouteDecision {
                model: request.model.clone(),
                route: ROUTE_EXPLICIT,
                reason: "model chosen by caller".to_string(),
            };
        }

        let (score, signals) = complexity(request);
        let summary = if signals.is_empty() {
            format!("score {score}, no complexity signals")
        } else {
            format!("score {score}: {}", signals.join(", "))
        };

        if score >= self.large_threshold {
            RouteDecision {
                model: self.large_model.clone(),
                route: ROUTE_AUTO_LARGE,
                reason: summary,
            }
        } else {
            RouteDecision {
                model: self.small_model.clone(),
                route: ROUTE_AUTO_SMALL,
                reason: summary,
            }
        }
    }

    /// Model to retry on when the routed small model cannot serve the request.
    pub fn escalation_for(&self, decision: &RouteDecision) -> Option<RouteDecision> {
        (decision.route == ROUTE_AUTO_SMALL && self.large_model != self.small_model).then(|| {
            RouteDecision {
                model: self.large_model.clone(),
                route: ROUTE_AUTO_LARGE,
                reason: format!("escalated from {} ({})", self.small_model, decision.reason),
            }
        })
    }
}

/// Returns the complexity score and the signals that contributed to it.
pub fn complexity(request: &ChatCompletionRequest) -> (u32, Vec<&'static str>) {
    let mut score = 0u32;
    let mut signals: Vec<&'static str> = Vec::new();

    let total_chars: usize = request
        .messages
        .iter()
        .map(|message| message.content.chars().count())
        .sum();

    if total_chars > 1500 {
        score += 2;
        signals.push("long prompt");
    } else if total_chars > 600 {
        score += 1;
        signals.push("medium prompt");
    }

    if request.messages.len() > 6 {
        score += 1;
        signals.push("long conversation");
    }

    if request.max_tokens.is_some_and(|max| max > 512) {
        score += 1;
        signals.push("long answer requested");
    }

    let last_user = request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == ChatRole::User)
        .map(|message| message.content.to_lowercase())
        .unwrap_or_default();

    if CODE_MARKERS.iter().any(|marker| last_user.contains(marker)) {
        score += 1;
        signals.push("code");
    }

    // One reasoning word is a mild hint; several together mean a genuinely
    // multi-part task that a small model usually handles badly.
    let reasoning_hits = REASONING_KEYWORDS
        .iter()
        .filter(|keyword| last_user.contains(*keyword))
        .count();
    if reasoning_hits >= 1 {
        score += 2;
        signals.push("reasoning keywords");
    }
    if reasoning_hits >= 2 {
        score += 1;
        signals.push("multi-part reasoning");
    }

    (score, signals)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::chat::ChatMessageRequest;

    fn router() -> ModelRouter {
        ModelRouter::new("small", "large", 3)
    }

    fn request(model: &str, content: &str) -> ChatCompletionRequest {
        ChatCompletionRequest {
            model: model.to_string(),
            messages: vec![ChatMessageRequest {
                role: ChatRole::User,
                content: content.to_string(),
            }],
            stream: false,
            max_tokens: None,
            temperature: None,
        }
    }

    #[test]
    fn explicit_model_is_never_rerouted() {
        let decision = router().route(&request("llama3.2:3b", "Analyze this architecture"));
        assert_eq!(decision.model, "llama3.2:3b");
        assert_eq!(decision.route, ROUTE_EXPLICIT);
    }

    #[test]
    fn simple_question_goes_to_small_model() {
        let decision = router().route(&request("auto", "What is the status of order 1042?"));
        assert_eq!(decision.model, "small");
        assert_eq!(decision.route, ROUTE_AUTO_SMALL);
    }

    #[test]
    fn reasoning_heavy_request_goes_to_large_model() {
        let decision = router().route(&request(
            "auto",
            "Analyze the trade-offs of this design step by step and compare options.",
        ));
        assert_eq!(decision.model, "large");
        assert_eq!(decision.route, ROUTE_AUTO_LARGE);
        assert!(decision.reason.contains("reasoning keywords"));
    }

    #[test]
    fn a_single_reasoning_word_alone_stays_small() {
        let decision = router().route(&request("auto", "Please compare Paris and Rome for me"));
        assert_eq!(decision.route, ROUTE_AUTO_SMALL);
    }

    #[test]
    fn long_prompt_with_code_goes_to_large_model() {
        let content = format!("```rust\nfn main() {{}}\n```\n{}", "x".repeat(1600));
        let decision = router().route(&request("auto", &content));
        assert_eq!(decision.route, ROUTE_AUTO_LARGE);
    }

    #[test]
    fn medium_prompt_alone_stays_small() {
        let decision = router().route(&request("auto", &"word ".repeat(150)));
        assert_eq!(decision.route, ROUTE_AUTO_SMALL);
    }

    #[test]
    fn routing_is_deterministic() {
        let req = request("auto", "Compare these two refactor plans");
        assert_eq!(router().route(&req), router().route(&req));
    }

    #[test]
    fn small_route_can_escalate_but_large_cannot() {
        let router = router();
        let small = router.route(&request("auto", "hi"));
        let escalated = router.escalation_for(&small).expect("small can escalate");
        assert_eq!(escalated.model, "large");

        let large = router.route(&request("auto", "Analyze and compare step by step"));
        assert!(router.escalation_for(&large).is_none());
        let explicit = router.route(&request("custom", "hi"));
        assert!(router.escalation_for(&explicit).is_none());
    }
}
