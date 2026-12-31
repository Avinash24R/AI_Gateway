// preserve the public types and route constants so existing gateway code can continue using them.

pub mod classifier;
pub mod features;
pub mod policy;

use crate::models::chat::ChatCompletionRequest;

use self::classifier::classify;
use self::features::extract_features;
use self::policy::select_model;

pub const AUTO_MODEL: &str = "auto";

pub const ROUTE_EXPLICIT: &str = "explicit";
pub const ROUTE_AUTO_SMALL: &str = "auto_small";
pub const ROUTE_AUTO_LARGE: &str = "auto_large";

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

    pub fn large_threshold(&self) -> u32 {
        self.large_threshold
    }

    pub fn route(&self, request: &ChatCompletionRequest) -> RouteDecision {
        if request.model != AUTO_MODEL {
            return RouteDecision {
                model: request.model.clone(),
                route: ROUTE_EXPLICIT,
                reason: "model chosen by caller".to_string(),
            };
        }

        let features = extract_features(request);
        let classification = classify(&features);
        select_model(self, &classification)
    }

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
