// Receives a classification and decides which model to use.

use crate::router::classifier::Classification;

use super::{ModelRouter, ROUTE_AUTO_LARGE, ROUTE_AUTO_SMALL, RouteDecision};

pub fn select_model(router: &ModelRouter, classification: &Classification) -> RouteDecision {
    let use_large = classification.score >= router.large_threshold();

    let summary = if classification.signals.is_empty() {
        format!(
            "task {:?}, complexity {:?}, score {}",
            classification.task_type, classification.complexity, classification.score
        )
    } else {
        format!(
            "task {:?}, complexity {:?}, score {}. {}",
            classification.task_type,
            classification.complexity,
            classification.score,
            classification.signals.join(", ")
        )
    };

    if use_large {
        RouteDecision {
            model: router.large_model().to_string(),
            route: ROUTE_AUTO_LARGE,
            reason: summary,
        }
    } else {
        RouteDecision {
            model: router.small_model().to_string(),
            route: ROUTE_AUTO_SMALL,
            reason: summary,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        models::chat::{ChatCompletionRequest, ChatMessageRequest, ChatRole},
        router::classifier::{Classification, Complexity, TaskType},
    };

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
    fn simple_task_uses_small_model() {
        let router = ModelRouter::new("small", "large", 3);
        let classification = Classification {
            task_type: TaskType::General,
            complexity: Complexity::Simple,
            score: 0,
            signals: vec![],
        };

        let decision = select_model(&router, &classification);
        assert_eq!(decision.model, "small");
        assert_eq!(decision.route, ROUTE_AUTO_SMALL);
    }

    #[test]
    fn complex_task_uses_large_model() {
        let router = ModelRouter::new("small", "large", 3);
        let classification = Classification {
            task_type: TaskType::Coding,
            complexity: Complexity::Complex,
            score: 4,
            signals: vec!["code detected", "multiple reasoning indicators"],
        };

        let decision = select_model(&router, &classification);
        assert_eq!(decision.model, "large");
        assert_eq!(decision.route, ROUTE_AUTO_LARGE);
    }

    #[test]
    fn threshold_is_respected() {
        let router = ModelRouter::new("small", "large", 5);
        let classification = Classification {
            task_type: TaskType::General,
            complexity: Complexity::Moderate,
            score: 4,
            signals: vec![],
        };

        let decision = select_model(&router, &classification);

        assert_eq!(decision.model, "small");
    }

    #[test]
    fn long_prompt_with_code_goes_to_large_model() {
        let content = format!(
            "```rust\nfn main() {{}}\n```\n{}",
            "application error ".repeat(4000)
        );

        let decision = router().route(&request("auto", &content));

        assert_eq!(decision.route, ROUTE_AUTO_LARGE);
    }

    #[test]
    fn very_long_plain_prompt_goes_to_large_model() {
        let content = "x".repeat(9000);
        let decision = router().route(&request("auto", &content));
        assert_eq!(decision.route, ROUTE_AUTO_LARGE);
    }
}
