// Extract request features used for model routing.

use crate::models::chat::{ChatCompletionRequest, ChatRole};

#[derive(Debug, Clone, Default)]
pub struct RequestFeatures {
    pub approximate_tokens: usize,
    pub message_count: usize,
    pub instruction_count: usize,
    pub has_code: bool,
    pub has_math: bool,
    pub has_structured_output: bool,
    pub has_multi_part_task: bool,
    pub last_user_message: String,
}

pub fn extract_features(request: &ChatCompletionRequest) -> RequestFeatures {
    let total_chars = request
        .messages
        .iter()
        .map(|message| message.content.chars().count())
        .sum::<usize>();

    let last_user_message = request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == ChatRole::User)
        .map(|message| message.content.clone())
        .unwrap_or_default();

    let text = last_user_message.to_lowercase();

    let approximate_tokens = total_chars / 4;

    let has_code = [
        "```",
        "#include",
        "fn ",
        "def ",
        "class ",
        "function ",
        "impl ",
        "package ",
        "import ",
    ]
    .iter()
    .any(|marker| text.contains(marker));

    let has_math = [
        "equation",
        "derivative",
        "integral",
        "probability",
        "calculate",
        "formula",
        "mathematical proof",
        "solve for",
    ]
    .iter()
    .any(|marker| text.contains(marker));

    let has_structured_output = [
        "return json",
        "output json",
        "json format",
        "as a table",
        "structured output",
        "return xml",
    ]
    .iter()
    .any(|marker| text.contains(marker));

    let instruction_count = [
        " and ",
        " also ",
        " then ",
        " additionally ",
        " finally ",
        " furthermore ",
    ]
    .iter()
    .filter(|marker| text.contains(**marker))
    .count();

    let has_multi_part_task = instruction_count >= 3
        || text.matches('?').count() >= 2
        || text.contains("step by step")
        || text.contains("compare options");

    RequestFeatures {
        approximate_tokens,
        message_count: request.messages.len(),
        instruction_count,
        has_code,
        has_math,
        has_structured_output,
        has_multi_part_task,
        last_user_message,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::chat::{ChatMessageRequest, ChatRole};

    fn request(content: &str) -> ChatCompletionRequest {
        ChatCompletionRequest {
            model: "auto".to_string(),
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
    fn detect_code() {
        let req = request("Fix this code:\n```rust\nfn main() {}\n```");
        let features = extract_features(&req);
        assert!(features.has_code);
    }

    #[test]
    fn detects_math() {
        let req = request("Calculate the derivative of x squared.");
        let features = extract_features(&req);
        assert!(features.has_math);
    }

    #[test]
    fn detects_multiple_questions() {
        let req = request("What is Rust? Why is it fast? How does ownership work?");
        let features = extract_features(&req);
        assert!(features.has_multi_part_task);
    }

    #[test]
    fn detects_stepwise_comparison_as_multi_part() {
        let req = request("Analyze the trade-offs of this design step by step and compare options");
        let features = extract_features(&req);
        assert!(features.has_multi_part_task);
    }

    #[test]
    fn extracts_latest_user_message() {
        let mut req = request("First question");
        req.messages.push(ChatMessageRequest {
            role: ChatRole::User,
            content: "Second question".to_string(),
        });

        let features = extract_features(&req);
        assert_eq!(features.last_user_message, "Second question");
    }
}
