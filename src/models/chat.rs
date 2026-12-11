use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChatCompletionRequest {
    pub model: String,
    pub messages: Vec<ChatMessageRequest>,
    #[serde(default)]
    pub stream: bool,
    pub max_tokens: Option<u32>,
    pub temperature: Option<f32>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChatMessageRequest {
    pub role: ChatRole,
    pub content: String,
}

#[derive(Debug, Deserialize, Clone, Serialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ChatRole {
    System,
    User,
    Assistant,
}

#[derive(Serialize)]
pub struct OllamaChatRequest<'a> {
    pub model: &'a str,
    pub messages: &'a [ChatMessageRequest],
    pub stream: bool,
    /// Forwards `max_tokens` / `temperature`; without this the upstream
    /// ignores the caller's output cap and spends tokens the caller refused.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub options: Option<OllamaOptions>,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct OllamaOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_predict: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f32>,
}

impl OllamaOptions {
    pub fn from_request(request: &ChatCompletionRequest) -> Option<Self> {
        (request.max_tokens.is_some() || request.temperature.is_some()).then(|| Self {
            num_predict: request.max_tokens,
            temperature: request.temperature,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatResponse {
    pub id: String,
    pub object: String,
    pub created: u64,
    pub model: String,
    pub choices: Vec<ChatChoice>,
    pub usage: Usage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatChoice {
    pub index: u32,
    pub message: ChatMessageResponse,
    pub finish_reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessageResponse {
    pub role: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Usage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub total_tokens: u32,
}

/// Request body for OpenAI-compatible servers such as Groq.
#[derive(Serialize)]
pub struct OpenAiChatRequest<'a> {
    pub model: &'a str,
    pub messages: &'a [ChatMessageRequest],
    pub stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f32>,
}

impl<'a> OpenAiChatRequest<'a> {
    /// Translates the gateway's internal request (Ollama-shaped) to OpenAI shape.
    pub fn from_internal(request: &'a OllamaChatRequest<'a>) -> Self {
        Self {
            model: request.model,
            messages: request.messages,
            stream: false,
            max_tokens: request.options.as_ref().and_then(|o| o.num_predict),
            temperature: request.options.as_ref().and_then(|o| o.temperature),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct OpenAiChatResponse {
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub choices: Vec<OpenAiChoice>,
    pub usage: Option<OpenAiUsage>,
}

#[derive(Debug, Deserialize)]
pub struct OpenAiChoice {
    pub message: OpenAiMessage,
    pub finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct OpenAiMessage {
    #[serde(default)]
    pub role: String,
    /// Can be null when a reasoning model spends its whole token cap thinking.
    pub content: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct OpenAiUsage {
    pub prompt_tokens: Option<u32>,
    pub completion_tokens: Option<u32>,
}

impl OpenAiChatResponse {
    /// Converts to the internal shape the rest of the gateway uses.
    pub fn into_internal(self) -> Option<OllamaChatResponse> {
        let choice = self.choices.into_iter().next()?;
        Some(OllamaChatResponse {
            model: self.model,
            message: OllamaMessage {
                role: if choice.message.role.is_empty() {
                    "assistant".to_string()
                } else {
                    choice.message.role
                },
                content: choice.message.content.unwrap_or_default(),
            },
            done: true,
            prompt_eval_count: self.usage.as_ref().and_then(|u| u.prompt_tokens),
            eval_count: self.usage.as_ref().and_then(|u| u.completion_tokens),
            done_reason: choice.finish_reason,
        })
    }
}

#[derive(Debug, Deserialize)]
pub struct OllamaChatResponse {
    pub model: String,
    pub message: OllamaMessage,
    pub done: bool,
    pub prompt_eval_count: Option<u32>,
    pub eval_count: Option<u32>,
    pub done_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct OllamaMessage {
    pub role: String,
    pub content: String,
}

impl ChatCompletionRequest {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.model.trim().is_empty() || self.model.chars().count() > 64 {
            return Err("model must contain 1 to 64 characters");
        }

        if self.messages.len() > 50 || self.messages.is_empty() {
            return Err("must must contain 1 to 50 items");
        }

        for msg in &self.messages {
            let len = msg.content.chars().count();

            if len == 0 || len > 16000 {
                return Err("message content must contain 1 to 16000 characters");
            }
        }

        if let Some(max_tokens) = self.max_tokens {
            if !(1..=2048).contains(&max_tokens) {
                return Err("max_tokens must be between 1 to 2048");
            }
        }

        if let Some(temp) = self.temperature {
            if !temp.is_finite() || !(0.0..=2.0).contains(&temp) {
                return Err("temperature must be between 0.0 and 2.0");
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_request() -> ChatCompletionRequest {
        ChatCompletionRequest {
            model: "llama3.3".to_string(),
            messages: vec![ChatMessageRequest {
                role: ChatRole::User,
                content: "Explain backpressure".to_string(),
            }],
            stream: false,
            max_tokens: Some(256),
            temperature: Some(0.7),
        }
    }

    #[test]
    fn parse_valid_req() {
        let json = r#"{
            "model": "llama3.2",
            "messages": [
                {"role": "user", "content": "Hello, I need to understand Rust borrowing rules."}
            ]
        }"#;

        let req: ChatCompletionRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.model, "llama3.2");
        assert_eq!(req.messages.len(), 1);
        assert_eq!(req.messages[0].role, ChatRole::User);
        assert!(!req.stream);
        assert_eq!(req.max_tokens, None);
        assert_eq!(req.temperature, None);
    }

    #[test]
    fn response_serializes_to_json() {
        let rep = ChatResponse {
            id: "chatcmpl-test".to_string(),
            object: "chat.completion".to_string(),
            created: 1760000000,
            model: "llama3.2".to_string(),
            choices: vec![ChatChoice {
                index: 0,
                message: ChatMessageResponse {
                    role: "assistant".to_string(),
                    content: "Hello, how are you".to_string(),
                },
                finish_reason: "stop".to_string(),
            }],
            usage: Usage {
                prompt_tokens: 10,
                completion_tokens: 5,
                total_tokens: 15,
            },
        };

        let json = serde_json::to_value(&rep).unwrap();
        assert_eq!(json["object"], "chat.completion");
        assert_eq!(
            json["choices"][0]["message"]["content"],
            "Hello, how are you"
        );
        assert_eq!(json["usage"]["total_tokens"], 15);
    }

    #[test]
    fn ollama_options_forward_token_cap_and_temperature() {
        let options = OllamaOptions::from_request(&valid_request()).unwrap();
        assert_eq!(options.num_predict, Some(256));

        let json = serde_json::to_value(&options).unwrap();
        assert_eq!(json["num_predict"], 256);

        let mut bare = valid_request();
        bare.max_tokens = None;
        bare.temperature = None;
        assert!(OllamaOptions::from_request(&bare).is_none());
    }

    #[test]
    fn openai_request_is_translated_from_the_internal_one() {
        let request = valid_request();
        let internal = OllamaChatRequest {
            model: "openai/gpt-oss-20b",
            messages: &request.messages,
            stream: false,
            options: OllamaOptions::from_request(&request),
        };
        let json = serde_json::to_value(OpenAiChatRequest::from_internal(&internal)).unwrap();
        assert_eq!(json["model"], "openai/gpt-oss-20b");
        assert_eq!(json["max_tokens"], 256);
        assert_eq!(json["stream"], false);
        assert_eq!(json["messages"][0]["role"], "user");
        assert!(json.get("options").is_none() && json.get("num_predict").is_none());
    }

    #[test]
    fn openai_response_converts_with_usage_and_null_content() {
        let body = r#"{"id":"x","model":"openai/gpt-oss-20b","choices":[{"index":0,
            "message":{"role":"assistant","content":"hi","reasoning":"thinking"},
            "finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}}"#;
        let r: OpenAiChatResponse = serde_json::from_str(body).unwrap();
        let i = r.into_internal().unwrap();
        assert_eq!(i.message.content, "hi");
        assert_eq!((i.prompt_eval_count, i.eval_count), (Some(7), Some(3)));
        assert_eq!(i.done_reason.as_deref(), Some("stop"));

        let cut = r#"{"model":"m","choices":[{"message":{"role":"assistant","content":null},"finish_reason":"length"}]}"#;
        let i = serde_json::from_str::<OpenAiChatResponse>(cut)
            .unwrap()
            .into_internal()
            .unwrap();
        assert_eq!(i.message.content, "");
        assert_eq!(i.prompt_eval_count, None);

        assert!(
            serde_json::from_str::<OpenAiChatResponse>(r#"{"choices":[]}"#)
                .unwrap()
                .into_internal()
                .is_none()
        );
    }

    #[test]
    fn valid_request_passes_validation() {
        assert!(valid_request().validate().is_ok());
    }

    #[test]
    fn empty_model_fails_validation() {
        let mut req = valid_request();
        req.model = "".to_string();

        assert!(req.validate().is_err());
    }

    #[test]
    fn invalid_role_fails() {
        let json = r#"{
            "model": "llama3.3",
            "messages": [
                {"role": "admin", "content": "Hello"}
            ]
        }"#;

        let res = serde_json::from_str::<ChatCompletionRequest>(json);
        assert!(res.is_err());
    }

    #[test]
    fn zero_max_token() {
        let mut req = valid_request();
        req.max_tokens = Some(0);
        assert!(req.validate().is_err());
    }

    #[test]
    fn excessive_temperature_fails() {
        let mut req = valid_request();
        req.temperature = Some(3.0);
        assert!(req.validate().is_err());
    }
}
