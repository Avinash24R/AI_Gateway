use sha2::{Digest, Sha256};

use crate::models::chat::ChatCompletionRequest;

pub fn build_cache_key(
    client_id: &str,
    request: &ChatCompletionRequest,
) -> Result<String, serde_json::Error> {
    let normalized = serde_json::to_vec(&(client_id, request))?;

    let mut hasher = Sha256::new();
    hasher.update(normalized);

    Ok(format!("cache:{:x}", hasher.finalize()))
}

pub fn build_pending_key(cache_key: &str) -> String {
    format!("pending:{}", cache_key.trim_start_matches("cache:"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::chat::{ChatMessageRequest, ChatRole};

    fn request() -> ChatCompletionRequest {
        ChatCompletionRequest {
            model: "llama3.2".to_string(),
            messages: vec![ChatMessageRequest {
                role: ChatRole::User,
                content: "Explain Rust ownership".to_string(),
            }],
            stream: false,
            max_tokens: Some(128),
            temperature: Some(0.7),
        }
    }

    #[test]
    fn identical_request_for_same_client_has_same_key() {
        let first = build_cache_key("client-a", &request()).unwrap();
        let second = build_cache_key("client-a", &request()).unwrap();

        assert_eq!(first, second);
    }

    #[test]
    fn identical_request_for_different_clients_has_different_keys() {
        let first = build_cache_key("client-a", &request()).unwrap();
        let second = build_cache_key("client-b", &request()).unwrap();

        assert_ne!(first, second);
    }

    #[test]
    fn different_request_parameters_have_different_keys() {
        let base = request();

        let mut different_prompt = base.clone();
        different_prompt.messages[0].content = "A different prompt".to_string();

        let mut different_model = base.clone();
        different_model.model = "llama3.3".to_string();

        let mut different_temperature = base.clone();
        different_temperature.temperature = Some(1.2);

        let mut different_token_limit = base.clone();
        different_token_limit.max_tokens = Some(512);

        let base_key = build_cache_key("client-a", &base).unwrap();

        assert_ne!(
            base_key,
            build_cache_key("client-a", &different_prompt).unwrap()
        );
        assert_ne!(
            base_key,
            build_cache_key("client-a", &different_model).unwrap()
        );
        assert_ne!(
            base_key,
            build_cache_key("client-a", &different_temperature).unwrap()
        );
        assert_ne!(
            base_key,
            build_cache_key("client-a", &different_token_limit).unwrap()
        );
    }
}
