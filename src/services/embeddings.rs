use std::time::Duration;

use reqwest::Client;
use serde::{Deserialize, Serialize};

/// Thin client for Ollama's `/api/embed` endpoint. Used only by the semantic
/// cache, so failures are reported to the caller and never block a request.
#[derive(Clone)]
pub struct Embedder {
    client: Client,
    base_url: String,
    model: String,
}

#[derive(Serialize)]
struct EmbedRequest<'a> {
    model: &'a str,
    input: &'a str,
}

#[derive(Deserialize)]
struct EmbedResponse {
    embeddings: Vec<Vec<f32>>,
}

impl Embedder {
    /// Name of the embedding model. Part of the semantic cache key.
    pub fn model(&self) -> &str {
        &self.model
    }

    /// `upstream` supplies the base URL and, for Ollama Cloud, the bearer key.
    pub fn new(
        upstream: &crate::services::upstream::UpstreamConfig,
        model: impl Into<String>,
    ) -> Result<Self, String> {
        let client = upstream.client(Duration::from_secs(3), Duration::from_secs(8))?;

        Ok(Self {
            client,
            base_url: upstream.base_url.clone(),
            model: model.into(),
        })
    }

    pub async fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
        let response = self
            .client
            .post(format!("{}/api/embed", self.base_url))
            .json(&EmbedRequest {
                model: &self.model,
                input: text,
            })
            .send()
            .await
            .map_err(|error| format!("embedding request failed: {error}"))?;

        if !response.status().is_success() {
            return Err(format!("embedding model returned {}", response.status()));
        }

        response
            .json::<EmbedResponse>()
            .await
            .map_err(|error| format!("embedding response was invalid: {error}"))?
            .embeddings
            .into_iter()
            .next()
            .ok_or_else(|| "embedding response was empty".to_string())
    }
}
