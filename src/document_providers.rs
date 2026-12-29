//! OmniRoute-backed embedding and reranker clients for document indexing.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use obolargus_core::documents::embed::EmbeddingProvider;
use obolargus_core::documents::error::{DocumentIndexError, DocumentIndexResult};
use obolargus_core::documents::model::{DocumentRuntime, RuntimeConfig};
use obolargus_core::documents::rerank::Reranker;
use serde::Deserialize;
use serde_json::json;

use crate::config::AppConfig;

/// OmniRoute OpenAI-compatible embedding client.
#[derive(Debug, Clone)]
pub struct OmniRouteEmbeddingProvider {
    client: reqwest::Client,
    base_url: String,
    api_key: String,
    timeout: Duration,
}

impl OmniRouteEmbeddingProvider {
    /// Build from base URL/key/timeout.
    pub fn new(base_url: &str, api_key: &str, timeout_seconds: u64) -> Self {
        let timeout = Duration::from_secs(timeout_seconds.clamp(1, 600));
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client,
            base_url: base_url.trim().trim_end_matches('/').to_string(),
            api_key: api_key.trim().to_string(),
            timeout,
        }
    }

    fn endpoint(&self) -> String {
        format!("{}/embeddings", self.base_url)
    }
}

#[derive(Debug, Deserialize)]
struct EmbeddingHttpResponse {
    data: Vec<EmbeddingItem>,
}

#[derive(Debug, Deserialize)]
struct EmbeddingItem {
    #[serde(default)]
    index: Option<usize>,
    embedding: Vec<f32>,
}

#[async_trait]
impl EmbeddingProvider for OmniRouteEmbeddingProvider {
    async fn embed(&self, model: &str, inputs: &[String]) -> DocumentIndexResult<Vec<Vec<f32>>> {
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let mut request = self
            .client
            .post(self.endpoint())
            .timeout(self.timeout)
            .json(&json!({ "model": model, "input": inputs }));
        if !self.api_key.is_empty() {
            request = request.bearer_auth(&self.api_key);
        }
        let response = request.send().await.map_err(|error| {
            DocumentIndexError::ProviderUnavailable(format!("embedding request failed: {error}"))
        })?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(DocumentIndexError::ProviderUnavailable(format!(
                "embedding provider returned {status}: {}",
                body.chars().take(200).collect::<String>()
            )));
        }
        let mut parsed: EmbeddingHttpResponse = response.json().await.map_err(|error| {
            DocumentIndexError::ProviderBadResponse(format!("invalid embedding JSON: {error}"))
        })?;
        if parsed.data.len() != inputs.len() {
            return Err(DocumentIndexError::ProviderBadResponse(format!(
                "expected {} embeddings, received {}",
                inputs.len(),
                parsed.data.len()
            )));
        }
        parsed
            .data
            .sort_by_key(|item| item.index.unwrap_or(usize::MAX));
        if parsed.data.iter().any(|item| item.embedding.is_empty()) {
            return Err(DocumentIndexError::ProviderBadResponse(
                "provider returned an empty embedding".to_string(),
            ));
        }
        Ok(parsed.data.into_iter().map(|item| item.embedding).collect())
    }
}

/// OmniRoute-compatible rerank client.
#[derive(Debug, Clone)]
pub struct OmniRouteReranker {
    client: reqwest::Client,
    base_url: String,
    api_key: String,
    timeout: Duration,
}

impl OmniRouteReranker {
    /// Build from base URL/key/timeout.
    pub fn new(base_url: &str, api_key: &str, timeout_seconds: u64) -> Self {
        let timeout = Duration::from_secs(timeout_seconds.clamp(1, 600));
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client,
            base_url: base_url.trim().trim_end_matches('/').to_string(),
            api_key: api_key.trim().to_string(),
            timeout,
        }
    }

    fn endpoint(&self) -> String {
        format!("{}/rerank", self.base_url)
    }
}

#[derive(Debug, Deserialize)]
struct RerankHttpResponse {
    #[serde(default)]
    results: Vec<RerankItem>,
    #[serde(default)]
    data: Vec<RerankItem>,
}

#[derive(Debug, Deserialize)]
struct RerankItem {
    index: usize,
    #[serde(default)]
    relevance_score: Option<f32>,
    #[serde(default)]
    score: Option<f32>,
}

#[async_trait]
impl Reranker for OmniRouteReranker {
    async fn rerank(
        &self,
        model: &str,
        query: &str,
        passages: &[String],
    ) -> DocumentIndexResult<Vec<f32>> {
        if passages.is_empty() {
            return Ok(Vec::new());
        }
        let mut request = self
            .client
            .post(self.endpoint())
            .timeout(self.timeout)
            .json(&json!({
                "model": model,
                "query": query,
                "documents": passages,
            }));
        if !self.api_key.is_empty() {
            request = request.bearer_auth(&self.api_key);
        }
        let response = request.send().await.map_err(|error| {
            DocumentIndexError::ProviderUnavailable(format!("rerank request failed: {error}"))
        })?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(DocumentIndexError::ProviderUnavailable(format!(
                "rerank provider returned {status}: {}",
                body.chars().take(200).collect::<String>()
            )));
        }
        let parsed: RerankHttpResponse = response.json().await.map_err(|error| {
            DocumentIndexError::ProviderBadResponse(format!("invalid rerank JSON: {error}"))
        })?;
        let items = if parsed.results.is_empty() {
            parsed.data
        } else {
            parsed.results
        };
        let mut scores = vec![0.0f32; passages.len()];
        let mut seen = vec![false; passages.len()];
        for item in items {
            if item.index < scores.len() {
                scores[item.index] = item.relevance_score.or(item.score).unwrap_or(0.0);
                seen[item.index] = true;
            }
        }
        if seen.iter().any(|value| !value) {
            return Err(DocumentIndexError::ProviderBadResponse(
                "rerank response did not score every passage".to_string(),
            ));
        }
        Ok(scores)
    }
}

/// Build the core document runtime from server configuration.
pub fn document_runtime(config: &AppConfig) -> DocumentRuntime {
    let identity = if config.import_age_identity_file.trim().is_empty() {
        String::new()
    } else {
        std::fs::read_to_string(config.import_age_identity_file.trim())
            .map(|value| value.trim().to_string())
            .unwrap_or_default()
    };
    let runtime_config = RuntimeConfig {
        embedding_model: config.document_embedding_model.trim().to_string(),
        embedding_dimensions: config.document_embedding_dimensions,
        embedding_batch_size: config.document_embedding_batch_size.max(1),
        embedding_timeout_seconds: config.document_embedding_timeout_seconds,
        rerank_model: config.document_rerank_model.trim().to_string(),
        search_candidates: config.document_search_candidates.max(1),
        rrf_k: config.document_search_rrf_k.max(1),
        rerank_top: config.document_search_rerank_top.max(1),
        storage_recipient: config.import_age_recipient.trim().to_string(),
        storage_identity: identity,
        search_key: config.document_index_search_key.trim().to_string(),
    };
    let embedder = Arc::new(OmniRouteEmbeddingProvider::new(
        &config.omniroute_base_url,
        &config.omniroute_api_key,
        config.document_embedding_timeout_seconds,
    ));
    let reranker = if runtime_config.rerank_model.is_empty() {
        None
    } else {
        Some(Arc::new(OmniRouteReranker::new(
            &config.omniroute_base_url,
            &config.omniroute_api_key,
            config.document_embedding_timeout_seconds,
        )) as Arc<dyn Reranker>)
    };
    DocumentRuntime {
        embedder,
        reranker,
        config: runtime_config,
    }
}
