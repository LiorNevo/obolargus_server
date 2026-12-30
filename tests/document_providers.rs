//! Wiremock contract tests for OmniRoute embedding and rerank clients.

use obolargus_core::documents::embed::EmbeddingProvider;
use obolargus_core::documents::error::DocumentIndexError;
use obolargus_core::documents::rerank::Reranker;
use obolargus_server::document_providers::{OmniRouteEmbeddingProvider, OmniRouteReranker};
use serde_json::json;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn embedding_client_batches_and_sorts_provider_results() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/embeddings"))
        .and(header("authorization", "Bearer secret"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [
                { "index": 1, "embedding": [0.0, 1.0] },
                { "index": 0, "embedding": [1.0, 0.0] }
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;
    let provider = OmniRouteEmbeddingProvider::new(&format!("{}/v1", server.uri()), "secret", 5);
    let vectors = provider
        .embed("model", &["first".to_string(), "second".to_string()])
        .await
        .expect("embeddings");
    assert_eq!(vectors, vec![vec![1.0, 0.0], vec![0.0, 1.0]]);
}

#[tokio::test]
async fn embedding_client_maps_http_and_shape_failures() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/embeddings"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;
    let provider = OmniRouteEmbeddingProvider::new(&format!("{}/v1", server.uri()), "", 5);
    let error = provider
        .embed("model", &["x".to_string()])
        .await
        .expect_err("provider failure");
    assert!(matches!(error, DocumentIndexError::ProviderUnavailable(_)));

    let server2 = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/embeddings"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{ "index": 0, "embedding": [1.0] }]
        })))
        .mount(&server2)
        .await;
    let provider2 = OmniRouteEmbeddingProvider::new(&format!("{}/v1", server2.uri()), "", 5);
    let error = provider2
        .embed("model", &["one".to_string(), "two".to_string()])
        .await
        .expect_err("count mismatch");
    assert!(matches!(error, DocumentIndexError::ProviderBadResponse(_)));
}

#[tokio::test]
async fn reranker_scores_every_passage_and_rejects_missing_indices() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/rerank"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [
                { "index": 1, "relevance_score": 0.9 },
                { "index": 0, "relevance_score": 0.1 }
            ]
        })))
        .mount(&server)
        .await;
    let reranker = OmniRouteReranker::new(&format!("{}/v1", server.uri()), "", 5);
    let scores = reranker
        .rerank("rerank-model", "query", &["a".to_string(), "b".to_string()])
        .await
        .expect("rerank");
    assert_eq!(scores, vec![0.1, 0.9]);

    let server2 = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/rerank"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [{ "index": 0, "score": 0.5 }]
        })))
        .mount(&server2)
        .await;
    let reranker2 = OmniRouteReranker::new(&format!("{}/v1", server2.uri()), "", 5);
    let error = reranker2
        .rerank("m", "q", &["a".to_string(), "b".to_string()])
        .await
        .expect_err("missing index");
    assert!(matches!(error, DocumentIndexError::ProviderBadResponse(_)));
}

#[tokio::test]
async fn embedding_client_sends_configured_dimensions() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/go/embeddings"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{ "index": 0, "embedding": [0.1, 0.2, 0.3] }]
        })))
        .mount(&server)
        .await;
    let provider = OmniRouteEmbeddingProvider::new(&format!("{}/go", server.uri()), "go-key", 5)
        .with_dimensions(3);
    provider
        .embed("qwen3-embedding-8b", &["hello".to_string()])
        .await
        .expect("dimensions request");
    let requests = server.received_requests().await.expect("requests");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).expect("request body");
    assert_eq!(body["dimensions"], 3);
    assert_eq!(body["model"], "qwen3-embedding-8b");
    assert_eq!(
        requests[0]
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok()),
        Some("Bearer go-key")
    );
}
