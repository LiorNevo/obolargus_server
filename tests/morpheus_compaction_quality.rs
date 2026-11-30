//! SC-003 fact-retention corpus.

use std::collections::HashSet;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::json;
use tower::ServiceExt;
use uuid::Uuid;

use obolargus_core::common::tx_pool;
use obolargus_core::morpheus::persistence;
use obolargus_server::config::AppConfig;
use obolargus_server::{AppState, router};

const FIXTURE_VERSION: &str = "sc-003-v1";
const FACTS: [&str; 6] = [
    "AAPL",
    "Primary",
    "Re-run the Q3 load after the calendar fix",
    "Alpha fund is classified as equity, not debt",
    "portfolio-risk-v2",
    "2026-09-30",
];

fn summary_with_facts() -> String {
    [
        "## Objective",
        "- answer the portfolio review",
        "## Requirements",
        "- preserve durable facts",
        "## Decisions",
        "- Use the `Primary` data source for US equities",
        "## Work State",
        "### Completed",
        "- reviewed AAPL",
        "- corrected classification: Alpha fund is classified as equity, not debt",
        "### Active",
        "- Re-run the Q3 load after the calendar fix",
        "### Blocked",
        "- none",
        "## Next Move",
        "- validate rule `portfolio-risk-v2`",
        "## Relevant Workspace Context",
        "- as of 2026-09-30",
        "## Important Constraints",
        "- do not invent facts",
    ]
    .join("\n")
}

async fn body_json(response: axum::response::Response) -> serde_json::Value {
    serde_json::from_slice(
        &response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes(),
    )
    .expect("json")
}

#[tokio::test]
async fn the_fixed_corpus_retains_at_least_ninety_percent_of_durable_facts() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"content": summary_with_facts()}}]
        })))
        .mount(&provider)
        .await;
    let owner = "quality-owner";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{}/v1", provider.uri()),
        morpheus_actor_id: owner.to_string(),
        morpheus_compaction_keep_tokens: 20,
        ..AppConfig::default()
    };
    let app = router(AppState::new(config, Some(pool.clone())).expect("state"));
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    for index in 0..4 {
        let (_user, agent, turn) = persistence::create_turn(
            &pool,
            owner,
            conversation.id,
            &format!("Question {index}"),
            &format!("quality-{index}"),
        )
        .await
        .expect("turn");
        persistence::set_message_content(&pool, agent.id, "Answer")
            .await
            .expect("content");
        persistence::set_message_status(&pool, agent.id, "complete", None, None)
            .await
            .expect("complete");
        persistence::set_turn_status(&pool, turn.id, "completed", None, None, None)
            .await
            .expect("turn complete");
    }
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{}/compact",
                    conversation.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_compaction_id": FIXTURE_VERSION}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("compact");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let id: Uuid = body_json(response).await["id"]
        .as_str()
        .expect("id")
        .parse()
        .expect("uuid");
    let mut record = None;
    for _ in 0..120 {
        let current = persistence::get_compaction(&pool, id)
            .await
            .expect("record")
            .expect("compaction");
        if current.status == "completed" {
            record = Some(current);
            break;
        }
        if matches!(current.status.as_str(), "failed" | "cancelled") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let record = record.expect("completed checkpoint");
    let summary = record.summary.expect("summary");
    let retained: HashSet<&str> = FACTS
        .iter()
        .copied()
        .filter(|fact| summary.contains(fact))
        .collect();
    assert!(
        retained.len() * 10 >= FACTS.len() * 9,
        "{FIXTURE_VERSION}: retained {retained:?} of {FACTS:?}"
    );
}

#[test]
fn the_fixture_covers_every_required_fact_kind() {
    assert_eq!(FACTS.len(), 6);
    assert!(FACTS.contains(&"AAPL"));
    assert!(FACTS.contains(&"portfolio-risk-v2"));
    assert!(FACTS.contains(&"2026-09-30"));
}
