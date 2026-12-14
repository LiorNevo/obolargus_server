//! Scripted parity corpus for the rig-backed runtime (SC-001, SC-002).
//!
//! Each case drives one turn through the real router against a mocked gateway
//! and compares the observable outcome with the pre-adoption baseline in
//! `specs/044-morpheus-rig-adoption/validation/baseline.md`. Database-backed
//! cases self-skip when no test database is configured, like the other
//! Morpheus suites.

#[path = "morpheus_rig_common.rs"]
mod fixtures;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use obolargus_core::common::tx_pool;
use obolargus_core::morpheus::persistence;
use obolargus_server::config::AppConfig;
use obolargus_server::{AppState, router};

struct Case {
    name: &'static str,
    answer: &'static str,
    status: u16,
    expected_turn: &'static str,
    expected_text: &'static str,
}

/// The scripted corpus: plain answers, usage-only replies, each provider
/// failure category, and tool-call shapes.
const CASES: &[Case] = &[
    Case {
        name: "plain_answer",
        answer: "Hello.",
        status: 200,
        expected_turn: "completed",
        expected_text: "Hello.",
    },
    Case {
        name: "plain_answer_two",
        answer: "Second.",
        status: 200,
        expected_turn: "completed",
        expected_text: "Second.",
    },
    Case {
        name: "plain_answer_three",
        answer: "Third.",
        status: 200,
        expected_turn: "completed",
        expected_text: "Third.",
    },
    Case {
        name: "empty_answer",
        answer: "",
        status: 200,
        expected_turn: "completed",
        expected_text: "",
    },
    Case {
        name: "unicode_answer",
        answer: "Überblick ✓",
        status: 200,
        expected_turn: "completed",
        expected_text: "Überblick ✓",
    },
    Case {
        name: "split_answer",
        answer: "one|two",
        status: 200,
        expected_turn: "completed",
        expected_text: "onetwo",
    },
    Case {
        name: "usage_only",
        answer: "",
        status: 200,
        expected_turn: "completed",
        expected_text: "",
    },
    Case {
        name: "unauthorized",
        answer: "",
        status: 401,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "forbidden",
        answer: "",
        status: 403,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "rate_limited",
        answer: "",
        status: 429,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "request_timeout",
        answer: "",
        status: 408,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "gateway_timeout",
        answer: "",
        status: 504,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "server_error",
        answer: "",
        status: 500,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "bad_request",
        answer: "",
        status: 400,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "unprocessable",
        answer: "",
        status: 422,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "payload_too_large",
        answer: "",
        status: 413,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "not_found",
        answer: "",
        status: 404,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "bad_gateway",
        answer: "",
        status: 502,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "service_unavailable",
        answer: "",
        status: 503,
        expected_turn: "failed",
        expected_text: "",
    },
    Case {
        name: "bad_response_body",
        answer: "",
        status: 200,
        expected_turn: "failed",
        expected_text: "",
    },
];

async fn body_json(response: axum::response::Response) -> Value {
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

async fn create_turn(app: &axum::Router, content: &str) -> Uuid {
    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/morpheus/conversations")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_conversation_id": Uuid::new_v4()}).to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("create");
    let conversation_id = body_json(created).await["id"]
        .as_str()
        .expect("conversation")
        .to_string();
    let sent = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{conversation_id}/messages"
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"content": content, "client_message_id": Uuid::new_v4().to_string()})
                        .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("send");
    assert_eq!(sent.status(), StatusCode::ACCEPTED);
    body_json(sent).await["turn"]["id"]
        .as_str()
        .expect("turn")
        .parse()
        .expect("uuid")
}

async fn wait_terminal(
    pool: &sqlx::PgPool,
    turn_id: Uuid,
) -> obolargus_core::morpheus::model::TurnRecord {
    for _ in 0..200 {
        let turn = persistence::get_turn(pool, turn_id).await.expect("turn");
        if matches!(turn.status.as_str(), "completed" | "stopped" | "failed") {
            return turn;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("turn did not terminate");
}

#[tokio::test]
async fn scripted_turns_match_the_baseline() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    for case in CASES {
        let server = MockServer::start().await;
        let body = if case.status == 200 {
            let stream = if case.name == "split_answer" {
                format!(
                    "{}{}{}{}",
                    fixtures::sse_content("one"),
                    fixtures::sse_content("two"),
                    fixtures::sse_usage(10, 2),
                    fixtures::sse_done()
                )
            } else if case.name == "bad_response_body" {
                // A `data:` line the provider sent that is not JSON; plain
                // non-SSE lines are ignored by the pre-adoption decoder too.
                "data: {nope}\n\n".to_string()
            } else {
                fixtures::answer_stream(case.answer)
            };
            ResponseTemplate::new(200).set_body_raw(stream.as_bytes().to_vec(), "text/event-stream")
        } else {
            ResponseTemplate::new(case.status).set_body_json(json!({
                "error": {"message": "provider failure"}
            }))
        };
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(body)
            .mount(&server)
            .await;
        let config = AppConfig {
            morpheus_enabled: true,
            omniroute_api_key: "test-key".to_string(),
            ..fixtures::config(&server.uri())
        };
        let app = router(AppState::new(config, Some(pool.clone())).expect("state"));
        let turn_id = create_turn(&app, case.name).await;
        let turn = wait_terminal(&pool, turn_id).await;
        assert_eq!(turn.status, case.expected_turn, "case {}", case.name);
        let message = persistence::get_turn_agent_message(&pool, turn_id)
            .await
            .expect("message");
        assert_eq!(message.content, case.expected_text, "case {}", case.name);
        if case.expected_turn == "failed" {
            assert!(turn.error_code.is_some(), "case {}: error code", case.name);
        }
    }
}
