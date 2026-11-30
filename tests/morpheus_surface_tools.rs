//! Surface tool error and update branches.

use serde_json::json;
use uuid::Uuid;

use obolargus_core::common::tx_pool;
use obolargus_core::morpheus::persistence;
use obolargus_server::AppState;
use obolargus_server::config::AppConfig;
use obolargus_server::morpheus::surfaces;

async fn setup(
    pool: &sqlx::PgPool,
    enabled: bool,
) -> (AppState, obolargus_core::morpheus::model::TurnRecord) {
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        morpheus_actor_id: "surface-tools-owner".to_string(),
        morpheus_surfaces_enabled: enabled,
        ..AppConfig::default()
    };
    let state = AppState::new(config, Some(pool.clone())).expect("state");
    let conversation =
        persistence::create_conversation(pool, "surface-tools-owner", Uuid::new_v4())
            .await
            .expect("conversation");
    let (_user, _agent, turn) = persistence::create_turn(
        pool,
        "surface-tools-owner",
        conversation.id,
        "Render",
        "surface-tools-message",
    )
    .await
    .expect("turn");
    (state, turn)
}

#[tokio::test]
async fn disabled_and_unknown_surface_tools_return_bounded_errors() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let (state, turn) = setup(&pool, false).await;
    let disabled = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-disabled",
        "ui.render_surface",
        &json!({}),
    )
    .await
    .expect("disabled");
    assert!(disabled.contains("surfaces_disabled"), "{disabled}");

    let (state, turn) = setup(&pool, true).await;
    let unknown = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-unknown",
        "ui.no_such_tool",
        &json!({}),
    )
    .await
    .expect("unknown");
    assert!(unknown.contains("invalid_surface"), "{unknown}");

    assert!(surfaces::classify("ui.render_surface").is_some());
    assert!(surfaces::classify("ui.describe_component").is_some());
    assert!(surfaces::classify("ui.remove_surface").is_some());
    assert!(surfaces::classify("assets.search").is_none());
    assert!(!surfaces::prompt_block(&state.morpheus.surfaces).is_empty());
}

#[tokio::test]
async fn describe_and_remove_report_validation_errors() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let (state, turn) = setup(&pool, true).await;
    let bad_describe = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-describe",
        "ui.describe_component",
        &json!({"type": "NotAComponent"}),
    )
    .await
    .expect("describe");
    assert!(bad_describe.contains("invalid_surface"), "{bad_describe}");

    let missing_id = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-remove-missing-id",
        "ui.remove_surface",
        &json!({}),
    )
    .await
    .expect("missing id");
    assert!(missing_id.contains("invalid_surface"), "{missing_id}");

    let unknown_id = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-remove-unknown",
        "ui.remove_surface",
        &json!({"surface_id": Uuid::new_v4()}),
    )
    .await
    .expect("unknown");
    assert!(unknown_id.contains("surface_not_found"), "{unknown_id}");
}

#[tokio::test]
async fn render_update_and_remove_round_trip() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let (state, turn) = setup(&pool, true).await;
    let invalid_render = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-render-invalid",
        "ui.render_surface",
        &json!({"title": "Bad", "components": []}),
    )
    .await
    .expect("invalid render");
    assert!(invalid_render.contains("error"), "{invalid_render}");

    let arguments = json!({
        "key": "unit",
        "title": "Unit surface",
        "components": [
            {"id": "root", "type": "SurfaceCard", "props": {"title": "Unit"}}
        ],
        "data": {}
    });
    let rendered = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-render",
        "ui.render_surface",
        &arguments,
    )
    .await
    .expect("render");
    assert!(rendered.contains("\"ok\":true"), "{rendered}");

    let surface =
        obolargus_core::morpheus::surface_persistence::list_surfaces_for_turn(&pool, turn.id)
            .await
            .expect("surfaces")
            .into_iter()
            .next()
            .expect("surface");
    let unavailable = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-update-other",
        "ui.render_surface",
        &json!({
            "surface_id": Uuid::new_v4(),
            "key": "unit",
            "title": "Unit surface",
            "components": [{"id": "root", "type": "SurfaceCard"}],
            "data": {}
        }),
    )
    .await
    .expect("update other");
    assert!(unavailable.contains("surface_unavailable"), "{unavailable}");

    let removed = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-remove",
        "ui.remove_surface",
        &json!({"surface_id": surface.id}),
    )
    .await
    .expect("remove");
    assert!(removed.contains("\"ok\":true"), "{removed}");

    let withdrawn = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-update-withdrawn",
        "ui.render_surface",
        &json!({
            "surface_id": surface.id,
            "key": "unit",
            "title": "Unit surface",
            "components": [{"id": "root", "type": "SurfaceCard"}],
            "data": {}
        }),
    )
    .await
    .expect("withdrawn");
    assert!(withdrawn.contains("surface_unavailable"), "{withdrawn}");
}

#[tokio::test]
async fn describe_valid_components_and_turn_limits() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let (state, turn) = setup(&pool, true).await;
    let described = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-describe-valid",
        "ui.describe_component",
        &json!({"type": "SurfaceCard"}),
    )
    .await
    .expect("describe");
    assert!(described.contains("\"ok\":true"), "{described}");
    assert!(described.contains("SurfaceCard"), "{described}");

    let limited = AppState::new(
        AppConfig {
            morpheus_enabled: true,
            omniroute_api_key: "test-key".to_string(),
            morpheus_actor_id: "surface-tools-owner".to_string(),
            morpheus_surface_max_per_turn: 1,
            ..AppConfig::default()
        },
        Some(pool.clone()),
    )
    .expect("state");
    let arguments = json!({
        "key": "limit",
        "title": "Limit",
        "components": [{"id": "root", "type": "SurfaceCard"}],
        "data": {}
    });
    let first = surfaces::handle(
        &limited,
        &pool,
        &turn,
        "call-limit-1",
        "ui.render_surface",
        &arguments,
    )
    .await
    .expect("first");
    assert!(first.contains("\"ok\":true"), "{first}");
    let second = surfaces::handle(
        &limited,
        &pool,
        &turn,
        "call-limit-2",
        "ui.render_surface",
        &arguments,
    )
    .await
    .expect("second");
    assert!(second.contains("surface"), "{second}");
}

#[tokio::test]
async fn removing_a_surface_from_another_conversation_is_rejected() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let (state, turn) = setup(&pool, true).await;
    let other_conversation =
        persistence::create_conversation(&pool, "surface-tools-owner", Uuid::new_v4())
            .await
            .expect("conversation");
    let (_user, other_agent, other_turn) = persistence::create_turn(
        &pool,
        "surface-tools-owner",
        other_conversation.id,
        "Other",
        "surface-tools-other",
    )
    .await
    .expect("turn");
    let rendered = surfaces::handle(
        &state,
        &pool,
        &other_turn,
        "call-other-render",
        "ui.render_surface",
        &json!({
            "key": "other",
            "title": "Other",
            "components": [{"id": "root", "type": "SurfaceCard"}],
            "data": {}
        }),
    )
    .await
    .expect("render");
    assert!(rendered.contains("\"ok\":true"), "{rendered}");
    let surface =
        obolargus_core::morpheus::surface_persistence::list_surfaces_for_turn(&pool, other_turn.id)
            .await
            .expect("surfaces")
            .into_iter()
            .next()
            .expect("surface");
    let response = surfaces::handle(
        &state,
        &pool,
        &turn,
        "call-cross-remove",
        "ui.remove_surface",
        &json!({"surface_id": surface.id}),
    )
    .await
    .expect("cross remove");
    assert!(response.contains("surface_not_found"), "{response}");
    let _ = other_agent;
}
