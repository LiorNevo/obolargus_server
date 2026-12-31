//! obolargus-server: Axum REST API backend.
//!
//! Hosts the 147-operation REST surface, default-deny Google/JWT auth, the
//! market-data providers and load scheduler, the automation engine host, the
//! Morpheus agent runtime, document imports, and the BX Wealth workspace.
//! Design notes live in `specs/architecture/architecture.md`.

#![forbid(unsafe_code)]
// The shared JSON error envelope is intentionally returned by value from
// handlers; boxing it would allocate on every error path without changing the
// wire shape.
#![allow(clippy::result_large_err)]

pub mod auth;
pub mod automation;
pub mod bx_wealth;
pub mod config;
pub mod docs;
pub mod document_providers;
pub mod imports_state;
pub mod market_data_provider;
pub mod mcp;
pub mod morpheus;
pub mod portfolios;
pub mod routes;
pub mod tasks;
pub mod verified;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::http::header::HeaderValue;
use sqlx::PgPool;
use tokio::sync::watch;

use config::AppConfig;

/// Shared application state handed to handlers.
#[derive(Clone)]
pub struct AppState {
    /// Loaded environment configuration.
    pub config: AppConfig,
    /// Optional PostgreSQL pool, created at startup when `DATABASE_URL` is set.
    pub pool: Option<PgPool>,
    /// Source-agnostic market data registry. Always present (built from the
    /// default Yahoo config when `MARKET_DATA_SOURCES` is unset).
    pub market_data: Arc<obolargus_core::market_data::registry::DataSourceRegistry>,
    /// Automation node registry and per-run cancellation handles.
    pub automation: Arc<automation::state::AutomationState>,
    /// Morpheus agent runtime state.
    pub morpheus: Arc<morpheus::state::MorpheusState>,
    /// Authentication settings, verifier, actor cache, and token service.
    pub auth: Arc<auth::AuthState>,
    /// Shared Charles Schwab OAuth/connection service (None when credentials are absent).
    pub schwab_connection: Option<Arc<market_data_provider::schwab_oauth::SchwabConnectionService>>,
}

impl AppState {
    /// Builds the application state, constructing the market-data registry
    /// from `config`.
    ///
    /// Fails fast if the configured sources are invalid or a provider
    /// cannot be constructed (FR-002).
    pub fn new(
        config: AppConfig,
        pool: Option<PgPool>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let market_data = build_market_data_registry(&config)?;
        let automation = Arc::new(automation::state::AutomationState::with_capabilities(
            &config.automation_enabled_capabilities,
        ));
        let morpheus = Arc::new(
            morpheus::state::MorpheusState::new(&config)
                .map_err(|error| format!("morpheus state: {error}"))?,
        );
        let auth = Arc::new(auth::AuthState::from_config(&config, pool.clone())?);
        let schwab_connection =
            market_data_provider::schwab_oauth::SchwabConnectionService::from_env()
                .ok()
                .map(Arc::new);
        Ok(Self {
            config,
            pool,
            market_data,
            automation,
            morpheus,
            auth,
            schwab_connection,
        })
    }

    /// Builds the application state and persists the configured sources
    /// into the `data_sources` table.
    ///
    /// The persisted rows record the configuration shape only — never the
    /// credential value (FR-040).
    pub async fn new_with_persistence(
        config: AppConfig,
        pool: Option<PgPool>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let market_data_config = config
            .market_data_config()
            .map_err(|e| format!("market data config: {e}"))?;
        let market_data =
            tasks::build_registry_and_persist(&market_data_config, pool.as_ref()).await?;
        let automation = Arc::new(automation::state::AutomationState::with_capabilities(
            &config.automation_enabled_capabilities,
        ));
        let morpheus = Arc::new(
            morpheus::state::MorpheusState::new(&config)
                .map_err(|error| format!("morpheus state: {error}"))?,
        );
        let auth = Arc::new(auth::AuthState::from_config(&config, pool.clone())?);
        let schwab_connection =
            market_data_provider::schwab_oauth::SchwabConnectionService::from_env()
                .ok()
                .map(Arc::new);
        let state = Self {
            config,
            pool,
            market_data,
            automation,
            morpheus,
            auth,
            schwab_connection,
        };
        if let Some(pool) = state.pool.as_ref() {
            auth::bootstrap::run(pool, &state.auth).await?;
        }
        Ok(state)
    }
}

/// Builds the API [`Router`] with tracing and CORS middleware and the
/// interactive OpenAPI documentation surfaces.
pub fn router(state: AppState) -> Router {
    use axum::http::Method;
    use axum::http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
    use tower_http::cors::{AllowOrigin, CorsLayer};
    use tower_http::trace::TraceLayer;

    let (api_router, document) = api_router().split_for_parts();
    let document = with_document_metadata(document);
    // Axum's multipart default is 2 MB. The import config allows larger
    // documents, so raise the request cap to a few max-size files plus
    // multipart overhead. Per-file size and MIME checks still run in the
    // upload handler.
    let body_limit = state
        .config
        .import_max_file_bytes
        .saturating_mul(4)
        .saturating_add(1024 * 1024)
        .min(256 * 1024 * 1024) as usize;
    let auth_state = state.clone();
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(cors_origins(&state.config)))
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([AUTHORIZATION, CONTENT_TYPE, ACCEPT]);

    // Layer order is outermost first: CORS, then default-deny authentication,
    // then request tracing (innermost). The MCP surface is served by the
    // standalone `obolargus-mcp` service (spec 048); the REST OpenAPI
    // inventory stays unchanged and the auth middleware wraps every route
    // because the merge happens before layering.
    api_router
        .merge(docs::swagger_routes(document))
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(TraceLayer::new_for_http())
        .layer(axum::middleware::from_fn_with_state(
            auth_state,
            auth::middleware::require_auth,
        ))
        .layer(cors)
        .with_state(state)
}

/// Builds the public API router and collects its OpenAPI operations.
///
/// Every public API endpoint MUST be registered here with [`utoipa_axum::routes!`] so the
/// served route and its OpenAPI description are produced by the same call.
/// Documentation and redirect routes live in [`docs`] and are intentionally
/// excluded from the operation inventory.
pub fn api_router() -> utoipa_axum::router::OpenApiRouter<AppState> {
    use utoipa_axum::{router::OpenApiRouter, routes};

    OpenApiRouter::new()
        .routes(routes!(routes::health::health))
        .routes(routes!(routes::auth::login))
        .routes(routes!(routes::auth::refresh))
        .routes(routes!(routes::domain::get_schema))
        .routes(routes!(routes::assets::search_assets))
        .routes(routes!(routes::market_data::list_sources))
        .routes(routes!(routes::market_data::refresh))
        .routes(routes!(routes::market_data::history_load))
        .routes(routes!(routes::market_data::lookup))
        .routes(routes!(routes::calendar::coverage_handler))
        .routes(routes!(routes::calendar::list_calendars_handler))
        .routes(routes!(routes::calendar::get_calendar_handler))
        .routes(routes!(routes::calendar::export_calendar_handler))
        .routes(routes!(routes::calendar::put_calendar_handler))
        .routes(routes!(routes::calendar::retire_calendar_handler))
        .routes(routes!(routes::calendar::list_assignments_handler))
        .routes(routes!(routes::calendar::create_assignment_handler))
        .routes(routes!(routes::calendar::delete_assignment_handler))
        .routes(routes!(routes::market_data::reconcile))
        .routes(routes!(routes::market_data::load))
        .routes(routes!(routes::market_data::load_range))
        .routes(routes!(routes::market_data::start_load_range))
        .routes(routes!(routes::data_load::list_domains))
        .routes(routes!(routes::data_load::list_sources))
        .routes(routes!(routes::provider_connection::get_connection))
        .routes(routes!(routes::provider_connection::start_connection))
        .routes(routes!(routes::provider_connection::complete_connection))
        .routes(routes!(routes::provider_connection::disconnect_connection))
        .routes(routes!(routes::data_load::identifier_search))
        .routes(routes!(routes::data_load::toggle_source))
        .routes(routes!(routes::data_load::list_history_handler))
        .routes(routes!(routes::data_load::get_history_handler))
        .routes(routes!(routes::data_load::get_progress_handler))
        .routes(routes!(routes::data_load::stop_range_handler))
        .routes(routes!(routes::imports::create))
        .routes(routes!(routes::imports::list))
        .routes(routes!(routes::imports::adapters))
        .routes(routes!(routes::imports::detail))
        .routes(routes!(routes::imports::upload))
        .routes(routes!(routes::imports::process))
        .routes(routes!(routes::imports::detect))
        .routes(routes!(routes::imports::get_preview))
        .routes(routes!(routes::imports::set_destination))
        .routes(routes!(routes::imports::decide))
        .routes(routes!(routes::imports::mappings))
        .routes(routes!(routes::imports::commit))
        .routes(routes!(routes::imports::discard))
        .routes(routes!(routes::imports::report))
        .routes(routes!(routes::imports::content))
        .routes(routes!(routes::imports::delete_file))
        .routes(routes!(routes::imports::update_source_location))
        .routes(routes!(routes::imports::scan))
        .routes(routes!(routes::documents::search))
        .routes(routes!(routes::documents::index_status))
        .routes(routes!(routes::documents::reindex_handler))
        .routes(routes!(routes::documents::retry_handler))
        .routes(routes!(routes::bx_wealth::status::status))
        .routes(routes!(routes::bx_wealth::status::update_corpus_location))
        .routes(routes!(routes::bx_wealth::datasets::list_datasets))
        .routes(routes!(routes::bx_wealth::datasets::get_dataset))
        .routes(routes!(routes::bx_wealth::datasets::list_documents))
        .routes(routes!(routes::bx_wealth::datasets::list_records))
        .routes(routes!(routes::bx_wealth::datasets::decide))
        .routes(routes!(routes::bx_wealth::datasets::approve))
        .routes(routes!(routes::bx_wealth::datasets::exclude))
        .routes(routes!(routes::portfolio_transfers::transfer))
        .routes(routes!(routes::portfolios::tree))
        .routes(routes!(routes::portfolios::detail))
        .routes(routes!(routes::portfolios::create))
        .routes(routes!(routes::portfolios::update))
        .routes(routes!(routes::bx_wealth::documents::list))
        .routes(routes!(routes::bx_wealth::documents::detail))
        .routes(routes!(routes::bx_wealth::documents::content))
        .routes(routes!(routes::bx_wealth::documents::preview))
        .routes(routes!(routes::bx_wealth::migrations::list))
        .routes(routes!(routes::bx_wealth::migrations::detail))
        .routes(routes!(routes::bx_wealth::tax::list))
        .routes(routes!(routes::bx_wealth::tax::detail))
        .routes(routes!(routes::bx_wealth::runs::organize_corpus))
        .routes(routes!(routes::bx_wealth::runs::start_import))
        .routes(routes!(routes::bx_wealth::runs::get_run))
        .routes(routes!(routes::temporal::list_fact_types))
        .routes(routes!(routes::temporal::get_fact))
        .routes(routes!(routes::temporal::append_fact_handler))
        .routes(routes!(routes::temporal::retract_fact_handler))
        .routes(routes!(routes::temporal::fact_history_handler))
        .routes(routes!(routes::temporal::fact_series_handler))
        .routes(routes!(routes::automation::catalog::list_node_types))
        .routes(routes!(routes::automation::catalog::list_templates))
        .routes(routes!(routes::automation::catalog::get_template))
        .routes(routes!(routes::automation::flows::list_flows))
        .routes(routes!(routes::automation::flows::create_flow))
        .routes(routes!(routes::automation::flows::get_flow))
        .routes(routes!(routes::automation::flows::update_flow))
        .routes(routes!(routes::automation::flows::archive_flow))
        .routes(routes!(routes::automation::flows::restore_flow))
        .routes(routes!(routes::automation::flows::delete_flow))
        .routes(routes!(routes::automation::flows::save_draft))
        .routes(routes!(routes::automation::flows::validate))
        .routes(routes!(routes::automation::flows::get_context))
        .routes(routes!(routes::automation::flows::delete_context))
        .routes(routes!(routes::automation::versions::publish))
        .routes(routes!(routes::automation::versions::list_versions))
        .routes(routes!(routes::automation::versions::get_version))
        .routes(routes!(routes::automation::versions::archive_version))
        .routes(routes!(routes::automation::versions::export_version))
        .routes(routes!(routes::automation::versions::import_flow))
        .routes(routes!(routes::automation::runs::start_run))
        .routes(routes!(routes::automation::runs::list_runs))
        .routes(routes!(routes::automation::runs::get_run))
        .routes(routes!(routes::automation::runs::get_node))
        .routes(routes!(routes::automation::runs::cancel_run))
        .routes(routes!(routes::automation::runs::retry_run))
        .routes(routes!(routes::automation::messages::list_messages))
        .routes(routes!(routes::automation::messages::list_logs))
        .routes(routes!(routes::automation::triggers::list_triggers))
        .routes(routes!(routes::automation::triggers::create_trigger))
        .routes(routes!(routes::automation::triggers::update_trigger))
        .routes(routes!(routes::automation::triggers::delete_trigger))
        .routes(routes!(routes::automation::triggers::invoke_trigger))
        .routes(routes!(routes::automation::audit::list_audit))
        .routes(routes!(routes::automation::events::stream_events))
        .routes(routes!(
            routes::morpheus::conversations::create_conversation
        ))
        .routes(routes!(routes::morpheus::conversations::list_conversations))
        .routes(routes!(routes::morpheus::conversations::get_conversation))
        .routes(routes!(routes::morpheus::conversations::list_messages))
        .routes(routes!(
            routes::morpheus::conversations::rename_conversation
        ))
        .routes(routes!(
            routes::morpheus::conversations::delete_conversation
        ))
        .routes(routes!(routes::morpheus::messages::send_message))
        .routes(routes!(routes::morpheus::compactions::compact))
        .routes(routes!(routes::morpheus::compactions::list))
        .routes(routes!(routes::morpheus::compactions::get))
        .routes(routes!(routes::morpheus::compactions::stop))
        .routes(routes!(routes::morpheus::skill_loads::respond))
        .routes(routes!(routes::morpheus::turns::get_turn))
        .routes(routes!(routes::morpheus::turns::stop_turn))
        .routes(routes!(routes::morpheus::turns::retry_turn))
        .routes(routes!(routes::morpheus::approvals::decide))
        .routes(routes!(routes::morpheus::approvals::list_standing))
        .routes(routes!(routes::morpheus::approvals::revoke_standing))
        .routes(routes!(routes::morpheus::events::stream_events))
        .routes(routes!(routes::morpheus::status::get_status))
        .routes(routes!(routes::morpheus::catalog::list_tools))
        .routes(routes!(routes::morpheus::surfaces::get_catalog))
        .routes(routes!(routes::morpheus::surfaces::submit_action))
        .routes(routes!(routes::tax::overview::get_overview))
        .routes(routes!(routes::tax::overview::ingest_archive))
        .routes(routes!(routes::tax::overview::get_baseline))
        .routes(routes!(routes::tax::documents::list_documents))
        .routes(routes!(routes::tax::documents::get_document))
        .routes(routes!(routes::tax::documents::patch_field))
        .routes(routes!(routes::tax::documents::upload_pay_slip))
        .routes(routes!(routes::tax::forecasts::list))
        .routes(routes!(routes::tax::forecasts::create))
        .routes(routes!(routes::tax::forecasts::get))
        .routes(routes!(routes::tax::forecasts::update))
        .routes(routes!(routes::tax::returns::list))
        .routes(routes!(routes::tax::returns::create))
        .routes(routes!(routes::tax::returns::detail))
        .routes(routes!(routes::tax::returns::patch))
        .routes(routes!(routes::tax::returns::approve))
        .routes(routes!(routes::tax::returns::package))
        .routes(routes!(routes::tax::returns::patch_review_item))
}

/// Returns the OpenAPI 3.1 document generated from [`api_router`].
///
/// The document uses a mount-relative server URL (`../..`) so "Try it out"
/// requests resolve to the host and mount that served the document. The extra
/// level cancels the Swagger UI page's `swagger-ui/` segment: directly the
/// server sees `/api/...`, and through the gateway the request is
/// `/obolargus/api/...`, which the gateway forwards as `/api/...`.
pub fn openapi_document() -> utoipa::openapi::OpenApi {
    let (_, document) = api_router().split_for_parts();
    with_document_metadata(document)
}

/// Applies the public service metadata and mount-relative server URL.
fn with_document_metadata(mut document: utoipa::openapi::OpenApi) -> utoipa::openapi::OpenApi {
    use utoipa::openapi::server::Server;
    use utoipa::openapi::tag::Tag;

    document.info.title = "Obolargus API".to_string();
    document.info.version = env!("CARGO_PKG_VERSION").to_string();
    document.info.description = Some(format!(
        "REST API for Obolargus. Interactive documentation: [Swagger UI](/swagger-ui/). \
         Persisted-data dictionary: [JSON Schema]({}).",
        docs::DATA_DICTIONARY_URL
    ));
    document.servers = Some(vec![Server::new("../..")]);

    let mut data_dictionary = Tag::new("data-dictionary");
    data_dictionary.summary = Some("System data dictionary".to_string());
    data_dictionary.description = Some(
        "Retrieve the complete persisted-data contract as one JSON Schema 2020-12 \
         document, then browse every entity, fact type, field, relationship, and \
         invariant in the Schemas section."
            .to_string(),
    );
    let tag = |name: &str, description: &str| {
        let mut tag = Tag::new(name);
        tag.description = Some(description.to_string());
        tag
    };
    document.tags = Some(vec![
        data_dictionary,
        tag("auth", "Google sign-in and token refresh"),
        tag("health", "Liveness and database health"),
        tag("automation", "Low-code workflow engine"),
        tag("bx-wealth", "BX Wealth corpus and import workspace"),
        tag("portfolios", "Unified owner-scoped portfolio tree"),
        tag("data-load", "Market-data load history and controls"),
        tag("domain", "Domain schema and bitemporal facts"),
        tag("imports", "Generic document imports"),
        tag(
            "documents",
            "Document index, hybrid search, and indexing status",
        ),
        tag("market-data", "Market-data refresh, lookup, and calendar"),
        tag("morpheus", "Morpheus agent chat"),
        tag("temporal", "Bitemporal fact reads and writes"),
        tag("tax", "US tax forecasting and return preparation"),
    ]);

    add_bearer_security(&mut document);

    docs::with_data_dictionary(document)
}

/// Declares the application bearer scheme and makes it the global
/// requirement; public operations opt out with `security(())`.
fn add_bearer_security(document: &mut utoipa::openapi::OpenApi) {
    use utoipa::openapi::RefOr;
    use utoipa::openapi::security::{
        HttpAuthScheme, HttpBuilder, SecurityRequirement, SecurityScheme,
    };

    let mut components = document.components.take().unwrap_or_default();
    components.security_schemes.insert(
        auth::BEARER_SCHEME_NAME.to_string(),
        RefOr::T(SecurityScheme::Http(
            HttpBuilder::new()
                .scheme(HttpAuthScheme::Bearer)
                .bearer_format("JWT")
                .build(),
        )),
    );
    document.components = Some(components);
    document.security = Some(vec![SecurityRequirement::new(
        auth::BEARER_SCHEME_NAME,
        Vec::<String>::new(),
    )]);
}

fn cors_origins(config: &AppConfig) -> Vec<HeaderValue> {
    config
        .cors_origins()
        .into_iter()
        .filter_map(|origin| HeaderValue::from_str(&origin).ok())
        .collect()
}

/// Connects to PostgreSQL when a URL is configured.
///
/// A failed connection is logged and degrades to `None` so the service still
/// boots without the database (see `contracts/health-check.md`).
pub async fn connect_database(url: Option<&str>) -> Option<PgPool> {
    match url {
        Some(url) => match sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_secs(5))
            .connect(url)
            .await
        {
            Ok(pool) => {
                // Apply any pending migrations before the first request can
                // reach a missing table. `sqlx` tracks applied versions in
                // `_sqlx_migrations`, so an up-to-date database is untouched
                // and only the pending, additive migrations run.
                match obolargus_core::bin_helpers::run_migrations(&pool).await {
                    Ok(()) => Some(pool),
                    Err(error) => {
                        tracing::error!(
                            "database migration failed at startup: {error}; running without database"
                        );
                        None
                    }
                }
            }
            Err(error) => {
                tracing::warn!(
                    "database connection failed at startup: {error}; continuing without database"
                );
                None
            }
        },
        None => {
            tracing::info!("DATABASE_URL not set; running without database-backed features");
            None
        }
    }
}

/// Builds the market-data registry from configuration. Returns a boxed
/// error if any source fails to construct (fail-fast at startup per FR-002).
pub fn build_market_data_registry(
    config: &AppConfig,
) -> Result<
    Arc<obolargus_core::market_data::registry::DataSourceRegistry>,
    Box<dyn std::error::Error + Send + Sync>,
> {
    let market_data = config
        .market_data_config()
        .map_err(|e| format!("market data config: {e}"))?;
    tasks::build_registry_from_config(&market_data)
        .map_err(|e| format!("registry build: {e}").into())
}

/// Binds `APP_HOST:APP_PORT` and serves the API until shutdown.
pub async fn serve(config: AppConfig) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let pool = connect_database(config.database_url()).await;

    let state = AppState::new_with_persistence(config.clone(), pool).await?;

    if let Some(pool) = state.pool.as_ref() {
        if state.config.morpheus_enabled
            && let Err(error) = morpheus::recovery::run(pool).await
        {
            tracing::warn!(%error, "could not recover Morpheus state");
        }
        match obolargus_core::automation::runtime::persistence::mark_interrupted_runs(pool).await {
            Ok(0) => {}
            Ok(count) => tracing::warn!(count, "marked stale automation runs interrupted"),
            Err(error) => tracing::warn!(%error, "could not mark stale automation runs"),
        }
        match obolargus_core::market_data::audit::finalize_open_child_runs(pool).await {
            Ok(0) => {}
            Ok(count) => tracing::warn!(count, "closed open load child runs"),
            Err(error) => tracing::warn!(%error, "could not close open load child runs"),
        }
        match obolargus_core::market_data::history::finalize_open_groups(pool).await {
            Ok(0) => {}
            Ok(count) => tracing::warn!(count, "finalized open load groups"),
            Err(error) => tracing::warn!(%error, "could not finalize open load groups"),
        }
        if let Err(error) = obolargus_core::market_data::history::sweep_stale_groups(
            pool,
            state.config.data_load_stale_after_seconds,
        )
        .await
        {
            tracing::warn!(%error, "could not sweep stale load groups");
        }
    }

    tasks::warn_when_scheduled_tasks_disabled(&config);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    if config.run_scheduled_tasks {
        let task_state = state.clone();
        let task_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            if let Err(error) = tasks::run(task_state, task_shutdown).await {
                tracing::error!(%error, "scheduler exited with error");
            }
        });
    }
    if config.automation_enabled {
        let automation_state = state.clone();
        let automation_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            automation::scheduler::run(automation_state, automation_shutdown).await;
        });
    }
    if config.morpheus_enabled {
        let morpheus_state = state.clone();
        let morpheus_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            morpheus::scheduler::expiry_loop(morpheus_state, morpheus_shutdown).await;
        });
    }
    {
        let document_state = state.clone();
        let document_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            tasks::documents::run(document_state, document_shutdown).await;
        });
    }
    {
        let tax_state = state.clone();
        let tax_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            tasks::tax::run(tax_state, tax_shutdown).await;
        });
    }

    let addr: SocketAddr = format!("{}:{}", config.host, config.port).parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "obolargus-server listening");

    let server = axum::serve(
        listener,
        router(state).into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        // Honor an external SIGTERM / Ctrl-C by flipping the watch.
        let _ = tokio::signal::ctrl_c().await;
        let _ = shutdown_tx.send(true);
    });

    server.await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    #[tokio::test]
    async fn app_state_new_builds_without_a_pool() {
        let state = AppState::new(AppConfig::default(), None).expect("state builds");
        assert!(state.pool.is_none());
        assert!(state.config.database_url().is_none());
    }

    #[tokio::test]
    async fn app_state_new_rejects_invalid_market_data_sources() {
        let config = AppConfig {
            market_data_sources: "not json".to_string(),
            ..AppConfig::default()
        };
        let error = match AppState::new(config, None) {
            Ok(_) => panic!("invalid sources must fail"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("market data config"));
    }

    #[tokio::test]
    async fn app_state_new_with_persistence_builds_without_a_pool() {
        let state = AppState::new_with_persistence(AppConfig::default(), None)
            .await
            .expect("state builds");
        assert!(state.pool.is_none());
    }

    #[tokio::test]
    async fn router_serves_health() {
        let state = AppState::new(AppConfig::default(), None).expect("state builds");
        let response = router(state)
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        assert!(String::from_utf8_lossy(&body).contains("status"));
    }

    #[test]
    fn cors_origins_skip_invalid_header_values() {
        let config = AppConfig {
            cors_allowed_origins: "http://ok, bad\nvalue".to_string(),
            ..AppConfig::default()
        };
        let origins = cors_origins(&config);
        assert_eq!(origins.len(), 1);
        assert_eq!(origins[0], "http://ok");
    }

    #[test]
    fn openapi_document_has_service_metadata() {
        let document = openapi_document();
        assert_eq!(document.info.title, "Obolargus API");
        assert!(document.info.description.is_some());
        assert_eq!(
            document
                .servers
                .as_ref()
                .expect("servers")
                .first()
                .expect("server")
                .url,
            "../.."
        );
        assert!(
            document
                .tags
                .as_ref()
                .expect("tags")
                .iter()
                .any(|tag| tag.name == "data-dictionary")
        );
    }

    #[test]
    fn build_market_data_registry_reports_invalid_configuration() {
        let config = AppConfig {
            market_data_sources: "not json".to_string(),
            ..AppConfig::default()
        };
        assert!(build_market_data_registry(&config).is_err());
    }

    #[tokio::test]
    async fn connect_database_without_a_url_is_none() {
        assert!(connect_database(None).await.is_none());
    }

    #[tokio::test]
    async fn connect_database_with_an_unreachable_url_is_none() {
        assert!(
            connect_database(Some("postgres://user:pass@127.0.0.1:1/db"))
                .await
                .is_none()
        );
    }
}
