//! Typed environment-based configuration via `envconfig`.
//!
//! Every runtime value is read from the environment (with `dotenvy` support
//! for a local `.env` file) and is never hardcoded. The variable names,
//! defaults, and the fail-fast validation rule are specified in
//! `specs/001-boilerplate-submodules/contracts/config-contract.md` and the
//! market-data additions in
//! `specs/017-yahoo-data-source/contracts/config-contract-additions.md`.

use envconfig::Envconfig;
use std::fmt;

use obolargus_core::market_data::config::{DataSourceConfig, MarketDataConfig};

/// Application configuration for the API server.
#[derive(Debug, Clone, PartialEq, Envconfig)]
pub struct AppConfig {
    /// Bind address.
    #[envconfig(from = "APP_HOST", default = "127.0.0.1")]
    pub host: String,
    /// Bind port (the gateway forwards `/api` to this port).
    #[envconfig(from = "APP_PORT", default = "8000")]
    pub port: u16,
    /// `tracing` filter level.
    #[envconfig(from = "RUST_LOG", default = "info")]
    pub rust_log: String,
    /// PostgreSQL connection string. Empty when not configured.
    #[envconfig(from = "DATABASE_URL", default = "")]
    pub database_url: String,
    /// JWT signing secret. Required when [`AppConfig::auth_enabled`] is true.
    #[envconfig(from = "JWT_SECRET", default = "")]
    pub jwt_secret: String,
    /// Access token lifetime in minutes (per architecture security model).
    #[envconfig(from = "JWT_ACCESS_TTL_MINUTES", default = "15")]
    pub jwt_access_ttl_minutes: u64,
    /// Refresh token lifetime in days (per architecture security model).
    #[envconfig(from = "JWT_REFRESH_TTL_DAYS", default = "7")]
    pub jwt_refresh_ttl_days: u64,
    /// Comma-separated CORS allowed origins for the UI.
    #[envconfig(from = "CORS_ALLOWED_ORIGINS", default = "http://127.0.0.1:8081")]
    pub cors_allowed_origins: String,
    /// Enables Google/JWT auth middleware. Requires the Google client id,
    /// allowlist, primary owner, and `JWT_SECRET`.
    #[envconfig(from = "AUTH_ENABLED", default = "true")]
    pub auth_enabled: bool,
    /// Google OAuth web client id used for the ID-token audience check.
    #[envconfig(from = "GOOGLE_CLIENT_ID", default = "")]
    pub google_client_id: String,
    /// Comma-separated allowlist of verified Google email addresses; may be
    /// empty. The primary owner is always allowed.
    #[envconfig(from = "GOOGLE_ALLOWED_EMAILS", default = "")]
    pub google_allowed_emails: String,
    /// Email of the primary actor that owns legacy data and scheduled jobs.
    /// Always allowed to sign in, even when not on the allowlist.
    #[envconfig(from = "PRIMARY_OWNER_EMAIL", default = "")]
    pub primary_owner_email: String,
    /// Explicit override allowing unauthenticated access on a non-loopback bind.
    #[envconfig(from = "ALLOW_UNAUTHENTICATED", default = "false")]
    pub allow_unauthenticated: bool,
    /// Whether to spawn the scheduled-task loop on `serve()`.
    #[envconfig(from = "RUN_SCHEDULED_TASKS", default = "true")]
    pub run_scheduled_tasks: bool,
    /// End-of-day refresh interval in seconds. Default 86400 (24 h).
    /// Implements FR-030 of spec 017.
    #[envconfig(from = "MARKET_DATA_EOD_INTERVAL_SECONDS", default = "86400")]
    pub market_data_eod_interval_seconds: u64,
    /// Reconciliation deferred flag. When `true`, `run_reconcile` is
    /// opt-in via the API; the scheduled task does NOT trigger it
    /// (FR-021 of spec 017).
    #[envconfig(from = "MARKET_DATA_RECONCILE_DEFERRED", default = "true")]
    pub market_data_reconcile_deferred: bool,
    /// Reserved batch size for the parallel-batch follow-on. Sequential
    /// in v1.
    #[envconfig(from = "MARKET_DATA_REFRESH_BATCH_SIZE", default = "50")]
    pub market_data_refresh_batch_size: u64,
    /// Global and per-provider concurrent call limit.
    #[envconfig(from = "MARKET_DATA_PROVIDER_MAX_CONCURRENCY", default = "4")]
    pub market_data_provider_max_concurrency: u32,
    /// Maximum provider attempts per identifier/date.
    #[envconfig(from = "MARKET_DATA_PROVIDER_MAX_RETRIES", default = "3")]
    pub market_data_provider_max_retries: u32,
    /// Exponential backoff cap in seconds.
    #[envconfig(from = "MARKET_DATA_PROVIDER_MAX_BACKOFF_SECONDS", default = "30")]
    pub market_data_provider_max_backoff_seconds: u64,
    /// JSON array of per-source configs. Default = single Yahoo source.
    /// Implements FR-002 of spec 017.
    #[envconfig(from = "MARKET_DATA_SOURCES", default = "[]")]
    pub market_data_sources: String,
    /// Yahoo Finance API key (optional in v1; reserved for premium tier).
    #[envconfig(from = "YAHOO_FINANCE_API_KEY", default = "")]
    pub yahoo_finance_api_key: String,
    /// Yahoo Finance user-agent override.
    #[envconfig(from = "YAHOO_FINANCE_USER_AGENT", default = "")]
    pub yahoo_finance_user_agent: String,
    /// Yahoo Finance upstream timeout in seconds.
    #[envconfig(from = "YAHOO_FINANCE_TIMEOUT_SECONDS", default = "30")]
    pub yahoo_finance_timeout_seconds: u64,
    /// Charles Schwab OAuth application client id.
    #[envconfig(from = "CHARLES_SCHWAB_CLIENT_ID", default = "")]
    pub charles_schwab_client_id: String,
    /// Charles Schwab OAuth application client secret.
    #[envconfig(from = "CHARLES_SCHWAB_CLIENT_SECRET", default = "")]
    pub charles_schwab_client_secret: String,
    /// Charles Schwab registered HTTPS callback URL.
    #[envconfig(
        from = "CHARLES_SCHWAB_REDIRECT_URI",
        default = "https://liorplayground.mooo.com"
    )]
    pub charles_schwab_redirect_uri: String,
    /// Optional token-store path override (empty uses XDG/HOME default).
    #[envconfig(from = "CHARLES_SCHWAB_TOKEN_FILE", default = "")]
    pub charles_schwab_token_file: String,

    // ---- Temporal / intraday additions (spec 021) ----
    /// Reject observations whose valid time exceeds now by more than this.
    #[envconfig(from = "OBO_TEMPORAL_FUTURE_TOLERANCE_SECONDS", default = "300")]
    pub temporal_future_tolerance_seconds: u64,
    /// Polling cadence for intraday bars.
    #[envconfig(from = "OBO_TEMPORAL_INGEST_INTERVAL_SECONDS", default = "60")]
    pub temporal_ingest_interval_seconds: u64,
    /// Maximum in-flight fetch/storage tasks.
    #[envconfig(from = "OBO_TEMPORAL_INGEST_CONCURRENCY", default = "4")]
    pub temporal_ingest_concurrency: u32,
    /// Bounded queue size before backpressure is surfaced.
    #[envconfig(from = "OBO_TEMPORAL_INGEST_MAX_QUEUE", default = "10000")]
    pub temporal_ingest_max_queue: u32,
    /// Partitions created ahead of now.
    #[envconfig(from = "OBO_TEMPORAL_PARTITION_AHEAD_MONTHS", default = "2")]
    pub temporal_partition_ahead_months: u32,
    /// `priority` | `named` | `first_non_empty`.
    #[envconfig(from = "OBO_TEMPORAL_PRICE_SOURCE_POLICY", default = "priority")]
    pub temporal_price_source_policy: String,

    // ---- Data Load page (spec 022) ----
    /// A running history entry older than this is labelled incomplete.
    #[envconfig(from = "DATA_LOAD_STALE_AFTER_SECONDS", default = "86400")]
    pub data_load_stale_after_seconds: i64,
    /// Maximum identifiers in one range request.
    #[envconfig(from = "DATA_LOAD_MAX_IDENTIFIERS", default = "500")]
    pub data_load_max_identifiers: usize,
    /// Maximum inclusive days in one range request.
    #[envconfig(from = "DATA_LOAD_MAX_RANGE_DAYS", default = "1826")]
    pub data_load_max_range_days: i64,
    /// Maximum unique identifiers × days in one request.
    #[envconfig(from = "DATA_LOAD_MAX_IDENTIFIER_DAYS", default = "100000")]
    pub data_load_max_identifier_days: i64,
    /// Maximum range concurrency.
    #[envconfig(from = "DATA_LOAD_MAX_CONCURRENCY", default = "32")]
    pub data_load_max_concurrency: usize,
    /// New range starts allowed per actor per minute.
    #[envconfig(from = "DATA_LOAD_STARTS_PER_MINUTE", default = "10")]
    pub data_load_starts_per_minute: u32,
    /// Retention/partition maintenance cadence.
    #[envconfig(from = "MAINTENANCE_INTERVAL_SECONDS", default = "86400")]
    pub maintenance_interval_seconds: u64,

    // ---- BX Wealth corpus (spec 040) ----
    /// Root directory of the BX Wealth document corpus.
    #[envconfig(from = "BX_WEALTH_CORPUS_DIR", default = "BX Wealth")]
    pub bx_wealth_corpus_dir: String,
    /// Directory where encrypted seed migration packages are written.
    #[envconfig(from = "BX_WEALTH_PACKAGE_DIR", default = "bx_wealth_migrations")]
    pub bx_wealth_package_dir: String,
    /// Maximum size of one document served or embedded.
    #[envconfig(from = "BX_WEALTH_MAX_DOCUMENT_BYTES", default = "16777216")]
    pub bx_wealth_max_document_bytes: usize,

    // ---- Generic document import platform ----
    /// Maximum bytes accepted for one document upload.
    #[envconfig(from = "IMPORT_MAX_FILE_BYTES", default = "20971520")]
    pub import_max_file_bytes: u64,
    /// Comma-separated MIME types accepted for document uploads.
    #[envconfig(
        from = "IMPORT_ALLOWED_MIME_TYPES",
        default = "application/pdf,text/csv,text/plain,application/vnd.ms-excel,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet,image/png,image/jpeg,image/tiff"
    )]
    pub import_allowed_mime_types: String,
    /// Temporary directory for PDF extraction and import artifacts.
    #[envconfig(from = "IMPORT_TEMP_DIR", default = "obolargus_imports/tmp")]
    pub import_temp_dir: String,
    /// Comma-separated enabled import adapter ids.
    #[envconfig(
        from = "IMPORT_ENABLED_ADAPTERS",
        default = "bx_wealth,bx_wealth_tax,investment_breakdown,schwab,tax_archive,td_bank,w2"
    )]
    pub import_enabled_adapters: String,
    /// Optional watched-folder source.
    #[envconfig(from = "IMPORT_WATCHED_FOLDER", default = "")]
    pub import_watched_folder: String,
    /// age recipient public key for runtime upload encryption.
    #[envconfig(from = "IMPORT_AGE_RECIPIENT", default = "")]
    pub import_age_recipient: String,
    /// age identity file for runtime upload decryption.
    #[envconfig(from = "IMPORT_AGE_IDENTITY_FILE", default = "")]
    pub import_age_identity_file: String,

    // ---- Automation flow engine (spec 030) ----
    /// Enables automation routes and background loops.
    #[envconfig(from = "AUTOMATION_ENABLED", default = "true")]
    pub automation_enabled: bool,
    /// Actor recorded in automation audit/run metadata (no auth in v1).
    #[envconfig(from = "AUTOMATION_ACTOR_ID", default = "dev-user")]
    pub automation_actor_id: String,
    /// Run/message/log retention in days.
    #[envconfig(from = "AUTOMATION_RUN_RETENTION_DAYS", default = "90")]
    pub automation_run_retention_days: u32,
    /// Audit retention in days.
    #[envconfig(from = "AUTOMATION_AUDIT_RETENTION_DAYS", default = "365")]
    pub automation_audit_retention_days: u32,
    /// Global concurrent run limit.
    #[envconfig(from = "AUTOMATION_MAX_CONCURRENT_RUNS", default = "10")]
    pub automation_max_concurrent_runs: u32,
    /// Per-flow concurrent run limit.
    #[envconfig(from = "AUTOMATION_MAX_CONCURRENT_RUNS_PER_FLOW", default = "1")]
    pub automation_max_concurrent_runs_per_flow: u32,
    /// Schedule poll cadence in seconds.
    #[envconfig(from = "AUTOMATION_SCHEDULER_INTERVAL_SECONDS", default = "30")]
    pub automation_scheduler_interval_seconds: u64,
    /// SSE database poll cadence in milliseconds.
    #[envconfig(from = "AUTOMATION_SSE_POLL_INTERVAL_MS", default = "1000")]
    pub automation_sse_poll_interval_ms: u64,
    /// Maximum SSE stream duration in seconds.
    #[envconfig(from = "AUTOMATION_SSE_MAX_DURATION_SECONDS", default = "3600")]
    pub automation_sse_max_duration_seconds: u64,
    /// Maximum concurrent SSE streams per actor.
    #[envconfig(from = "AUTOMATION_MAX_SSE_STREAMS", default = "10")]
    pub automation_max_sse_streams: u32,
    /// Maximum flow JSON size in bytes.
    #[envconfig(from = "AUTOMATION_MAX_FLOW_BYTES", default = "1048576")]
    pub automation_max_flow_bytes: usize,
    /// Maximum run input size in bytes.
    #[envconfig(from = "AUTOMATION_MAX_INPUT_BYTES", default = "1048576")]
    pub automation_max_input_bytes: usize,
    /// Maximum single message size in bytes.
    #[envconfig(from = "AUTOMATION_MAX_MESSAGE_BYTES", default = "1048576")]
    pub automation_max_message_bytes: usize,
    /// Maximum inline node output size in bytes.
    #[envconfig(from = "AUTOMATION_MAX_OUTPUT_BYTES", default = "1048576")]
    pub automation_max_output_bytes: usize,
    /// Maximum context value size in bytes.
    #[envconfig(from = "AUTOMATION_MAX_CONTEXT_BYTES", default = "262144")]
    pub automation_max_context_bytes: usize,
    /// Comma-separated capability allowlist (`all` for every built-in).
    #[envconfig(from = "AUTOMATION_ENABLED_CAPABILITIES", default = "all")]
    pub automation_enabled_capabilities: String,
    /// Loop protection: maximum messages per run.
    #[envconfig(from = "AUTOMATION_MAX_MESSAGES_PER_RUN", default = "10000")]
    pub automation_max_messages_per_run: u64,
    /// Loop protection: maximum messages per node.
    #[envconfig(from = "AUTOMATION_MAX_MESSAGES_PER_NODE", default = "1000")]
    pub automation_max_messages_per_node: u64,
    /// Loop protection: maximum run duration in seconds.
    #[envconfig(from = "AUTOMATION_MAX_RUN_DURATION_SECONDS", default = "3600")]
    pub automation_max_run_duration_seconds: u64,
    /// Maximum subflow nesting depth.
    #[envconfig(from = "AUTOMATION_MAX_SUBFLOW_DEPTH", default = "10")]
    pub automation_max_subflow_depth: u32,
    /// Run quiescence window in milliseconds.
    #[envconfig(from = "AUTOMATION_IDLE_TIMEOUT_MS", default = "2000")]
    pub automation_idle_timeout_ms: u64,
    /// Debug message buffer per run.
    #[envconfig(from = "AUTOMATION_DEBUG_BUFFER_SIZE", default = "1000")]
    pub automation_debug_buffer_size: usize,
    /// API trigger rate limit per minute.
    #[envconfig(from = "AUTOMATION_API_TRIGGER_RATE_LIMIT_PER_MINUTE", default = "60")]
    pub automation_api_trigger_rate_limit_per_minute: u32,

    // ---- Morpheus agent chat (spec 032) ----
    /// Enables Morpheus routes, engine, and UI entry point.
    #[envconfig(from = "MORPHEUS_ENABLED", default = "false")]
    pub morpheus_enabled: bool,
    /// Conversation/message retention in days.
    #[envconfig(from = "MORPHEUS_CONVERSATION_RETENTION_DAYS", default = "365")]
    pub morpheus_conversation_retention_days: u32,
    /// OmniRoute OpenAI-compatible base URL.
    #[envconfig(from = "OMNIROUTE_BASE_URL", default = "http://omniroute:20128/v1")]
    pub omniroute_base_url: String,
    /// OmniRoute bearer credential. Lives beside DATABASE_URL in `.env`.
    #[envconfig(from = "OMNIROUTE_API_KEY", default = "")]
    pub omniroute_api_key: String,
    /// Provider display label.
    #[envconfig(from = "MORPHEUS_PROVIDER_LABEL", default = "OmniRoute")]
    pub morpheus_provider_label: String,
    /// Text/tool routing alias.
    #[envconfig(from = "MORPHEUS_MODEL", default = "auto")]
    pub morpheus_model: String,
    /// Vision routing alias; empty means `MORPHEUS_MODEL`.
    #[envconfig(from = "MORPHEUS_VISION_MODEL", default = "")]
    pub morpheus_vision_model: String,
    /// Additional system prompt text appended after the fixed preamble.
    #[envconfig(from = "MORPHEUS_SYSTEM_PROMPT", default = "")]
    pub morpheus_system_prompt: String,
    /// Acting user identifier until authentication is enabled.
    #[envconfig(from = "MORPHEUS_ACTOR_ID", default = "dev-user")]
    pub morpheus_actor_id: String,
    /// Comma-separated tool ids or `all`.
    #[envconfig(from = "MORPHEUS_TOOL_CATALOG", default = "all")]
    pub morpheus_tool_catalog: String,
    /// Allows "approve all and remember".
    #[envconfig(from = "MORPHEUS_STANDING_APPROVALS_ENABLED", default = "true")]
    pub morpheus_standing_approvals_enabled: bool,
    /// Sampling temperature.
    #[envconfig(from = "MORPHEUS_TEMPERATURE", default = "0.2")]
    pub morpheus_temperature: f64,
    /// Answer token cap.
    #[envconfig(from = "MORPHEUS_MAX_TOKENS", default = "2048")]
    pub morpheus_max_tokens: u32,
    /// Maximum user message characters.
    #[envconfig(from = "MORPHEUS_MAX_MESSAGE_CHARS", default = "8000")]
    pub morpheus_max_message_chars: usize,
    /// Maximum user message bytes.
    #[envconfig(from = "MORPHEUS_MAX_MESSAGE_BYTES", default = "32768")]
    pub morpheus_max_message_bytes: usize,
    /// Maximum prior turns in the prompt.
    #[envconfig(from = "MORPHEUS_MAX_CONTEXT_MESSAGES", default = "20")]
    pub morpheus_max_context_messages: usize,
    /// Prompt character budget.
    #[envconfig(from = "MORPHEUS_MAX_CONTEXT_CHARS", default = "48000")]
    pub morpheus_max_context_chars: usize,
    /// Enables the compaction feature (automatic, manual, and overflow).
    #[envconfig(from = "MORPHEUS_COMPACTION_ENABLED", default = "true")]
    pub morpheus_compaction_enabled: bool,
    /// Enables threshold and overflow compaction; manual remains available.
    #[envconfig(from = "MORPHEUS_COMPACTION_AUTO", default = "true")]
    pub morpheus_compaction_auto: bool,
    /// Fallback model context window; 0 means unknown.
    #[envconfig(from = "MORPHEUS_CONTEXT_WINDOW_TOKENS", default = "0")]
    pub morpheus_context_window_tokens: usize,
    /// Share of the window kept free for the reply and maintenance.
    #[envconfig(from = "MORPHEUS_CONTEXT_RESERVE_SHARE", default = "0.15")]
    pub morpheus_context_reserve_share: f64,
    /// Minimum reserve when the window can afford it.
    #[envconfig(from = "MORPHEUS_CONTEXT_RESERVE_MIN_TOKENS", default = "16000")]
    pub morpheus_context_reserve_min_tokens: usize,
    /// Verbatim retained-tail token budget.
    #[envconfig(from = "MORPHEUS_COMPACTION_KEEP_TOKENS", default = "15000")]
    pub morpheus_compaction_keep_tokens: usize,
    /// Summary model; empty means the conversation model.
    #[envconfig(from = "MORPHEUS_COMPACTION_MODEL", default = "")]
    pub morpheus_compaction_model: String,
    /// Summary call timeout.
    #[envconfig(from = "MORPHEUS_COMPACTION_TIMEOUT_SECONDS", default = "120")]
    pub morpheus_compaction_timeout_seconds: u64,
    /// Bounded overflow recovery attempts.
    #[envconfig(from = "MORPHEUS_COMPACTION_MAX_ATTEMPTS", default = "4")]
    pub morpheus_compaction_max_attempts: u32,
    /// Stored summary size cap.
    #[envconfig(from = "MORPHEUS_COMPACTION_MAX_SUMMARY_BYTES", default = "262144")]
    pub morpheus_compaction_max_summary_bytes: usize,
    /// Maximum enabled skills in one turn catalog.
    #[envconfig(from = "MORPHEUS_SKILL_MAX_CATALOG_ENTRIES", default = "100")]
    pub morpheus_skill_max_catalog_entries: usize,
    /// Maximum skill body characters.
    #[envconfig(from = "MORPHEUS_SKILL_MAX_BODY_CHARS", default = "16000")]
    pub morpheus_skill_max_body_chars: usize,
    /// Browser skill-load response timeout.
    #[envconfig(from = "MORPHEUS_SKILL_REQUEST_TIMEOUT_SECONDS", default = "15")]
    pub morpheus_skill_request_timeout_seconds: u64,
    /// Maximum stored answer bytes.
    #[envconfig(from = "MORPHEUS_MAX_ANSWER_BYTES", default = "262144")]
    pub morpheus_max_answer_bytes: usize,
    /// Maximum ReACT steps per turn.
    #[envconfig(from = "MORPHEUS_MAX_REACT_STEPS", default = "12")]
    pub morpheus_max_react_steps: u32,
    /// Maximum provider calls per turn.
    #[envconfig(from = "MORPHEUS_MAX_PROVIDER_CALLS", default = "12")]
    pub morpheus_max_provider_calls: u32,
    /// Maximum tool calls per turn.
    #[envconfig(from = "MORPHEUS_MAX_TOOL_CALLS_PER_TURN", default = "16")]
    pub morpheus_max_tool_calls_per_turn: u32,
    /// Maximum UI actions per turn.
    #[envconfig(from = "MORPHEUS_MAX_UI_ACTIONS_PER_TURN", default = "20")]
    pub morpheus_max_ui_actions_per_turn: u32,
    /// Maximum screen observations per turn.
    #[envconfig(from = "MORPHEUS_MAX_OBSERVATIONS_PER_TURN", default = "12")]
    pub morpheus_max_observations_per_turn: u32,
    /// Active-work wall clock per turn.
    #[envconfig(from = "MORPHEUS_TURN_MAX_SECONDS", default = "300")]
    pub morpheus_turn_max_seconds: u64,
    /// One tool call timeout.
    #[envconfig(from = "MORPHEUS_TOOL_TIMEOUT_SECONDS", default = "30")]
    pub morpheus_tool_timeout_seconds: u64,
    /// Tool result cap sent to the model.
    #[envconfig(from = "MORPHEUS_TOOL_MAX_RESULT_BYTES", default = "32768")]
    pub morpheus_tool_max_result_bytes: usize,
    /// One UI action result timeout.
    #[envconfig(from = "MORPHEUS_UI_ACTION_TIMEOUT_SECONDS", default = "15")]
    pub morpheus_ui_action_timeout_seconds: u64,
    /// Approval decision window.
    #[envconfig(from = "MORPHEUS_APPROVAL_TIMEOUT_SECONDS", default = "300")]
    pub morpheus_approval_timeout_seconds: u64,
    /// Maximum pending approvals per turn.
    #[envconfig(from = "MORPHEUS_MAX_PENDING_APPROVALS", default = "10")]
    pub morpheus_max_pending_approvals: u32,
    /// Maximum queued messages per conversation.
    #[envconfig(from = "MORPHEUS_QUEUE_MAX_PER_CONVERSATION", default = "5")]
    pub morpheus_queue_max_per_conversation: u32,
    /// Global concurrent turns.
    #[envconfig(from = "MORPHEUS_MAX_CONCURRENT_TURNS", default = "4")]
    pub morpheus_max_concurrent_turns: u32,
    /// Sends per actor per minute.
    #[envconfig(from = "MORPHEUS_SEND_RATE_LIMIT_PER_MINUTE", default = "30")]
    pub morpheus_send_rate_limit_per_minute: u32,
    /// Maximum concurrent SSE viewers.
    #[envconfig(from = "MORPHEUS_MAX_SSE_STREAMS", default = "20")]
    pub morpheus_max_sse_streams: u32,
    /// SSE projection poll cadence.
    #[envconfig(from = "MORPHEUS_SSE_POLL_MS", default = "250")]
    pub morpheus_sse_poll_ms: u64,
    /// Maximum SSE stream lifetime.
    #[envconfig(from = "MORPHEUS_SSE_MAX_DURATION_SECONDS", default = "1800")]
    pub morpheus_sse_max_duration_seconds: u64,
    /// Provider connect timeout.
    #[envconfig(from = "MORPHEUS_CONNECT_TIMEOUT_SECONDS", default = "5")]
    pub morpheus_connect_timeout_seconds: u64,
    /// Maximum gap between provider chunks.
    #[envconfig(from = "MORPHEUS_IDLE_TIMEOUT_SECONDS", default = "30")]
    pub morpheus_idle_timeout_seconds: u64,
    /// Answer persistence cadence.
    #[envconfig(from = "MORPHEUS_STREAM_FLUSH_MS", default = "250")]
    pub morpheus_stream_flush_ms: u64,
    /// Provider status cache TTL.
    #[envconfig(from = "MORPHEUS_STATUS_PROBE_SECONDS", default = "30")]
    pub morpheus_status_probe_seconds: u64,
    /// Enables screen capture/control.
    #[envconfig(from = "MORPHEUS_VISION_ENABLED", default = "true")]
    pub morpheus_vision_enabled: bool,
    /// Image long edge.
    #[envconfig(from = "MORPHEUS_VISION_MAX_DIMENSION", default = "1280")]
    pub morpheus_vision_max_dimension: i32,
    /// JPEG quality.
    #[envconfig(from = "MORPHEUS_VISION_JPEG_QUALITY", default = "70")]
    pub morpheus_vision_jpeg_quality: u8,
    /// Upload byte cap.
    #[envconfig(from = "MORPHEUS_VISION_MAX_BYTES", default = "524288")]
    pub morpheus_vision_max_bytes: i32,
    /// Element-map cap.
    #[envconfig(from = "MORPHEUS_VISION_MAX_ELEMENTS", default = "200")]
    pub morpheus_vision_max_elements: usize,
    /// Mask-manifest cap.
    #[envconfig(from = "MORPHEUS_VISION_MAX_MASK_REGIONS", default = "200")]
    pub morpheus_vision_max_mask_regions: usize,
    /// Capture result timeout.
    #[envconfig(from = "MORPHEUS_VISION_CAPTURE_TIMEOUT_SECONDS", default = "20")]
    pub morpheus_vision_capture_timeout_seconds: u64,
    /// Observation image sweep age.
    #[envconfig(from = "MORPHEUS_OBSERVATION_TTL_SECONDS", default = "600")]
    pub morpheus_observation_ttl_seconds: u64,
    /// Control lease TTL.
    #[envconfig(from = "MORPHEUS_CONTROL_LEASE_SECONDS", default = "30")]
    pub morpheus_control_lease_seconds: u64,
    /// Test-only vision injector.
    #[envconfig(from = "MORPHEUS_VISION_TEST_MODE", default = "false")]
    pub morpheus_vision_test_mode: bool,

    // ---- Morpheus interactive surfaces (spec 037) ----
    /// Enables surface rendering and the ui.* tools.
    #[envconfig(from = "MORPHEUS_SURFACES_ENABLED", default = "true")]
    pub morpheus_surfaces_enabled: bool,
    /// Comma-separated content types to exclude; `none` clears content exclusions.
    #[envconfig(from = "MORPHEUS_SURFACE_EXCLUDED", default = "")]
    pub morpheus_surface_excluded: String,
    /// Comma-separated enabled host adapter ids, or `all`.
    #[envconfig(from = "MORPHEUS_SURFACE_ADAPTERS", default = "all")]
    pub morpheus_surface_adapters: String,
    /// Surfaces per turn.
    #[envconfig(from = "MORPHEUS_SURFACE_MAX_PER_TURN", default = "8")]
    pub morpheus_surface_max_per_turn: usize,
    /// Components per surface.
    #[envconfig(from = "MORPHEUS_SURFACE_MAX_COMPONENTS", default = "80")]
    pub morpheus_surface_max_components: usize,
    /// Component nesting depth.
    #[envconfig(from = "MORPHEUS_SURFACE_MAX_DEPTH", default = "8")]
    pub morpheus_surface_max_depth: usize,
    /// Surface data bytes.
    #[envconfig(from = "MORPHEUS_SURFACE_MAX_DATA_BYTES", default = "262144")]
    pub morpheus_surface_max_data_bytes: usize,
    /// Text prop characters.
    #[envconfig(from = "MORPHEUS_SURFACE_MAX_TEXT_CHARS", default = "4000")]
    pub morpheus_surface_max_text_chars: usize,
    /// Surface-level actions.
    #[envconfig(from = "MORPHEUS_SURFACE_MAX_ACTIONS", default = "8")]
    pub morpheus_surface_max_actions: usize,
    /// Action context bytes.
    #[envconfig(from = "MORPHEUS_SURFACE_ACTION_MAX_BYTES", default = "8192")]
    pub morpheus_surface_action_max_bytes: usize,
    /// Heavy components per surface.
    #[envconfig(from = "MORPHEUS_SURFACE_MAX_HEAVY", default = "3")]
    pub morpheus_surface_max_heavy: usize,
    /// `index` or `full`.
    #[envconfig(from = "MORPHEUS_SURFACE_PROMPT_MODE", default = "index")]
    pub morpheus_surface_prompt_mode: String,
    /// Revisions kept per surface.
    #[envconfig(from = "MORPHEUS_SURFACE_REVISION_RETENTION", default = "20")]
    pub morpheus_surface_revision_retention: u32,

    // ---- Document RAG index (spec 050) ----
    /// Optional dedicated OpenAI-compatible embeddings base URL. Empty falls
    /// back to `OMNIROUTE_BASE_URL` (for example OpenCode Go's embeddings API:
    /// `https://opencode.ai/inference/go/openai/v1`).
    #[envconfig(from = "DOCUMENT_EMBEDDING_BASE_URL", default = "")]
    pub document_embedding_base_url: String,
    /// Optional dedicated embeddings API key used with `DOCUMENT_EMBEDDING_BASE_URL`.
    #[envconfig(from = "DOCUMENT_EMBEDDING_API_KEY", default = "")]
    pub document_embedding_api_key: String,
    /// Embedding model used for passage and query vectors.
    #[envconfig(from = "DOCUMENT_EMBEDDING_MODEL", default = "text-embedding-3-small")]
    pub document_embedding_model: String,
    /// Embedding vector dimension; must match the pgvector column.
    #[envconfig(from = "DOCUMENT_EMBEDDING_DIMENSIONS", default = "1536")]
    pub document_embedding_dimensions: usize,
    /// Inputs per embedding provider request.
    #[envconfig(from = "DOCUMENT_EMBEDDING_BATCH_SIZE", default = "64")]
    pub document_embedding_batch_size: usize,
    /// Embedding/rerank HTTP timeout in seconds.
    #[envconfig(from = "DOCUMENT_EMBEDDING_TIMEOUT_SECONDS", default = "30")]
    pub document_embedding_timeout_seconds: u64,
    /// Optional reranker model; empty disables reranking.
    #[envconfig(from = "DOCUMENT_RERANK_MODEL", default = "")]
    pub document_rerank_model: String,
    /// Background indexing workers.
    #[envconfig(from = "DOCUMENT_INDEX_WORKERS", default = "2")]
    pub document_index_workers: usize,
    /// Optional explicit key for keyed BM25 term hashing.
    #[envconfig(from = "DOCUMENT_INDEX_SEARCH_KEY", default = "")]
    pub document_index_search_key: String,
    /// Candidate count retrieved from each branch before fusion.
    #[envconfig(from = "DOCUMENT_SEARCH_CANDIDATES", default = "50")]
    pub document_search_candidates: usize,
    /// Reciprocal Rank Fusion constant.
    #[envconfig(from = "DOCUMENT_SEARCH_RRF_K", default = "60")]
    pub document_search_rrf_k: u32,
    /// Fused candidates sent to the optional reranker.
    #[envconfig(from = "DOCUMENT_SEARCH_RERANK_TOP", default = "20")]
    pub document_search_rerank_top: usize,
    /// Days to retain retrieval query diagnostics.
    #[envconfig(from = "DOCUMENT_QUERY_LOG_RETENTION_DAYS", default = "30")]
    pub document_query_log_retention_days: u64,

    // ---- US tax planning (spec 051) ----
    /// Bounded tax archive ingestion/OCR workers.
    #[envconfig(from = "TAX_INGEST_WORKERS", default = "2")]
    pub tax_ingest_workers: usize,
    /// Optional local directory containing `ocrs` model files.
    #[envconfig(from = "TAX_OCR_MODELS_DIR", default = "")]
    pub tax_ocr_models_dir: String,
    /// Optional fallback folder for tax archive ingestion.
    #[envconfig(from = "TAX_ARCHIVE_FOLDER", default = "")]
    pub tax_archive_folder: String,
}

impl Default for AppConfig {
    /// Test/dev defaults: authentication and scheduled tasks are disabled so
    /// unit tests do not require Google/JWT credentials or spawn background
    /// loops. Production configuration must come from `from_env()`.
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8000,
            rust_log: "info".to_string(),
            database_url: String::new(),
            jwt_secret: String::new(),
            jwt_access_ttl_minutes: 15,
            jwt_refresh_ttl_days: 7,
            cors_allowed_origins: "http://127.0.0.1:8081".to_string(),
            auth_enabled: false,
            google_client_id: String::new(),
            google_allowed_emails: String::new(),
            primary_owner_email: String::new(),
            allow_unauthenticated: false,
            run_scheduled_tasks: false,
            market_data_eod_interval_seconds: 86_400,
            market_data_reconcile_deferred: true,
            market_data_refresh_batch_size: 50,
            market_data_provider_max_concurrency: 4,
            market_data_provider_max_retries: 3,
            market_data_provider_max_backoff_seconds: 30,
            market_data_sources: "[]".to_string(),
            yahoo_finance_api_key: String::new(),
            yahoo_finance_user_agent: String::new(),
            yahoo_finance_timeout_seconds: 30,
            charles_schwab_client_id: String::new(),
            charles_schwab_client_secret: String::new(),
            charles_schwab_redirect_uri: "https://liorplayground.mooo.com".to_string(),
            charles_schwab_token_file: String::new(),
            temporal_future_tolerance_seconds: 300,
            temporal_ingest_interval_seconds: 60,
            temporal_ingest_concurrency: 4,
            temporal_ingest_max_queue: 10_000,
            temporal_partition_ahead_months: 2,
            temporal_price_source_policy: "priority".to_string(),
            data_load_stale_after_seconds: 86_400,
            data_load_max_identifiers: 500,
            data_load_max_range_days: 1_826,
            data_load_max_identifier_days: 100_000,
            data_load_max_concurrency: 32,
            data_load_starts_per_minute: 10,
            maintenance_interval_seconds: 86_400,
            bx_wealth_corpus_dir: "BX Wealth".to_string(),
            bx_wealth_package_dir: "bx_wealth_migrations".to_string(),
            bx_wealth_max_document_bytes: 16_777_216,
            import_max_file_bytes: 20_971_520,
            import_allowed_mime_types: "application/pdf,text/csv,text/plain,application/vnd.ms-excel,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet,image/png,image/jpeg,image/tiff".to_string(),
            import_temp_dir: "obolargus_imports/tmp".to_string(),
            import_enabled_adapters: "bx_wealth,bx_wealth_tax,investment_breakdown,schwab,tax_archive,td_bank,w2".to_string(),
            import_watched_folder: String::new(),
            import_age_recipient: String::new(),
            import_age_identity_file: String::new(),
            automation_enabled: true,
            automation_actor_id: "dev-user".to_string(),
            automation_run_retention_days: 90,
            automation_audit_retention_days: 365,
            automation_max_concurrent_runs: 10,
            automation_max_concurrent_runs_per_flow: 1,
            automation_scheduler_interval_seconds: 30,
            automation_sse_poll_interval_ms: 1_000,
            automation_sse_max_duration_seconds: 3_600,
            automation_max_sse_streams: 10,
            automation_max_flow_bytes: 1_048_576,
            automation_max_input_bytes: 1_048_576,
            automation_max_message_bytes: 1_048_576,
            automation_max_output_bytes: 1_048_576,
            automation_max_context_bytes: 262_144,
            automation_enabled_capabilities: "all".to_string(),
            automation_max_messages_per_run: 10_000,
            automation_max_messages_per_node: 1_000,
            automation_max_run_duration_seconds: 3_600,
            automation_max_subflow_depth: 10,
            automation_idle_timeout_ms: 2_000,
            automation_debug_buffer_size: 1_000,
            automation_api_trigger_rate_limit_per_minute: 60,
            morpheus_enabled: false,
            morpheus_conversation_retention_days: 365,
            omniroute_base_url: "http://omniroute:20128/v1".to_string(),
            omniroute_api_key: String::new(),
            morpheus_provider_label: "OmniRoute".to_string(),
            morpheus_model: "auto".to_string(),
            morpheus_vision_model: String::new(),
            morpheus_system_prompt: String::new(),
            morpheus_actor_id: "dev-user".to_string(),
            morpheus_tool_catalog: "all".to_string(),
            morpheus_standing_approvals_enabled: true,
            morpheus_temperature: 0.2,
            morpheus_max_tokens: 2048,
            morpheus_max_message_chars: 8_000,
            morpheus_max_message_bytes: 32_768,
            morpheus_max_context_messages: 20,
            morpheus_max_context_chars: 48_000,
            morpheus_compaction_enabled: true,
            morpheus_compaction_auto: true,
            morpheus_context_window_tokens: 0,
            morpheus_context_reserve_share: 0.15,
            morpheus_context_reserve_min_tokens: 16_000,
            morpheus_compaction_keep_tokens: 15_000,
            morpheus_compaction_model: String::new(),
            morpheus_compaction_timeout_seconds: 120,
            morpheus_compaction_max_attempts: 4,
            morpheus_compaction_max_summary_bytes: 262_144,
            morpheus_skill_max_catalog_entries: 100,
            morpheus_skill_max_body_chars: 16_000,
            morpheus_skill_request_timeout_seconds: 15,
            morpheus_max_answer_bytes: 262_144,
            morpheus_max_react_steps: 12,
            morpheus_max_provider_calls: 12,
            morpheus_max_tool_calls_per_turn: 16,
            morpheus_max_ui_actions_per_turn: 20,
            morpheus_max_observations_per_turn: 12,
            morpheus_turn_max_seconds: 300,
            morpheus_tool_timeout_seconds: 30,
            morpheus_tool_max_result_bytes: 32_768,
            morpheus_ui_action_timeout_seconds: 15,
            morpheus_approval_timeout_seconds: 300,
            morpheus_max_pending_approvals: 10,
            morpheus_queue_max_per_conversation: 5,
            morpheus_max_concurrent_turns: 4,
            morpheus_send_rate_limit_per_minute: 30,
            morpheus_max_sse_streams: 20,
            morpheus_sse_poll_ms: 250,
            morpheus_sse_max_duration_seconds: 1_800,
            morpheus_connect_timeout_seconds: 5,
            morpheus_idle_timeout_seconds: 30,
            morpheus_stream_flush_ms: 250,
            morpheus_status_probe_seconds: 30,
            morpheus_vision_enabled: true,
            morpheus_vision_max_dimension: 1280,
            morpheus_vision_jpeg_quality: 70,
            morpheus_vision_max_bytes: 524_288,
            morpheus_vision_max_elements: 200,
            morpheus_vision_max_mask_regions: 200,
            morpheus_vision_capture_timeout_seconds: 20,
            morpheus_observation_ttl_seconds: 600,
            morpheus_control_lease_seconds: 30,
            morpheus_vision_test_mode: false,
            morpheus_surfaces_enabled: true,
            morpheus_surface_excluded: String::new(),
            morpheus_surface_adapters: "all".to_string(),
            morpheus_surface_max_per_turn: 8,
            morpheus_surface_max_components: 80,
            morpheus_surface_max_depth: 8,
            morpheus_surface_max_data_bytes: 262_144,
            morpheus_surface_max_text_chars: 4_000,
            morpheus_surface_max_actions: 8,
            morpheus_surface_action_max_bytes: 8_192,
            morpheus_surface_max_heavy: 3,
            morpheus_surface_prompt_mode: "index".to_string(),
            morpheus_surface_revision_retention: 20,
            document_embedding_base_url: String::new(),
            document_embedding_api_key: String::new(),
            document_embedding_model: "text-embedding-3-small".to_string(),
            document_embedding_dimensions: 1536,
            document_embedding_batch_size: 64,
            document_embedding_timeout_seconds: 30,
            document_rerank_model: String::new(),
            document_index_workers: 2,
            document_index_search_key: String::new(),
            document_search_candidates: 50,
            document_search_rrf_k: 60,
            document_search_rerank_top: 20,
            document_query_log_retention_days: 30,
            tax_ingest_workers: 2,
            tax_ocr_models_dir: String::new(),
            tax_archive_folder: String::new(),
        }
    }
}

impl AppConfig {
    /// Loads configuration from the environment and validates it.
    ///
    /// Fails fast (naming the problem) when a validation rule is violated.
    pub fn from_env() -> Result<Self, ConfigError> {
        let config = Self::init_from_env().map_err(|error| ConfigError::Load(error.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    /// The configured database URL, if any.
    pub fn database_url(&self) -> Option<&str> {
        if self.database_url.trim().is_empty() {
            None
        } else {
            Some(&self.database_url)
        }
    }

    /// CORS allowed origins, split on commas.
    pub fn cors_origins(&self) -> Vec<String> {
        self.cors_allowed_origins
            .split(',')
            .map(str::trim)
            .filter(|origin| !origin.is_empty())
            .map(str::to_owned)
            .collect()
    }

    /// Whether both Charles Schwab credentials are non-empty.
    pub fn schwab_credentials_present(&self) -> bool {
        !self.charles_schwab_client_id.trim().is_empty()
            && !self.charles_schwab_client_secret.trim().is_empty()
    }

    /// Parses the `MARKET_DATA_SOURCES` JSON into typed configs, applying
    /// Charles Schwab auto-registration/override and credential validation.
    pub fn market_data_config(&self) -> Result<MarketDataConfig, ConfigError> {
        let sources_json = self.market_data_sources.trim();
        let mut sources: Vec<DataSourceConfig> = if sources_json.is_empty() || sources_json == "[]"
        {
            vec![DataSourceConfig::default_yahoo()]
        } else {
            serde_json::from_str(sources_json)
                .map_err(|e| ConfigError::Load(format!("MARKET_DATA_SOURCES: {e}")))?
        };
        let client_id_present = !self.charles_schwab_client_id.trim().is_empty();
        let secret_present = !self.charles_schwab_client_secret.trim().is_empty();
        let explicit_schwab = sources
            .iter()
            .any(|source| source.provider_type == "charles_schwab");
        if client_id_present != secret_present {
            let missing = if client_id_present {
                "CHARLES_SCHWAB_CLIENT_SECRET"
            } else {
                "CHARLES_SCHWAB_CLIENT_ID"
            };
            return Err(ConfigError::Load(format!(
                "incomplete Charles Schwab credentials: {missing} must be set"
            )));
        }
        if explicit_schwab && !(client_id_present && secret_present) {
            return Err(ConfigError::Load(
                "CHARLES_SCHWAB_CLIENT_ID and CHARLES_SCHWAB_CLIENT_SECRET must be set for a charles_schwab source".to_string(),
            ));
        }
        if client_id_present && secret_present && !explicit_schwab {
            sources.push(DataSourceConfig::default_charles_schwab());
        }
        let config = MarketDataConfig {
            sources,
            eod_interval_seconds: self.market_data_eod_interval_seconds,
            refresh_batch_size: self.market_data_refresh_batch_size,
            reconcile_deferred: self.market_data_reconcile_deferred,
            provider_max_concurrency: self.market_data_provider_max_concurrency,
            provider_max_retries: self.market_data_provider_max_retries,
            provider_max_backoff_seconds: self.market_data_provider_max_backoff_seconds,
            run_scheduled_tasks: self.run_scheduled_tasks,
        };
        config
            .validate()
            .map_err(|e| ConfigError::Load(format!("MARKET_DATA_SOURCES validation: {e}")))?;
        Ok(config)
    }

    /// Validates cross-field configuration rules.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let client_id_present = !self.charles_schwab_client_id.trim().is_empty();
        let secret_present = !self.charles_schwab_client_secret.trim().is_empty();
        if client_id_present != secret_present {
            let missing = if client_id_present {
                "CHARLES_SCHWAB_CLIENT_SECRET"
            } else {
                "CHARLES_SCHWAB_CLIENT_ID"
            };
            return Err(ConfigError::Load(format!(
                "incomplete Charles Schwab credentials: {missing} must be set"
            )));
        }
        if !self.charles_schwab_redirect_uri.trim().is_empty()
            && !self
                .charles_schwab_redirect_uri
                .trim()
                .starts_with("https://")
        {
            return Err(ConfigError::Load(
                "CHARLES_SCHWAB_REDIRECT_URI must be an https:// URL".to_string(),
            ));
        }
        if self.auth_enabled {
            let jwt_secret = self.jwt_secret.trim();
            if jwt_secret.is_empty() {
                return Err(ConfigError::MissingJwtSecret);
            }
            if jwt_secret.len() < 32 {
                return Err(ConfigError::WeakJwtSecret);
            }
            if self.google_client_id.trim().is_empty() {
                return Err(ConfigError::Load(
                    "GOOGLE_CLIENT_ID must be set when AUTH_ENABLED=true".to_string(),
                ));
            }
            let emails = self.google_allowlist();
            if emails.iter().any(|email| !is_valid_email(email)) {
                return Err(ConfigError::Load(
                    "GOOGLE_ALLOWED_EMAILS contains an invalid email address".to_string(),
                ));
            }
            let primary = self.primary_owner_email.trim().to_lowercase();
            if !primary.is_empty() && !is_valid_email(&primary) {
                return Err(ConfigError::Load(
                    "PRIMARY_OWNER_EMAIL must be a valid email address".to_string(),
                ));
            }
            if primary.is_empty() && emails.is_empty() {
                return Err(ConfigError::Load(
                    "PRIMARY_OWNER_EMAIL or GOOGLE_ALLOWED_EMAILS must be set when AUTH_ENABLED=true"
                        .to_string(),
                ));
            }
        } else if !self.host_is_loopback() && !self.allow_unauthenticated {
            return Err(ConfigError::Load(
                "AUTH_ENABLED=false on a non-loopback bind requires ALLOW_UNAUTHENTICATED=true"
                    .to_string(),
            ));
        }

        if !(1..=5_000).contains(&self.data_load_max_identifiers) {
            return Err(ConfigError::Load(format!(
                "DATA_LOAD_MAX_IDENTIFIERS must be in 1..=5000 (got {})",
                self.data_load_max_identifiers
            )));
        }
        if !(1..=36_500).contains(&self.data_load_max_range_days) {
            return Err(ConfigError::Load(format!(
                "DATA_LOAD_MAX_RANGE_DAYS must be in 1..=36500 (got {})",
                self.data_load_max_range_days
            )));
        }
        if !(1..=10_000_000).contains(&self.data_load_max_identifier_days) {
            return Err(ConfigError::Load(format!(
                "DATA_LOAD_MAX_IDENTIFIER_DAYS must be in 1..=10000000 (got {})",
                self.data_load_max_identifier_days
            )));
        }
        if !(1..=32).contains(&self.data_load_max_concurrency) {
            return Err(ConfigError::Load(format!(
                "DATA_LOAD_MAX_CONCURRENCY must be in 1..=32 (got {})",
                self.data_load_max_concurrency
            )));
        }
        if !(1..=600).contains(&self.data_load_starts_per_minute) {
            return Err(ConfigError::Load(format!(
                "DATA_LOAD_STARTS_PER_MINUTE must be in 1..=600 (got {})",
                self.data_load_starts_per_minute
            )));
        }
        if !(1..=64).contains(&self.market_data_provider_max_concurrency) {
            return Err(ConfigError::Load(format!(
                "MARKET_DATA_PROVIDER_MAX_CONCURRENCY must be in 1..=64 (got {})",
                self.market_data_provider_max_concurrency
            )));
        }
        if !(1..=10).contains(&self.market_data_provider_max_retries) {
            return Err(ConfigError::Load(format!(
                "MARKET_DATA_PROVIDER_MAX_RETRIES must be in 1..=10 (got {})",
                self.market_data_provider_max_retries
            )));
        }
        if !(1..=300).contains(&self.market_data_provider_max_backoff_seconds) {
            return Err(ConfigError::Load(format!(
                "MARKET_DATA_PROVIDER_MAX_BACKOFF_SECONDS must be in 1..=300 (got {})",
                self.market_data_provider_max_backoff_seconds
            )));
        }
        for (name, value) in [
            (
                "AUTOMATION_RUN_RETENTION_DAYS",
                self.automation_run_retention_days,
            ),
            (
                "AUTOMATION_AUDIT_RETENTION_DAYS",
                self.automation_audit_retention_days,
            ),
            (
                "MORPHEUS_CONVERSATION_RETENTION_DAYS",
                self.morpheus_conversation_retention_days,
            ),
        ] {
            if value == 0 {
                return Err(ConfigError::Load(format!("{name} must be > 0")));
            }
        }
        if self.maintenance_interval_seconds == 0 {
            return Err(ConfigError::Load(
                "MAINTENANCE_INTERVAL_SECONDS must be > 0".to_string(),
            ));
        }
        // Length-validate the optional API key per spec's v1 contract.
        if !self.yahoo_finance_api_key.is_empty() {
            let len = self.yahoo_finance_api_key.len();
            if !(16..=256).contains(&len) {
                return Err(ConfigError::Load(format!(
                    "YAHOO_FINANCE_API_KEY length must be in 16..=256 (got {len})"
                )));
            }
        }
        // Bounds-check the timeout.
        if !(1..=600).contains(&self.yahoo_finance_timeout_seconds) {
            return Err(ConfigError::Load(format!(
                "YAHOO_FINANCE_TIMEOUT_SECONDS must be in 1..=600 (got {})",
                self.yahoo_finance_timeout_seconds
            )));
        }
        self.validate_temporal()?;
        if self.data_load_stale_after_seconds <= 0 {
            return Err(ConfigError::Load(
                "DATA_LOAD_STALE_AFTER_SECONDS must be >= 1".to_string(),
            ));
        }
        if self.bx_wealth_max_document_bytes == 0 {
            return Err(ConfigError::Load(
                "BX_WEALTH_MAX_DOCUMENT_BYTES must be > 0".to_string(),
            ));
        }
        if self.bx_wealth_corpus_dir.trim().is_empty() {
            return Err(ConfigError::Load(
                "BX_WEALTH_CORPUS_DIR must be non-empty".to_string(),
            ));
        }
        if self.bx_wealth_package_dir.trim().is_empty() {
            return Err(ConfigError::Load(
                "BX_WEALTH_PACKAGE_DIR must be non-empty".to_string(),
            ));
        }
        self.validate_automation()?;
        self.validate_morpheus()?;
        let embedding_base = self.document_embedding_base_url.trim();
        if !embedding_base.is_empty() {
            let url = reqwest::Url::parse(embedding_base).map_err(|error| {
                ConfigError::Load(format!(
                    "DOCUMENT_EMBEDDING_BASE_URL is not a valid URL: {error}"
                ))
            })?;
            if !matches!(url.scheme(), "http" | "https") {
                return Err(ConfigError::Load(
                    "DOCUMENT_EMBEDDING_BASE_URL must use http or https".to_string(),
                ));
            }
        }
        if !obolargus_core::verified::valid_embedding_dimensions(
            self.document_embedding_dimensions as u64,
        ) {
            return Err(ConfigError::Load(
                "DOCUMENT_EMBEDDING_DIMENSIONS must be > 0".to_string(),
            ));
        }
        if self.document_embedding_batch_size == 0 {
            return Err(ConfigError::Load(
                "DOCUMENT_EMBEDDING_BATCH_SIZE must be > 0".to_string(),
            ));
        }
        if !crate::verified::valid_document_embedding_timeout(
            self.document_embedding_timeout_seconds,
        ) {
            return Err(ConfigError::Load(
                "DOCUMENT_EMBEDDING_TIMEOUT_SECONDS must be in 1..=600".to_string(),
            ));
        }
        if !(1..=32).contains(&self.document_index_workers) {
            return Err(ConfigError::Load(
                "DOCUMENT_INDEX_WORKERS must be in 1..=32".to_string(),
            ));
        }
        if !(1..=500).contains(&self.document_search_candidates) {
            return Err(ConfigError::Load(
                "DOCUMENT_SEARCH_CANDIDATES must be in 1..=500".to_string(),
            ));
        }
        if self.document_search_rrf_k == 0 {
            return Err(ConfigError::Load(
                "DOCUMENT_SEARCH_RRF_K must be > 0".to_string(),
            ));
        }
        if self.document_search_rerank_top == 0 {
            return Err(ConfigError::Load(
                "DOCUMENT_SEARCH_RERANK_TOP must be > 0".to_string(),
            ));
        }
        if self.document_query_log_retention_days == 0 {
            return Err(ConfigError::Load(
                "DOCUMENT_QUERY_LOG_RETENTION_DAYS must be > 0".to_string(),
            ));
        }
        if !(1..=16).contains(&self.tax_ingest_workers) {
            return Err(ConfigError::Load(
                "TAX_INGEST_WORKERS must be in 1..=16".to_string(),
            ));
        }
        Ok(())
    }

    /// Parsed, lower-cased Google allowlist.
    pub fn google_allowlist(&self) -> Vec<String> {
        self.google_allowed_emails
            .split(',')
            .map(|email| email.trim().to_lowercase())
            .filter(|email| !email.is_empty())
            .collect()
    }

    /// Whether the configured bind address is loopback-only.
    fn host_is_loopback(&self) -> bool {
        let host = self.host.trim();
        host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .map(|ip| ip.is_loopback())
                .unwrap_or(false)
    }

    /// Fail-fast validation for the spec-032 Morpheus keys.
    fn validate_morpheus(&self) -> Result<(), ConfigError> {
        if self.morpheus_enabled && self.omniroute_api_key.trim().is_empty() {
            return Err(ConfigError::Load(
                "OMNIROUTE_API_KEY must be set when MORPHEUS_ENABLED=true".to_string(),
            ));
        }
        let url = reqwest::Url::parse(self.omniroute_base_url.trim()).map_err(|error| {
            ConfigError::Load(format!("OMNIROUTE_BASE_URL is not a valid URL: {error}"))
        })?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(ConfigError::Load(
                "OMNIROUTE_BASE_URL must use http or https".to_string(),
            ));
        }
        for (name, value) in [
            ("MORPHEUS_PROVIDER_LABEL", &self.morpheus_provider_label),
            ("MORPHEUS_MODEL", &self.morpheus_model),
            ("MORPHEUS_ACTOR_ID", &self.morpheus_actor_id),
        ] {
            if value.trim().is_empty() {
                return Err(ConfigError::Load(format!("{name} must be non-empty")));
            }
        }
        if !(0.0..=2.0).contains(&self.morpheus_temperature) {
            return Err(ConfigError::Load(
                "MORPHEUS_TEMPERATURE must be in 0.0..=2.0".to_string(),
            ));
        }
        if self.morpheus_tool_catalog.trim() != "all" {
            let ids: Vec<String> = self
                .morpheus_tool_catalog
                .split(',')
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
                .collect();
            obolargus_core::morpheus::tools::ToolCatalog::new(&ids)
                .map_err(|error| ConfigError::Load(format!("MORPHEUS_TOOL_CATALOG: {error}")))?;
        }
        for (name, value, min, max) in [
            (
                "MORPHEUS_MAX_MESSAGE_CHARS",
                self.morpheus_max_message_chars as u64,
                1,
                100_000,
            ),
            (
                "MORPHEUS_MAX_MESSAGE_BYTES",
                self.morpheus_max_message_bytes as u64,
                1,
                1_048_576,
            ),
            (
                "MORPHEUS_MAX_CONTEXT_MESSAGES",
                self.morpheus_max_context_messages as u64,
                1,
                100,
            ),
            (
                "MORPHEUS_MAX_CONTEXT_CHARS",
                self.morpheus_max_context_chars as u64,
                1_000,
                400_000,
            ),
            (
                "MORPHEUS_MAX_REACT_STEPS",
                u64::from(self.morpheus_max_react_steps),
                1,
                50,
            ),
            (
                "MORPHEUS_MAX_PROVIDER_CALLS",
                u64::from(self.morpheus_max_provider_calls),
                1,
                50,
            ),
            (
                "MORPHEUS_QUEUE_MAX_PER_CONVERSATION",
                u64::from(self.morpheus_queue_max_per_conversation),
                1,
                50,
            ),
            (
                "MORPHEUS_MAX_CONCURRENT_TURNS",
                u64::from(self.morpheus_max_concurrent_turns),
                1,
                64,
            ),
            (
                "MORPHEUS_APPROVAL_TIMEOUT_SECONDS",
                self.morpheus_approval_timeout_seconds,
                30,
                3_600,
            ),
        ] {
            if !(min..=max).contains(&value) {
                return Err(ConfigError::Load(format!(
                    "{name} must be in {min}..={max} (got {value})"
                )));
            }
        }
        if !(0.0..=0.9).contains(&self.morpheus_context_reserve_share) {
            return Err(ConfigError::Load(
                "MORPHEUS_CONTEXT_RESERVE_SHARE must be in 0.0..=0.9".to_string(),
            ));
        }
        if self.morpheus_context_window_tokens != 0
            && !(1_000..=10_000_000).contains(&self.morpheus_context_window_tokens)
        {
            return Err(ConfigError::Load(
                "MORPHEUS_CONTEXT_WINDOW_TOKENS must be 0 or in 1000..=10000000".to_string(),
            ));
        }
        for (name, value, min, max) in [
            (
                "MORPHEUS_CONTEXT_RESERVE_MIN_TOKENS",
                self.morpheus_context_reserve_min_tokens as u64,
                0,
                1_000_000,
            ),
            (
                "MORPHEUS_COMPACTION_KEEP_TOKENS",
                self.morpheus_compaction_keep_tokens as u64,
                100,
                1_000_000,
            ),
            (
                "MORPHEUS_COMPACTION_TIMEOUT_SECONDS",
                self.morpheus_compaction_timeout_seconds,
                1,
                600,
            ),
            (
                "MORPHEUS_COMPACTION_MAX_ATTEMPTS",
                u64::from(self.morpheus_compaction_max_attempts),
                1,
                10,
            ),
            (
                "MORPHEUS_COMPACTION_MAX_SUMMARY_BYTES",
                self.morpheus_compaction_max_summary_bytes as u64,
                1_024,
                4_194_304,
            ),
            (
                "MORPHEUS_SKILL_MAX_CATALOG_ENTRIES",
                self.morpheus_skill_max_catalog_entries as u64,
                1,
                500,
            ),
            (
                "MORPHEUS_SKILL_MAX_BODY_CHARS",
                self.morpheus_skill_max_body_chars as u64,
                100,
                100_000,
            ),
            (
                "MORPHEUS_SKILL_REQUEST_TIMEOUT_SECONDS",
                self.morpheus_skill_request_timeout_seconds,
                1,
                300,
            ),
        ] {
            if !(min..=max).contains(&value) {
                return Err(ConfigError::Load(format!(
                    "{name} must be in {min}..={max} (got {value})"
                )));
            }
        }
        if self.morpheus_tool_timeout_seconds > self.morpheus_turn_max_seconds
            || self.morpheus_ui_action_timeout_seconds > self.morpheus_turn_max_seconds
        {
            return Err(ConfigError::Load(
                "tool/UI timeout must not exceed MORPHEUS_TURN_MAX_SECONDS".to_string(),
            ));
        }
        Ok(())
    }

    /// Fail-fast validation for the spec-030 automation keys.
    fn validate_automation(&self) -> Result<(), ConfigError> {
        if self.automation_actor_id.trim().is_empty() {
            return Err(ConfigError::Load(
                "AUTOMATION_ACTOR_ID must be non-empty".to_string(),
            ));
        }
        for (name, value) in [
            (
                "AUTOMATION_MAX_CONCURRENT_RUNS",
                self.automation_max_concurrent_runs,
            ),
            (
                "AUTOMATION_MAX_CONCURRENT_RUNS_PER_FLOW",
                self.automation_max_concurrent_runs_per_flow,
            ),
            (
                "AUTOMATION_MAX_SSE_STREAMS",
                self.automation_max_sse_streams,
            ),
            (
                "AUTOMATION_API_TRIGGER_RATE_LIMIT_PER_MINUTE",
                self.automation_api_trigger_rate_limit_per_minute,
            ),
        ] {
            if value == 0 {
                return Err(ConfigError::Load(format!("{name} must be >= 1")));
            }
        }
        for (name, value) in [
            (
                "AUTOMATION_SCHEDULER_INTERVAL_SECONDS",
                self.automation_scheduler_interval_seconds,
            ),
            (
                "AUTOMATION_SSE_POLL_INTERVAL_MS",
                self.automation_sse_poll_interval_ms,
            ),
            (
                "AUTOMATION_MAX_MESSAGES_PER_RUN",
                self.automation_max_messages_per_run,
            ),
            (
                "AUTOMATION_MAX_MESSAGES_PER_NODE",
                self.automation_max_messages_per_node,
            ),
            (
                "AUTOMATION_MAX_RUN_DURATION_SECONDS",
                self.automation_max_run_duration_seconds,
            ),
            (
                "AUTOMATION_IDLE_TIMEOUT_MS",
                self.automation_idle_timeout_ms,
            ),
        ] {
            if value == 0 {
                return Err(ConfigError::Load(format!("{name} must be >= 1")));
            }
        }
        for (name, value) in [
            ("AUTOMATION_MAX_FLOW_BYTES", self.automation_max_flow_bytes),
            (
                "AUTOMATION_MAX_INPUT_BYTES",
                self.automation_max_input_bytes,
            ),
            (
                "AUTOMATION_MAX_MESSAGE_BYTES",
                self.automation_max_message_bytes,
            ),
            (
                "AUTOMATION_MAX_OUTPUT_BYTES",
                self.automation_max_output_bytes,
            ),
            (
                "AUTOMATION_MAX_CONTEXT_BYTES",
                self.automation_max_context_bytes,
            ),
            (
                "AUTOMATION_DEBUG_BUFFER_SIZE",
                self.automation_debug_buffer_size,
            ),
        ] {
            if value == 0 {
                return Err(ConfigError::Load(format!("{name} must be >= 1")));
            }
        }
        if self.automation_max_subflow_depth == 0 {
            return Err(ConfigError::Load(
                "AUTOMATION_MAX_SUBFLOW_DEPTH must be >= 1".to_string(),
            ));
        }
        Ok(())
    }
}

impl AppConfig {
    /// Fail-fast validation for the spec-021 keys.
    ///
    /// A zero interval, concurrency, or queue would either spin or drop
    /// data, so none of them is accepted.
    pub fn validate_temporal(&self) -> Result<(), ConfigError> {
        if self.temporal_future_tolerance_seconds > 86_400 {
            return Err(ConfigError::Load(format!(
                "OBO_TEMPORAL_FUTURE_TOLERANCE_SECONDS must be <= 86400 (got {})",
                self.temporal_future_tolerance_seconds
            )));
        }
        if self.temporal_ingest_interval_seconds == 0 {
            return Err(ConfigError::Load(
                "OBO_TEMPORAL_INGEST_INTERVAL_SECONDS must be >= 1".to_string(),
            ));
        }
        if !(1..=1024).contains(&self.temporal_ingest_concurrency) {
            return Err(ConfigError::Load(format!(
                "OBO_TEMPORAL_INGEST_CONCURRENCY must be in 1..=1024 (got {})",
                self.temporal_ingest_concurrency
            )));
        }
        if self.temporal_ingest_max_queue == 0 {
            return Err(ConfigError::Load(
                "OBO_TEMPORAL_INGEST_MAX_QUEUE must be >= 1".to_string(),
            ));
        }
        if !(1..=24).contains(&self.temporal_partition_ahead_months) {
            return Err(ConfigError::Load(format!(
                "OBO_TEMPORAL_PARTITION_AHEAD_MONTHS must be in 1..=24 (got {})",
                self.temporal_partition_ahead_months
            )));
        }
        if !matches!(
            self.temporal_price_source_policy.as_str(),
            "priority" | "named" | "first_non_empty"
        ) {
            return Err(ConfigError::Load(format!(
                "OBO_TEMPORAL_PRICE_SOURCE_POLICY must be one of priority|named|first_non_empty (got {:?})",
                self.temporal_price_source_policy
            )));
        }
        Ok(())
    }
}

/// Errors produced while loading [`AppConfig`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// The environment value was missing or failed to parse.
    Load(String),
    /// Auth is enabled but no `JWT_SECRET` was provided.
    MissingJwtSecret,
    /// Auth is enabled but `JWT_SECRET` is shorter than 32 bytes.
    WeakJwtSecret,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Load(detail) => write!(f, "failed to load configuration: {detail}"),
            Self::MissingJwtSecret => {
                write!(f, "AUTH_ENABLED is true but JWT_SECRET is not set")
            }
            Self::WeakJwtSecret => write!(
                f,
                "AUTH_ENABLED is true but JWT_SECRET must be at least 32 bytes"
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Minimal email-shape check for the allowlist; Google is the real verifier.
fn is_valid_email(email: &str) -> bool {
    let email = email.trim();
    if email.is_empty() || email.chars().any(char::is_whitespace) {
        return false;
    }
    let Some((local, domain)) = email.split_once('@') else {
        return false;
    };
    !local.is_empty()
        && !domain.is_empty()
        && domain.contains('.')
        && !domain.starts_with('.')
        && !domain.ends_with('.')
}

#[cfg(test)]
mod tests {
    use envconfig::Envconfig;

    use super::AppConfig;
    use std::collections::HashMap;

    fn map() -> HashMap<String, String> {
        HashMap::from([
            ("AUTH_ENABLED".to_string(), "false".to_string()),
            ("RUN_SCHEDULED_TASKS".to_string(), "false".to_string()),
        ])
    }

    #[test]
    fn applies_defaults_when_no_variables_are_set() {
        let config = AppConfig::init_from_hashmap(&map()).unwrap();
        assert_eq!(config.host, "127.0.0.1");
        assert_eq!(config.port, 8000);
        assert_eq!(config.rust_log, "info");
        assert_eq!(config.database_url(), None);
        assert!(!config.auth_enabled);
        assert!(!config.run_scheduled_tasks);
        assert_eq!(config.market_data_eod_interval_seconds, 86_400);
        assert!(config.market_data_reconcile_deferred);
    }

    #[test]
    fn applies_environment_overrides() {
        let env = HashMap::from([
            ("APP_HOST".to_string(), "0.0.0.0".to_string()),
            ("APP_PORT".to_string(), "9000".to_string()),
            ("RUST_LOG".to_string(), "debug".to_string()),
            (
                "CORS_ALLOWED_ORIGINS".to_string(),
                "http://a, http://b".to_string(),
            ),
            (
                "MARKET_DATA_EOD_INTERVAL_SECONDS".to_string(),
                "60".to_string(),
            ),
        ]);
        let config = AppConfig::init_from_hashmap(&env).unwrap();
        assert_eq!(config.host, "0.0.0.0");
        assert_eq!(config.port, 9000);
        assert_eq!(config.rust_log, "debug");
        assert_eq!(config.cors_origins(), vec!["http://a", "http://b"]);
        assert_eq!(config.market_data_eod_interval_seconds, 60);
    }

    #[test]
    fn database_url_is_absent_when_empty() {
        let config = AppConfig::init_from_hashmap(&map()).unwrap();
        assert_eq!(config.database_url(), None);

        let env = HashMap::from([("DATABASE_URL".to_string(), "postgres://u@h/db".to_string())]);
        let config = AppConfig::init_from_hashmap(&env).unwrap();
        assert_eq!(config.database_url(), Some("postgres://u@h/db"));
    }

    #[test]
    fn fails_to_load_when_a_value_does_not_parse() {
        let env = HashMap::from([("APP_PORT".to_string(), "not-a-port".to_string())]);
        assert!(AppConfig::init_from_hashmap(&env).is_err());
    }

    #[test]
    fn validation_requires_jwt_secret_when_auth_enabled() {
        let config = AppConfig::init_from_hashmap(&map()).unwrap();
        assert!(!config.auth_enabled);
        assert_eq!(config.validate(), Ok(()));

        let mut auth_enabled = config.clone();
        auth_enabled.auth_enabled = true;
        assert_eq!(
            auth_enabled.validate(),
            Err(super::ConfigError::MissingJwtSecret)
        );

        let mut with_secret = config.clone();
        with_secret.auth_enabled = true;
        with_secret.jwt_secret = "test-secret-that-is-at-least-32-bytes".to_string();
        with_secret.google_client_id = "client.apps.googleusercontent.com".to_string();
        with_secret.google_allowed_emails = "a@example.com, b@example.com".to_string();
        with_secret.primary_owner_email = "a@example.com".to_string();
        assert_eq!(with_secret.validate(), Ok(()));

        with_secret.jwt_secret = "short".to_string();
        assert_eq!(
            with_secret.validate(),
            Err(super::ConfigError::WeakJwtSecret)
        );
    }

    #[test]
    fn api_key_length_is_validated() {
        let mut config = AppConfig::init_from_hashmap(&map()).unwrap();
        config.yahoo_finance_api_key = "short".to_string();
        assert!(config.validate().is_err());
        config.yahoo_finance_api_key = "x".repeat(257);
        assert!(config.validate().is_err());
        config.yahoo_finance_api_key = "0123456789abcdef".to_string();
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn timeout_bounds_are_validated() {
        let mut config = AppConfig::init_from_hashmap(&map()).unwrap();
        config.yahoo_finance_timeout_seconds = 0;
        assert!(config.validate().is_err());
        config.yahoo_finance_timeout_seconds = 60;
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn both_schwab_credentials_auto_register_priority_five_before_yahoo() {
        let mut config = AppConfig::init_from_hashmap(&map()).unwrap();
        config.charles_schwab_client_id = "client-id".to_string();
        config.charles_schwab_client_secret = "client-secret".to_string();
        let market = config.market_data_config().expect("config");
        assert_eq!(market.sources.len(), 2);
        let schwab = market
            .sources
            .iter()
            .find(|s| s.provider_type == "charles_schwab")
            .expect("schwab source");
        assert_eq!(schwab.source_id, "charles_schwab");
        assert_eq!(schwab.priority, 5);
        assert!(schwab.enabled);
        let yahoo = market
            .sources
            .iter()
            .find(|s| s.provider_type == "yahoo_finance")
            .expect("yahoo source");
        assert!(schwab.priority < yahoo.priority);
    }

    #[test]
    fn explicit_schwab_source_overrides_auto_registration() {
        let mut config = AppConfig::init_from_hashmap(&map()).unwrap();
        config.charles_schwab_client_id = "client-id".to_string();
        config.charles_schwab_client_secret = "client-secret".to_string();
        config.market_data_sources = r#"[{"source_id":"custom_schwab","display_name":"Custom Schwab","provider_type":"charles_schwab","enabled":false,"priority":42,"supported_schemes":["TICKER"]}]"#.to_string();
        let market = config.market_data_config().expect("config");
        let schwab: Vec<_> = market
            .sources
            .iter()
            .filter(|s| s.provider_type == "charles_schwab")
            .collect();
        assert_eq!(schwab.len(), 1);
        assert_eq!(schwab[0].source_id, "custom_schwab");
        assert_eq!(schwab[0].priority, 42);
        assert!(!schwab[0].enabled);
    }

    #[test]
    fn partial_or_missing_schwab_credentials_are_actionable_and_secret_free() {
        let mut config = AppConfig::init_from_hashmap(&map()).unwrap();
        config.charles_schwab_client_id = "only-id".to_string();
        let err = config.market_data_config().expect_err("partial");
        let msg = err.to_string();
        assert!(msg.contains("CHARLES_SCHWAB_CLIENT_SECRET"), "{msg}");
        assert!(!msg.contains("only-id"));

        let mut config = AppConfig::init_from_hashmap(&map()).unwrap();
        config.market_data_sources = r#"[{"source_id":"charles_schwab","provider_type":"charles_schwab","display_name":"Schwab","priority":5}]"#.to_string();
        let err = config.market_data_config().expect_err("missing creds");
        assert!(err.to_string().contains("CHARLES_SCHWAB_CLIENT_ID"));
    }

    #[test]
    fn absent_schwab_credentials_leave_default_sources_unchanged() {
        let config = AppConfig::init_from_hashmap(&map()).unwrap();
        let market = config.market_data_config().expect("config");
        assert_eq!(market.sources.len(), 1);
        assert_eq!(market.sources[0].provider_type, "yahoo_finance");
    }

    #[test]
    fn market_data_config_default_is_valid() {
        let app_config = AppConfig::init_from_hashmap(&map()).unwrap();
        let market_data = app_config.market_data_config().expect("market_data config");
        assert_eq!(market_data.sources.len(), 1);
        assert_eq!(market_data.sources[0].source_id, "yahoo_finance");
    }

    #[test]
    fn market_data_sources_invalid_json_fails_fast() {
        let mut app_config = AppConfig::init_from_hashmap(&map()).unwrap();
        app_config.market_data_sources = "not json".to_string();
        let result = app_config.market_data_config();
        assert!(matches!(
            result,
            Err(super::ConfigError::Load(ref msg)) if msg.contains("MARKET_DATA_SOURCES")
        ));
    }

    #[test]
    fn market_data_sources_with_duplicate_ids_validates_uniqueness() {
        let json = r#"[{"source_id":"a","display_name":"A","provider_type":"yahoo_finance","enabled":true,"priority":1,"supported_schemes":["TICKER"]},{"source_id":"a","display_name":"A2","provider_type":"yahoo_finance","enabled":true,"priority":2,"supported_schemes":["TICKER"]}]"#;
        let mut app_config = AppConfig::init_from_hashmap(&map()).unwrap();
        app_config.market_data_sources = json.to_string();
        let result = app_config.market_data_config();
        assert!(
            matches!(result, Err(super::ConfigError::Load(ref msg)) if msg.contains("duplicate"))
        );
    }

    #[test]
    fn auth_allowlist_accepts_empty_and_unbounded_lists() {
        let mut config = AppConfig {
            auth_enabled: true,
            jwt_secret: "test-secret-that-is-at-least-32-bytes".to_string(),
            google_client_id: "client.apps.googleusercontent.com".to_string(),
            google_allowed_emails: String::new(),
            primary_owner_email: "primary@example.com".to_string(),
            ..AppConfig::default()
        };

        assert_eq!(config.validate(), Ok(()), "empty allowlist is allowed");

        config.google_allowed_emails = "a@example.com".to_string();
        assert_eq!(config.validate(), Ok(()), "one account is allowed");

        config.google_allowed_emails = (1..=20)
            .map(|index| format!("user{index}@example.com"))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(config.validate(), Ok(()), "no upper bound");

        config.google_allowed_emails = "not-an-email".to_string();
        assert!(config.validate().is_err());

        config.google_allowed_emails = String::new();
        config.primary_owner_email = String::new();
        assert!(config.validate().is_err(), "primary owner is required");

        config.primary_owner_email = "not-an-email".to_string();
        assert!(config.validate().is_err(), "primary owner must be an email");

        config.primary_owner_email = "carol@example.com".to_string();
        assert_eq!(
            config.validate(),
            Ok(()),
            "primary owner need not be allowlisted"
        );
    }

    #[test]
    fn unauthenticated_non_loopback_bind_requires_override() {
        let mut config = AppConfig {
            host: "0.0.0.0".to_string(),
            auth_enabled: false,
            ..AppConfig::default()
        };
        assert!(config.validate().is_err());
        config.allow_unauthenticated = true;
        assert_eq!(config.validate(), Ok(()));
        config.host = "127.0.0.1".to_string();
        config.allow_unauthenticated = false;
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn load_and_provider_limits_are_bounded() {
        let mut config = AppConfig {
            data_load_max_identifiers: 0,
            ..AppConfig::default()
        };
        assert!(config.validate().is_err());
        config.data_load_max_identifiers = 500;
        config.data_load_max_concurrency = 33;
        assert!(config.validate().is_err());
        config.data_load_max_concurrency = 32;
        config.market_data_provider_max_retries = 0;
        assert!(config.validate().is_err());
        config.market_data_provider_max_retries = 3;
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn temporal_defaults_match_the_contract() {
        let config = AppConfig::init_from_hashmap(&map()).unwrap();
        assert_eq!(config.temporal_future_tolerance_seconds, 300);
        assert_eq!(config.temporal_ingest_interval_seconds, 60);
        assert_eq!(config.temporal_ingest_concurrency, 4);
        assert_eq!(config.temporal_ingest_max_queue, 10_000);
        assert_eq!(config.temporal_partition_ahead_months, 2);
        assert_eq!(config.temporal_price_source_policy, "priority");
        config.validate_temporal().expect("defaults are valid");
    }

    #[test]
    fn temporal_validation_rejects_zero_and_inverted_values() {
        let base = AppConfig::default();

        let mut zero_interval = base.clone();
        zero_interval.temporal_ingest_interval_seconds = 0;
        assert!(zero_interval.validate_temporal().is_err());

        let mut zero_concurrency = base.clone();
        zero_concurrency.temporal_ingest_concurrency = 0;
        assert!(zero_concurrency.validate_temporal().is_err());

        let mut zero_queue = base.clone();
        zero_queue.temporal_ingest_max_queue = 0;
        assert!(zero_queue.validate_temporal().is_err());

        let mut bad_policy = base.clone();
        bad_policy.temporal_price_source_policy = "loudest".to_string();
        assert!(bad_policy.validate_temporal().is_err());

        let mut absurd_tolerance = base;
        absurd_tolerance.temporal_future_tolerance_seconds = 86_401;
        assert!(absurd_tolerance.validate_temporal().is_err());
    }

    #[test]
    fn temporal_keys_accept_environment_overrides() {
        let env = HashMap::from([
            (
                "OBO_TEMPORAL_INGEST_CONCURRENCY".to_string(),
                "8".to_string(),
            ),
            (
                "OBO_TEMPORAL_PRICE_SOURCE_POLICY".to_string(),
                "named".to_string(),
            ),
        ]);
        let config = AppConfig::init_from_hashmap(&env).unwrap();
        assert_eq!(config.temporal_ingest_concurrency, 8);
        assert_eq!(config.temporal_price_source_policy, "named");
    }

    #[test]
    fn morpheus_requires_key_when_enabled() {
        let config = AppConfig {
            morpheus_enabled: true,
            omniroute_api_key: String::new(),
            ..AppConfig::default()
        };
        let error = config.validate().expect_err("missing key must fail");
        assert!(format!("{error}").contains("OMNIROUTE_API_KEY"));
    }

    #[test]
    fn morpheus_accepts_a_valid_provider_configuration() {
        let config = AppConfig {
            morpheus_enabled: true,
            omniroute_api_key: "test-key".to_string(),
            omniroute_base_url: "http://omniroute:20128/v1".to_string(),
            morpheus_model: "auto".to_string(),
            ..AppConfig::default()
        };
        config.validate().expect("valid Morpheus config");
    }

    #[test]
    fn morpheus_rejects_unknown_catalog_ids() {
        let config = AppConfig {
            morpheus_tool_catalog: "assets.search,nope".to_string(),
            ..AppConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn cors_origins_trim_and_drop_empty_entries() {
        let config = AppConfig {
            cors_allowed_origins: " , http://a ,, http://b , ".to_string(),
            ..AppConfig::default()
        };
        assert_eq!(config.cors_origins(), vec!["http://a", "http://b"]);
    }

    #[test]
    fn blank_database_url_is_absent() {
        let config = AppConfig {
            database_url: "   ".to_string(),
            ..AppConfig::default()
        };
        assert_eq!(config.database_url(), None);
    }

    #[test]
    fn custom_market_data_sources_are_parsed() {
        let config = AppConfig {
            market_data_sources: r#"[{"source_id":"custom","display_name":"Custom","provider_type":"yahoo_finance","enabled":true,"priority":1,"supported_schemes":["TICKER"]}]"#.to_string(),
            ..AppConfig::default()
        };
        let market_data = config.market_data_config().expect("custom source parses");
        assert_eq!(market_data.sources.len(), 1);
        assert_eq!(market_data.sources[0].source_id, "custom");
    }

    #[test]
    fn automation_validation_covers_actor_and_zero_bounds() {
        let base = AppConfig::default();
        base.validate().expect("defaults are valid");

        let mut empty_actor = base.clone();
        empty_actor.automation_actor_id = "  ".to_string();
        assert!(empty_actor.validate().is_err());

        let mut zero_runs = base.clone();
        zero_runs.automation_max_concurrent_runs = 0;
        assert!(zero_runs.validate().is_err());

        let mut zero_interval = base.clone();
        zero_interval.automation_scheduler_interval_seconds = 0;
        assert!(zero_interval.validate().is_err());

        let mut zero_bytes = base.clone();
        zero_bytes.automation_max_flow_bytes = 0;
        assert!(zero_bytes.validate().is_err());

        let mut zero_depth = base;
        zero_depth.automation_max_subflow_depth = 0;
        assert!(zero_depth.validate().is_err());
    }

    #[test]
    fn morpheus_validation_covers_url_labels_temperature_and_bounds() {
        let base = AppConfig {
            morpheus_enabled: true,
            omniroute_api_key: "test-key".to_string(),
            ..AppConfig::default()
        };
        base.validate().expect("valid Morpheus defaults");

        let mut bad_url = base.clone();
        bad_url.omniroute_base_url = "not a url".to_string();
        assert!(bad_url.validate().is_err());

        let mut bad_scheme = base.clone();
        bad_scheme.omniroute_base_url = "ftp://omniroute/v1".to_string();
        assert!(bad_scheme.validate().is_err());

        let mut empty_label = base.clone();
        empty_label.morpheus_provider_label = " ".to_string();
        assert!(empty_label.validate().is_err());

        let mut empty_model = base.clone();
        empty_model.morpheus_model = String::new();
        assert!(empty_model.validate().is_err());

        let mut empty_actor = base.clone();
        empty_actor.morpheus_actor_id = String::new();
        assert!(empty_actor.validate().is_err());

        let mut hot = base.clone();
        hot.morpheus_temperature = 2.1;
        assert!(hot.validate().is_err());

        let mut too_many_chars = base.clone();
        too_many_chars.morpheus_max_message_chars = 100_001;
        assert!(too_many_chars.validate().is_err());

        let mut too_many_steps = base.clone();
        too_many_steps.morpheus_max_react_steps = 51;
        assert!(too_many_steps.validate().is_err());

        let mut timeout_overflow = base;
        timeout_overflow.morpheus_tool_timeout_seconds = 301;
        assert!(timeout_overflow.validate().is_err());
    }

    #[test]
    fn config_error_display_covers_both_variants() {
        let load = super::ConfigError::Load("detail".to_string());
        assert_eq!(load.to_string(), "failed to load configuration: detail");
        let missing = super::ConfigError::MissingJwtSecret;
        assert_eq!(
            missing.to_string(),
            "AUTH_ENABLED is true but JWT_SECRET is not set"
        );
    }

    #[test]
    fn compaction_and_skill_settings_are_validated() {
        let mut config = AppConfig::init_from_hashmap(&map()).unwrap();
        assert_eq!(config.validate(), Ok(()));
        config.morpheus_context_reserve_share = 0.95;
        assert!(config.validate().is_err());
        config.morpheus_context_reserve_share = 0.15;
        config.morpheus_context_window_tokens = 500;
        assert!(config.validate().is_err());
        config.morpheus_context_window_tokens = 0;
        config.morpheus_compaction_keep_tokens = 0;
        assert!(config.validate().is_err());
        config.morpheus_compaction_keep_tokens = 15_000;
        config.morpheus_skill_max_body_chars = 0;
        assert!(config.validate().is_err());
        config.morpheus_skill_max_body_chars = 16_000;
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn document_index_settings_have_defaults_and_bounds() {
        let base = AppConfig::default();
        assert_eq!(base.document_embedding_model, "text-embedding-3-small");
        assert_eq!(base.document_embedding_dimensions, 1536);
        assert!(base.document_embedding_base_url.is_empty());
        assert!(base.document_embedding_api_key.is_empty());
        let mut bad_base = base.clone();
        bad_base.document_embedding_base_url = "not-a-url".to_string();
        assert!(bad_base.validate().is_err());
        let mut malformed_url = base.clone();
        malformed_url.document_embedding_base_url = "http://".to_string();
        assert!(malformed_url.validate().is_err());
        let mut bad_scheme = base.clone();
        bad_scheme.document_embedding_base_url = "ftp://embeddings.example/v1".to_string();
        assert!(bad_scheme.validate().is_err());
        let mut dedicated_base = base.clone();
        dedicated_base.document_embedding_base_url =
            "https://opencode.ai/inference/go/openai/v1".to_string();
        dedicated_base
            .validate()
            .expect("valid dedicated embedding base");
        assert_eq!(base.document_search_rrf_k, 60);
        assert_eq!(base.document_embedding_batch_size, 64);
        base.validate().expect("defaults valid in test mode");
        let mut bad = base.clone();
        bad.document_embedding_dimensions = 0;
        assert!(bad.validate().is_err());
        let mut bad = base.clone();
        bad.document_index_workers = 0;
        assert!(bad.validate().is_err());
        let mut bad = base.clone();
        bad.document_search_rrf_k = 0;
        assert!(bad.validate().is_err());
        let mut bad = base;
        bad.document_query_log_retention_days = 0;
        assert!(bad.validate().is_err());
    }

    #[test]
    fn optional_integrations_and_validation_bounds_cover_all_errors() {
        let base = AppConfig::default();
        assert!(!base.schwab_credentials_present());
        let mut paired = base.clone();
        paired.charles_schwab_client_id = "id".to_string();
        paired.charles_schwab_client_secret = "secret".to_string();
        assert!(paired.schwab_credentials_present());
        paired.market_data_config().expect("paired schwab config");

        let mut id_only = base.clone();
        id_only.charles_schwab_client_id = "id".to_string();
        assert!(id_only.validate().is_err());
        assert!(id_only.market_data_config().is_err());
        let mut secret_only = base.clone();
        secret_only.charles_schwab_client_secret = "secret".to_string();
        assert!(secret_only.validate().is_err());
        assert!(secret_only.market_data_config().is_err());
        let mut bad_redirect = paired;
        bad_redirect.charles_schwab_redirect_uri = "http://example.com/cb".to_string();
        assert!(bad_redirect.validate().is_err());

        let mut auth = base.clone();
        auth.auth_enabled = true;
        auth.jwt_secret = "x".repeat(32);
        auth.primary_owner_email = "primary@example.com".to_string();
        assert!(auth.validate().is_err());
        auth.google_client_id = "client".to_string();
        auth.validate().expect("valid auth configuration");
        let mut bad_allowlist = auth.clone();
        bad_allowlist.google_allowed_emails = "bad-email".to_string();
        assert!(bad_allowlist.validate().is_err());
        let mut bad_primary = auth.clone();
        bad_primary.primary_owner_email = "bad-email".to_string();
        assert!(bad_primary.validate().is_err());
        let mut no_owner = auth.clone();
        no_owner.primary_owner_email = String::new();
        no_owner.google_allowed_emails = String::new();
        assert!(no_owner.validate().is_err());
        let mut weak = base.clone();
        weak.auth_enabled = true;
        weak.jwt_secret = "short".to_string();
        assert!(weak.validate().is_err());
        assert!(
            super::ConfigError::WeakJwtSecret
                .to_string()
                .contains("32 bytes")
        );

        let check = |mutate: fn(&mut AppConfig)| {
            let mut config = base.clone();
            mutate(&mut config);
            assert!(config.validate().is_err());
        };
        check(|c| c.data_load_max_identifiers = 0);
        check(|c| c.data_load_max_range_days = 0);
        check(|c| c.data_load_max_identifier_days = 0);
        check(|c| c.data_load_max_concurrency = 0);
        check(|c| c.data_load_starts_per_minute = 0);
        check(|c| c.market_data_provider_max_concurrency = 0);
        check(|c| c.market_data_provider_max_retries = 0);
        check(|c| c.market_data_provider_max_backoff_seconds = 0);
        check(|c| c.automation_run_retention_days = 0);
        check(|c| c.automation_audit_retention_days = 0);
        check(|c| c.morpheus_conversation_retention_days = 0);
        check(|c| c.maintenance_interval_seconds = 0);
        check(|c| c.data_load_stale_after_seconds = 0);
        check(|c| c.bx_wealth_max_document_bytes = 0);
        check(|c| c.bx_wealth_corpus_dir = String::new());
        check(|c| c.bx_wealth_package_dir = String::new());
        check(|c| c.document_embedding_batch_size = 0);
        check(|c| c.document_embedding_timeout_seconds = 0);
        check(|c| c.document_search_candidates = 0);
        check(|c| c.document_search_rerank_top = 0);
        check(|c| c.temporal_partition_ahead_months = 25);
        check(|c| c.yahoo_finance_api_key = "short".to_string());
        check(|c| c.yahoo_finance_timeout_seconds = 0);
    }

    #[test]
    fn tax_config_defaults_and_bounds() {
        let mut config = AppConfig::default();
        assert_eq!(config.tax_ingest_workers, 2);
        assert_eq!(config.tax_ocr_models_dir, "");
        assert_eq!(config.tax_archive_folder, "");
        config.tax_ingest_workers = 0;
        assert!(config.validate().is_err());
        config.tax_ingest_workers = 17;
        assert!(config.validate().is_err());
        config.tax_ingest_workers = 16;
        assert!(config.validate().is_ok());
    }
}
