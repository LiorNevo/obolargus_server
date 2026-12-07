# obolargus-server

Axum REST API backend for Obolargus. A git submodule of the parent Obolargus
repository. Design: `../specs/architecture/`; feature: `../specs/001-boilerplate-submodules/`.

## Contents

- `config.rs` — `AppConfig` via `envconfig` (`APP_HOST`, `APP_PORT`,
  `DATABASE_URL`, `JWT_*`, `CORS_ALLOWED_ORIGINS`, `AUTH_ENABLED`,
  `GOOGLE_CLIENT_ID`, `GOOGLE_ALLOWED_EMAILS`, `PRIMARY_OWNER_EMAIL`,
  `ALLOW_UNAUTHENTICATED`) with fail-fast validation per
  `../specs/001-boilerplate-submodules/contracts/config-contract.md`.
- `auth/` — Google ID-token verification (`google.rs`), application HS256
  access/refresh tokens (`jwt.rs`), the actor registry (`actor.rs`),
  default-deny middleware (`middleware.rs`), the failed-sign-in limiter
  (`rate_limit.rs`), and the startup owner bootstrap (`bootstrap.rs`).
- `routes/auth.rs` — public `POST /api/auth/login` and
  `POST /api/auth/refresh`.
- `routes/health.rs` — `GET /health` → `{status, version, [database]}` per
  `../specs/001-boilerplate-submodules/contracts/health-check.md`.
- `lib.rs` — `AppState`, `api_router()`, `openapi_document()`, `router()`,
  `connect_database()`, `serve()`.
- `docs.rs` — interactive Swagger UI, OpenAPI JSON document and the `/` →
  `/swagger-ui/` redirect.
- `main.rs` — fail-fast config load, tracing init, bind and serve.
- `automation/` — run executor, scheduler, audit actor, SSE projection, and
  host state (spec 030).
- `bx_wealth/` — owner scoping for the BX Wealth workspace.
- `morpheus/` — provider runtime, engine, SSE stream, scheduler, recovery,
  compaction, surfaces, tools, and state.
- `market_data_provider/` — Yahoo provider and the test mock.
- `tasks/` — end-of-day market-data refresh and maintenance loops.
- `routes/` — one module per feature: `assets`, `auth`, `automation/`,
  `bx_wealth/`, `calendar`, `data_load`, `domain`, `health`, `imports/`,
  `load_cancellation`, `market_data`, `morpheus/`, `temporal`.
- `imports_state.rs` — import runtime state shared by the import routes.


## Reserved configuration keys

The following keys are parsed, defaulted, and validated at startup but do not
currently change runtime behaviour. They are reserved for the named features;
setting them is safe and will be reported by future wiring work, not silently
ignored by design.

- Market data: `MARKET_DATA_RECONCILE_DEFERRED`, `MARKET_DATA_REFRESH_BATCH_SIZE`,
  `MARKET_DATA_PROVIDER_MAX_CONCURRENCY`, `MARKET_DATA_PROVIDER_MAX_RETRIES`,
  `MARKET_DATA_PROVIDER_MAX_BACKOFF_SECONDS`, `YAHOO_FINANCE_API_KEY`,
  `YAHOO_FINANCE_USER_AGENT`, `YAHOO_FINANCE_TIMEOUT_SECONDS`
- Temporal: `OBO_TEMPORAL_FUTURE_TOLERANCE_SECONDS`,
  `OBO_TEMPORAL_INGEST_INTERVAL_SECONDS`, `OBO_TEMPORAL_INGEST_CONCURRENCY`,
  `OBO_TEMPORAL_INGEST_MAX_QUEUE`, `OBO_TEMPORAL_PRICE_SOURCE_POLICY`
- BX Wealth / imports: `BX_WEALTH_PACKAGE_DIR`, `BX_WEALTH_MAX_DOCUMENT_BYTES`,
  `IMPORT_TEMP_DIR`
- Automation: `AUTOMATION_IDLE_TIMEOUT_MS`, `AUTOMATION_DEBUG_BUFFER_SIZE`
- Morpheus: `MORPHEUS_UI_ACTION_TIMEOUT_SECONDS`,
  `MORPHEUS_VISION_MAX_DIMENSION`, `MORPHEUS_VISION_JPEG_QUALITY`,
  `MORPHEUS_VISION_MAX_BYTES`, `MORPHEUS_VISION_MAX_ELEMENTS`,
  `MORPHEUS_VISION_MAX_MASK_REGIONS`, `MORPHEUS_VISION_CAPTURE_TIMEOUT_SECONDS`,
  `MORPHEUS_OBSERVATION_TTL_SECONDS`, `MORPHEUS_CONTROL_LEASE_SECONDS`,
  `MORPHEUS_VISION_TEST_MODE`, `MORPHEUS_SURFACE_PROMPT_MODE`,
  `MORPHEUS_SURFACE_REVISION_RETENTION`

Enforced Morpheus limits: `MORPHEUS_MAX_PENDING_APPROVALS` (per turn),
`MORPHEUS_SEND_RATE_LIMIT_PER_MINUTE` (per actor), and
`MORPHEUS_MAX_UI_ACTIONS_PER_TURN` (per turn); tool results are capped by
`MORPHEUS_TOOL_MAX_RESULT_BYTES`.

## Authentication

Authentication is default-deny. The browser obtains a Google Identity
Services ID token; `POST /api/auth/login` verifies it (RS256 signature against
Google's JWKS, issuer, audience, expiry, and `email_verified`), checks the
allowlist or primary owner, binds the stable Google subject to an actor row,
and issues a 15-minute HS256 access token plus a 7-day refresh token. There is
no password storage and no registration surface.

`GET /health`, `POST /api/auth/login`, `POST /api/auth/refresh`, and CORS
preflight are public; Swagger UI, the OpenAPI document, and every API route
require a bearer access token. When authentication is enabled the server
refuses to start without `GOOGLE_CLIENT_ID`, a `PRIMARY_OWNER_EMAIL`,
`JWT_SECRET`, and a database. `GOOGLE_ALLOWED_EMAILS` may be empty; the
primary owner is always allowed.
`AUTH_ENABLED=false` is loopback-only local development; a non-loopback bind
also needs `ALLOW_UNAUTHENTICATED=true`. Rotating `JWT_SECRET` invalidates all
application sessions.

## API documentation

Generated from the handler/type annotations (Constitution XI) and served
without a database. When authentication is enabled, the documentation
surfaces require a bearer token; sign in through the UI first.

- `http://127.0.0.1:8000/swagger-ui/` — interactive Swagger UI with
  "Try it out".
- `http://127.0.0.1:8000/api-docs/openapi.json` — OpenAPI 3.1 document.
- `http://127.0.0.1:8000/` — `307` redirect to `/swagger-ui/`.

Through the develop gateway (`make develop`), open
`http://127.0.0.1:8080/obolargus/api`; it redirects to the mounted page at
`/obolargus/api/swagger-ui/`. Documentation URLs are mount-relative, so
"Try it out" works both on port 8000 and through the gateway.

## Development

- Tests: `cargo test --all-targets` (includes contract and boot tests)
- Lint: `cargo clippy --all-targets -- -D warnings`
- Coverage: `cargo llvm-cov --all-targets` (threshold 90%+)
- Docs: `cargo doc --no-deps`

From the parent repo: `make test|lint|test-coverage PROJ=obolargus_server`.
