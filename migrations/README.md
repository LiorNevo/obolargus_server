# Migrations

The canonical PostgreSQL migrations for the workspace live in
`../obolargus_core/migrations/` (23 files, versions `0001`–`0023`). This
directory is not a second migration source; it is kept only as a historical
placeholder.

The runner is `obolargus_core::bin_helpers::run_migrations` (advisory-locked,
tracked in `_sqlx_migrations`) and is invoked from
`obolargus_server::connect_database` (`src/lib.rs`) for the
`DATABASE_URL`-configured path. Add new schema changes to
`../obolargus_core/migrations/` using the SQLx convention
`{version}_{description}.sql`, then run the server's boot path or the test
fixture to apply them.

The BX Wealth seed package under `../bx_wealth_migrations/` is a layered data
artifact, not a schema migration system: it verifies a copy of migration
`0021` and applies age-encrypted seeds tracked in
`_bx_wealth_seed_migrations`.
