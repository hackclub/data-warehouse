# AGENTS.md

Welcome to the Hack Club Data Warehouse. This is a Dagster project, which we develop and run using uv, and an mcp server for querying it. The data warehouse is used to generate dashboards and do reporting.

## Code Style
- **DataFrames**: Use Polars (`pl.DataFrame`) as primary data processing library (NOT pandas)
- **Environment**: Use `.env` file for local development; `DAGSTER_ENV=development` locally. If you are on a worktree and need access to `.env`, please check the upstream repo.

## Project Structure
- Main code: `orpheus_engine/` (assets, resources, definitions)
- Tests: `orpheus_engine_tests/`. `uv run --extra dev pytest` runs them on 12 pytest-xdist workers, one module per worker (root `conftest.py`); `-n0` runs in one process. Real-Postgres tests get a throwaway cluster from `orpheus_engine_tests/local_postgres.py`, not their own `initdb` or a Docker container. CI runs them and the `warehouse-mcp` tests (`.github/workflows/tests.yml`).
- Dependencies: `[project] dependencies` is what production installs. Notebook and analysis libraries live in the `playground` extra (`uv sync --extra playground`); move one back only when `orpheus_engine` imports it.
- Config: `pyproject.toml` (not setup.py)
- **Warehouse schemas**: `warehouse_catalog.json` declares every schema (`name`, and `previous_name` before the Phase 2 rename). There are three data layers, as in the personal data warehouse and HCB CRM. Raw data goes in `base_<source>`, `base_orchard_<program>` (program databases on Orchard) or `base_airtable_<base>`; dbt models build their tables in `derived_<schema>` (`orpheus_engine_dbt/macros/generate_schema_name.sql`), and consumers read `marts_<schema>.<model>`, a `security_invoker` view of each that a post-hook keeps in step (`orpheus_engine_dbt/macros/mart_views.sql`); inside dbt, `ref()` reads the `derived_*` table. Readers of a `marts_*` view also need USAGE on the `derived_*` schema and SELECT on its table; the hook copies those grants on every run. `scripts/derived_layer_cutover.py` moved the old `marts_*` tables to `derived_*`. `ops`, `ops_metabase_uploads`, `private` and `internal` are hidden. A new mirror or dataset needs its catalog entry (`orpheus_engine_tests/test_warehouse_catalog.py` checks).
- **Table and column docs**: agents read Postgres comments (`warehouse-mcp`'s `describe_schema` and `list_columns`, `\d+`). Write them as `description`s in the model folder's `schema.yml` (every model and every column; `orpheus_engine_tests/test_dbt_warehouse_docs.py` checks) or in `models/sources/*.yml` for a source with `meta: {warehouse_docs: true}`. `orpheus_engine_dbt/macros/warehouse_docs.sql` writes them to the `derived_*` table, the `marts_*` view and the opted-in `base_*` tables on every dbt run. Keep them public-safe: this repo is public. `scripts/check_warehouse_docs.py` (read-only) lists documented tables or columns missing from prod and comments not yet written.
- **Agent evaluation**: `warehouse-mcp/agent_eval/` runs agents over 43 Hack Club questions with known answers on a synthetic fixture database, and measures accuracy, tool calls, time and failure modes (discovery and stale-data cases included). Run it before and after a change to the tools, catalog docs or freshness views, then `compare` the two runs (`warehouse-mcp/agent_eval/README.md`). Results go to the Git-ignored `work/agent-eval/`; never commit them.
- **Ops API**: `warehouse_ops/` is the authenticated HTTP API for Orchard/Airtable review work and freshness (docs: `warehouse_ops/docs.md`, served at `GET /api/ops`). It is its own container with its own login, `hc_warehouse_ops` (grants in `warehouse_ops/schema.py`, provisioning in `scripts/provision_warehouse_ops_login.py`); `bin/warehouse-ops` is the client. Never give it `pg_read_all_data` or the sync login, and never add ops endpoints to `warehouse-mcp`, which stays read-only.
- **Integrity alerts**: `warehouse_integrity_monitor_job` (`orpheus_engine/defs/integrity/`, every 30 minutes) checks for repeated job failures, reconciliation left incomplete behind successful runs, stale dbt models and missing source coverage. It records alerts in `ops.warehouse_integrity_alerts` with dedup and cooldown, posts to Slack when `WAREHOUSE_INTEGRITY_SLACK_WEBHOOK_URL` is set, and fails its run when it announces a critical alert. Read alerts with `bin/warehouse-ops integrity`; run the checks read-only, without recording anything, with `scripts/warehouse_integrity_check.py`. A new check goes in `checks.py` as a pure function with tests. These alerts are for the people running the warehouse; `warehouse-mcp`'s freshness hints are for agents reading a table.
- **Deployment**: `docker_deploy/` directory contains Docker deployment configs
  - `docker_deploy/Dockerfile` - production Docker setup
  - `docker_deploy/dagster.yaml` - Dagster instance config for production (NOT project root)
  - Docker sets `DAGSTER_HOME=/opt/dagster/dagster_home` and copies dagster.yaml there

Note: If you are working in a git worktree and need credentials, check the parent repo's .env.

## Deployment Notes
- **Production**: Uses Docker with configs in `docker_deploy/` directory
- **Dagster Config**: Production dagster.yaml is in `docker_deploy/`, not project root
- **Postgres**: We build a custom Postgres image from this repo and use it
- **Always check existing deployment setup before adding configuration files**

## Deploying and verifying
- **A push to `main` redeploys and cancels every run in flight.** Agents coordinate deploys with a claim. Use exactly these claim names, never another spelling: `warehouse-dagster-deploy` (the Dagster app; any push to `main`) and `warehouse-mcp-deploy` (the `warehouse-mcp` app). Two names for one deploy let two agents redeploy over each other.
- **Piggyback, never push over a held claim.** If another agent holds the claim, either hand it your commits to go out in its deploy, or wait until it releases the claim, then rebase on `origin/main` and push. One deploy, one verification.
- **Verify with a small run, not the all-assets job.** `materialize_all_assets_job` takes hours; do not wait for it. After a schema, infrastructure or engine change, run the engine smoke: `bin/warehouse-smoke --reason "<why>" run` (one fast Sling and one dbt asset from `materialize_frequent_job`; a minute or two; `bin/warehouse-smoke plan` shows the selection). For the native Airtable sync add `bin/warehouse-smoke --reason "<why>" run --job airtable_hot_sync_job --asset airtable_hot_sync`. For a fix to one asset, run only that asset: `bin/warehouse-smoke --reason "<why>" run --job <scheduled job that selects it> --asset <key>`. Both are subset runs of a scheduled job, so they queue behind that job's runs instead of overlapping them. Run them only to verify your own deploy.

## Servers / Etc
This is deployed on Coolify to the server `ssh root@warehouse.limited.selfhosted.hackclub.com`. You can SSH into it (read only) to inspect how healthy the server is. You can also check `.env` in the parent repo if you're on a worktree to to access the prod Dagster database to query it to get logs and understand health of the system.

**One exception to read only:** `bin/warehouse-admin-psql` and `bin/warehouse-dbt --elevated` write through the host (`bin/warehouse-smoke run` launches a Dagster run the same way; see "Deploying and verifying"). Use them only with a written `--reason`, and only for a runbook step that names them or a request that asks for the write. See the private ops runbook (the `warehouse-dagster-prod-health` skill).

**`WAREHOUSE_COOLIFY_URL` has three different values, on purpose.** In the parent `.env` and Vaultwarden's `.env` note it is the agents' login, `hc_warehouse_agent`, which cannot change existing data. In the `warehouse-mcp` Coolify app only, it is that tool's login, `hc_warehouse_mcp`, with the same grants. In the Dagster app's Coolify settings, the host `.env` and that app's containers it is the superuser login the syncs use. Never copy it from one place to another: that breaks every sync or the query tool's own limits.

**`PROD_DAGSTER_DB_URL` is read-only on purpose.** In the parent `.env` and Vaultwarden it is `dagster_reader`, which cannot change Dagster's tables. Change Dagster state through GraphQL, not SQL. Never copy the Dagster app's write-capable database credentials from Coolify or the host into the parent `.env` or Vaultwarden. See "The agents' read-only Dagster login" in the private ops runbook.

## Public Repo
This repository is public. Always triple check your changes before commiting and pushing them. Never, ever publish secret data publicly - even stuff that may not feel private, like people's names in a test.

### Never commit agent scratch work
- Reports, decks, analyses and data pulls do not belong in this repository, which is public. Do them in a private repository. `work/` here is only throwaway scratch for warehouse code changes. It is in `.gitignore`. Never commit it, never `git add -f` it, and never remove it from `.gitignore`.
- On 2026-11-10 two audit and analysis folders under `work/` were pushed to `main` and the history had to be rewritten. Don't repeat it.
- Ship findings as code with tests, written for a public audience. Share raw evidence through private channels, not this repo.
- Operational runbooks do not belong here either: how prod is reached, which logins exist and what they can do, logging gaps, approved security exceptions and incident detail stay in the private ops runbook (the `warehouse-dagster-prod-health` skill). There is no `runbooks/` folder in this repo; do not add one.
- Before every commit, run `git diff --cached --stat`. If any path starts with `work/`, `.factory-scratch/` or `scratch/`, unstage it.
- Before every commit, also run `python3 scripts/check_public_leaks.py`. It checks the staged lines for Tailscale addresses and hostnames, credential formats, database URLs with real passwords, home-directory paths and scratch paths. Use `--range origin/main..HEAD` to check commits before pushing. Put private names it must also catch (private repositories, internal hosts and ports) in the Git-ignored `.public-leak-patterns` in the main checkout, one regular expression per line; never in the script. Worktrees read the main checkout's file. CI (`.github/workflows/tests.yml`) runs it on every push and pull request.
- `orpheus_engine_tests/test_no_scratch_tracked.py` fails if Git tracks any of those paths.
- CI (`.github/workflows/no-agent-output.yml`) fails if Git tracks, or any pushed commit adds (merge commits included), `work/`, scratch folders or data files (CSV, spreadsheets, Parquet, DuckDB, SQLite, JSON Lines). It runs after the push, so check before pushing.
