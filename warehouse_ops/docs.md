# Hack Club warehouse Ops API

Base URL: `{BASE_URL}`. These docs: `GET {BASE_URL}/api/ops` (no key needed).

This API runs the warehouse's Orchard and Airtable sync review operations,
reviews the `marts_timeline` event mappings, reports freshness and runs read-only SQL. It runs inside the warehouse's own network as its own
database login, which can touch only the sync bookkeeping tables; read-only SQL
runs as a second login that can read but never write. The warehouse
database password, the Orchard API token and the sync encryption key never
leave the server, and you never need them.

## Authentication

Send an API key on every call:

    Authorization: Bearer whops_…

Keys are scoped and revocable. A key can be revoked or expire at any time; then
every call answers `401`. Check your key with `GET /api/ops/whoami`.

| Scope | Allows |
| --- | --- |
| `orchard:read` | Orchard pending reviews and sync status |
| `orchard:sample` | Read-only samples of Orchard source tables (returns row values) |
| `orchard:write` | Orchard `sync-catalog` and `apply-approval`; job status |
| `airtable:read` | Airtable pending reviews, status and hot bases |
| `airtable:write` | Airtable `apply-approval` and hot-tier changes |
| `freshness:read` | Mirror and asset freshness; warehouse integrity alerts |
| `timeline:read` | `marts_timeline` mappings: pending tables and status |
| `timeline:write` | Apply or dry-run a `marts_timeline` mapping |
| `warehouse:query` | Read-only SQL against the warehouse (returns row values) |
| `admin` | Keys, the kill switch and the audit log |

## Rules

- Every call is written to the audit log (`ops.ops_api_audit`): key, endpoint,
  target, `ops_run_ref`, reason, outcome, HTTP status, duration and counts. Row
  values are never written to it. Two exceptions go to the server log only:
  calls with no valid key past 60 a minute, and calls refused because the key
  store is down (`503`).
- Orchard and Airtable calls that change something need `ops_run_ref`: your
  run's ID (for example a review run ID or commit). Approval specs carry it
  inside the spec; if you also send it in the body, the two must match.
- Send a short `reason` with every change. Revoking a key and changing the kill
  switch refuse to run without one.
- If the audit row cannot be written, nothing runs (`503`).
- While the kill switch is engaged, every endpoint except `whoami` and `admin/*`
  answers `503`.
- Errors are JSON: `{"error": "…", "request_id": "…"}`. Quote the `request_id`
  when you report a problem.

| Status | Meaning |
| --- | --- |
| `400` | Your input is invalid (the message says what) |
| `401` | No key, or the key is unknown, expired or revoked |
| `403` | The key lacks the scope, or your address is not allowed |
| `404` | Not found |
| `409` | Conflict (a job of that kind is running; hot-base cap; the timeline mapping changed) |
| `429` | Too many read-only queries running at once; try again shortly |
| `503` | Turned off, kill switch engaged, or audit log unavailable |

## Orchard

### `GET /api/ops/orchard/pending-reviews` (`orchard:read`)

Tables awaiting initial review, paused by schema drift, or with new columns.
Query: `database_id` (repeatable, optional).

    curl -sS -H "Authorization: Bearer $WAREHOUSE_OPS_API_KEY" \
      '{BASE_URL}/api/ops/orchard/pending-reviews?database_id=<uuid>'

Returns `{"count": N, "reviews": [{database_id, target_schema, source_schema,
table_name, sync_status, status_reason, live_schema_fingerprint, drift_diff,
pending_new_columns, columns: […]}, …]}`.

When an approved table only gains columns (every approved column is still there
with the same type), it is not paused: it stays `syncing` and keeps copying its
approved columns with their exclusions and redactions. The new columns are not
copied. They are listed in `pending_new_columns` and `drift_diff.added`, and the
table stays in this list until an approval covers them. A removed, renamed or
retyped column is incompatible drift: the table is `drift_paused` and
`pending_new_columns` is empty.

### `GET /api/ops/orchard/status` (`orchard:read`)

`ops.orchard_sync_state` per database, plus a `discovery` section from
`ops.orchard_discovery_state` (`status`, `is_error`, `error_reason`,
`last_run_at`, `last_success_at`, `consecutive_failures`, `last_error`). Query:
`database_id` (repeatable), `include_tables=true` for per-table strategies and
watermarks.

### `POST /api/ops/orchard/sample-table` (`orchard:sample`)

A strictly read-only, bounded sample of one source table, read through a
read-only session on the Orchard database. Optionally previews `redact_regex`
rules: the source applies them with `regexp_replace` and the response counts,
over the whole table, how many rows each column's rules change. Nothing is
stored; the audit log keeps only counts.

    {
      "database_id": "<uuid>",
      "schema": "public",
      "table": "users",
      "limit": 10,            // 1-100, default 10
      "max_chars": 300,       // per value, 1-2000, default 300
      "include_rows": true,   // false: columns, fingerprint and match counts only
      "non_null_column": "c", // optional: sample only rows where this column is not NULL
      "redact_spec": { … },   // optional: a full approval spec, a table entry, or {column: rule}
      "ops_run_ref": "…",     // optional
      "reason": "…"           // optional
    }

`redact_spec` columns with `"action": "redact_regex"` are previewed (each rule:
`pattern`, `replacement`, `flags` from `g i n m s x`); columns with
`"action": "exclude"` come back as `[EXCLUDED]`. The response has `columns`,
`table_schema_fingerprint`, `row_count`, `rows` (unless `include_rows` is false),
`database_id`, `target_schema` and, with a spec, `redact_dry_run:
{redacted_columns, excluded_columns, match_counts}`.

`non_null_column` must be one of the table's columns (`400` otherwise). Use it to
review a newly added nullable column: a plain `LIMIT` sample can be all NULL for
it. The response echoes it as `non_null_column`.

Each match count scans the whole table under the source's 30-second statement
timeout. If one times out, its count is `null` and the column is listed in
`redact_dry_run.match_count_timed_out`; later columns are skipped the same way
(they would repeat the scan). The rows still come back.

`target_schema` is the database's name in `ops.orchard_catalog_databases`
(multi-database projects include the database label, such as
`base_orchard_<project>_<db>`). Only an uncataloged database gets the name
computed from the Orchard API, which lacks that label: run `sync-catalog` first.

Keep sampled values in memory. Never commit or paste them.

### `POST /api/ops/orchard/apply-approval` (`orchard:write`)

Validates and applies one immutable, versioned approval spec. Fail-closed: a
wrong `schema_version`, missing metadata, a fingerprint mismatch, an unlisted or
unknown column, or an invalid regex rejects the whole spec (`400`) and changes
nothing.

    {
      "spec": {
        "schema_version": 1,
        "database_id": "<uuid>",
        "target_schema": "base_orchard_<program>",
        "ops_run_ref": "<your run id>",
        "approved_by": "<who approved>",
        "db_action": "include",          // or "exclude_db"
        "tables": { … }                   // per table: table_action, fingerprint, columns
      },
      "reason": "…"
    }

Returns `{database_id, target_schema, db_action, ops_run_ref, approvals,
unchanged}`. `approvals` lists the tables that got a new approval version (ID,
version, table action, fingerprint, excluded and redacted columns).
`unchanged` lists, in the same shape, the tables that kept their current
version.

Re-applying is safe. Every table in the spec is validated first, so a stale or
invalid table still rejects the whole spec. Then a table keeps its current
version, and the sync does not copy it again, only when both are true:

- Its current approval already has the same table action, fingerprint, column
  rules and rationale.
- Its status is already steady under that approval: `syncing` (or `excluded`)
  at the approved fingerprint.

A table in `error`, `drift_paused` or `pending_initial_review`, one with new
columns awaiting review, or one with no status row, gets a new version. So does
any change, a new rationale included. So after one table drifts, apply the whole database's spec again: only that
table gets a new version and a full copy. An `exclude_db` re-apply with the same
`db_rationale`, when every table is already excluded, writes nothing either.
The audit row records `approvals_count` and `unchanged_count`.

### `POST /api/ops/orchard/sync-catalog` (`orchard:write`)

Metadata-only catalog sync (reads `pg_catalog`, never row data) and table
status refresh. Databases that are Sling mirrors in `warehouse_catalog.json` are
always skipped. It can take minutes, so it runs as a job:

    {"database_ids": ["<uuid>", …], "ops_run_ref": "…", "reason": "…", "wait_seconds": 30}

`database_ids` is optional (default: every ready database). `wait_seconds`
(0-55) waits for the job before answering. Answers `202` with
`{"job_id", "status": "running", "status_url"}`, or `200` with the result if it
finished while waiting. Only one catalog job runs at a time (`409` otherwise).

### `GET /api/ops/jobs/{job_id}` (`orchard:write`)

`{job_id, kind, status: running|ok|error, started_at, finished_at, result, error}`.
A job is `error` when it raised, or when its result reports `"status": "error"`
(a catalog sync that scanned nothing); `result` keeps that report and the audit
row's outcome is `error`. A catalog sync with `"status": "partial_error"` is an
`ok` job: read `result.database_errors`. Jobs are kept in memory; after a
restart, the audit log has the outcome.

## Airtable

### `GET /api/ops/airtable/pending-reviews` (`airtable:read`)

Tables awaiting review, paused by drift, or with new fields. Query: `base_id`
(repeatable).

### `GET /api/ops/airtable/status` (`airtable:read`)

Per-table sync status counts, the tables, and the last catalog and permission
runs. Query: `base_id` (repeatable).

### `POST /api/ops/airtable/apply-approval` (`airtable:write`)

    {"spec": {"schema_version": 1, "base_id": "app…", "ops_run_ref": "…", "approved_by": "…", …}, "reason": "…"}

Same rules as Orchard: fail-closed, versioned, `400` with the reason on any
invalid input.

### Hot-tier bases

Hot bases (`ops.airtable_sync_state.tier = 'hot'`) sync every 2-3 minutes; every
other base syncs in the warm/cold sweep about every 10 minutes. Tiers are set
automatically before each sweep from observed record changes: a base with changes
in at least two separate 10-minute windows in the last hour becomes hot (at most 20
hot bases, most active first; bases that rewrite thousands of rows per window stay
warm), and goes back to warm after 2 hours without a change, then cold after 7
days. You do not need these endpoints for normal work.

- `GET /api/ops/airtable/hot-bases` (`airtable:read`): the hot bases, with table
  counts and oldest and newest sync times.
- `PUT /api/ops/airtable/hot-bases/{base_id}` (`airtable:write`): make a base
  hot. Body: `{"ops_run_ref": "…", "reason": "…"}`. The base must already be
  tracked (`404` otherwise: approve its tables first). There is a cap on hot
  bases, 25 by default, counting the automatic ones (`409` when full).
- `DELETE /api/ops/airtable/hot-bases/{base_id}` (`airtable:write`): back to
  `warm`. Same body.

A change made here is held for 2 hours, then automatic tiering manages the base
again. Bases listed in the sync's optional `AIRTABLE_SYNC_HOT_BASE_IDS` setting are
always hot and cannot be demoted here for longer than that.

## Timeline

`marts_timeline.events` is one row per action recorded in a warehouse table
(`base_*` or `derived_*`): `event_id, program, kind, occurred_on, occurred_at,
user_ref, email, project_ref, actor_ref, summary, source_schema, source_table,
source_pk, refs`. `marts_timeline.events_for(p_program, p_user_ref, p_since)`
returns the same rows, filtered before they are built. Both run with the
reader's own privileges: a source whose tables the reader cannot read, or
whose mapped columns were removed or retyped, adds no rows (no error).

`email` is the **actor's** address (the person who performed the action that
caused the event to be emitted — e.g. the reviewer for a review or spot check,
the submitter for a project submission) as `lower(btrim(email))`, blank as NULL,
the form of `marts_unified.hack_clubbers.email`. When the actor cannot be
reliably identified, `email` is NULL: it never falls back to `user_ref`
(whoever the event happened to).

For each event, `email` is resolved in this order:

1. Event-level `"email": "<column>"`: a column on the source or adapter row
   holding the actor's address directly.
2. Event-level `"email_ref": "<column>"`: an actor ID column looked up in the
   mapping's `"participants": {"relation": "<schema.table>", "key": "<column>",
   "email": "<column>"}` table (useful when the actor ID is not mapped to
   `actor_ref`).
3. Event-level `"email_via"`: an indirect parent link (or list of up to three
   links, tried in order) when the actor is reached only through a parent row
   (for example a shipment's submitter through its project).
4. The event's `actor_ref` (event-level `actor_ref` or source-level
   `entities.actor_ref`), looked up in `participants` when set. An event that
   resolves through `participants` (`email_ref` or `actor_ref`) may also set
   `"email_fallback": "<column>"`: a row or adapter email column used only when
   the event's actor ID is NULL. An actor ID with no participant email (an
   erased or unmirrored user) stays NULL and never falls back.
5. Source-level `"entities": {"email": "<column>"}` or `"participant_via"`,
   when every remaining event on that source is performed by that person.
6. Otherwise NULL.

An indirect link (`email_via` on an event, or `participant_via` on a source)
names the parent row:

    "email_via": {"relation": "<schema.table>", "key": "<parent column>",
                  "ref": "<source column>", "user_ref": "<parent column>"}

The source's `ref` matches the parent's `key`; the parent's `user_ref` is then
looked up in `participants`. Use `"email": "<parent column>"` instead of
`user_ref` when the parent holds the address itself, and `"ref_shape":
"single_element_array"` when `ref` is a `jsonb` link array (Airtable): only a
one-element array links. A ref that matches no parent row or several gives a
NULL email, never a guess. Both `participants` and every parent table are gated
on their own: a reader who may read a source but not a lookup table gets the
events with a NULL email (or falls through to the next readable link in a list).
The link sets `email` only, not `user_ref` or `actor_ref`.

Each program has one mapping in `ops.timeline_mappings` (history in
`ops.timeline_mapping_history`): a version 2 JSON document that names tables,
columns and event kinds, and never SQL. Cross-source joins are reviewed
adapters chosen by name (`macondo_ari_submissions`, `macondo_ari_reviews`,
`macondo_ari_reviews_with_reviewer`, `macondo_ysws_approvals`,
`macondo_order_letters`, `macondo_project_grants`, `terra_review_decisions`,
`phantom_submission_transitions`).
`macondo_project_grants` adds `created_by_user_id`: the actor of the grant's one
`enqueue_project_grant` or `reissue_project_grant` audit row, NULL when it is
the grant's recipient or the ship's owner (Macondo's fallback when it cannot map
the reviewer). `terra_review_decisions` adds `actor_id` and `actor_email`: the reviewer, for a
reviewer-less `system` `resubmit` (written only when the shipment's own maker
reships it) the shipment's maker, and for a reviewer-less `telescreen` decision
the Telescreen reviewer email verified against the shipment's Terra Telescreen
project round (current or historical) and delivered `outcome.set` webhook;
other reviewer-less decisions stay NULL.
`phantom_submission_transitions` adds `ari_reviewer_email`: for a transition
with no `actor_id` where `metadata.ari.automatic` is `'false'` and
`metadata.ari.anonymous` is absent or `'false'`, the Ari reviewer's email when
corroborated by a unique `DELIVERED` `OutboundDelivery`, a unique matching Ari
`Review` and `reviewerSlackId`; automatic transitions, anonymous reviews and
rows with an `actor_id` stay NULL. A reader who may read the source but not an
extra table (`audit_logs`, `ysws_shipments`, `users`, `base_orchard_telescreen_db1`,
`base_orchard_ari.*`) gets the same events with that lookup's actor and email
NULL. For `terra_review_decisions` the reader gets the first fallback it can
read, in order: `users` and `ysws_shipments` without Telescreen, `users` only,
`ysws_shipments` only, Telescreen only; lookups outside that fallback stay NULL.
The document format is in
`orpheus_engine/timeline/spec.py`; validate one offline with
`python -m orpheus_engine.timeline validate mapping.json`.

The loop, like an Orchard review: `pending` to find tables that changed or
are unmapped, edit the mapping, `apply` with `dry_run: true` to read the event
counts, then `apply` for real.

### `GET /api/ops/timeline/pending` (`timeline:read`)

Compares live `pg_catalog` columns with the column fingerprints recorded when
each mapping was applied. Reads the catalog only, never rows. Query: `schema`
(a `base_*` or `derived_*` schema; default: every schema a mapping reads),
`table` (with `schema`), `include_ok=true` to list unchanged mapped tables too.

Returns `{count, status_counts, schemas, truncated, items: […]}`. Each item has
`schema`, `table`, `status` (`unmapped`, `drifted` or `missing`) and `mappings`
(program, status, version, `spec_sha256`). A mapped item adds `drift_diff`
(`added`, `removed`, `type_changed: [{column, from, to}]`), `breaks_mapping`
(true when a column the mapping reads changed or the table is gone: its events
are skipped until the mapping is applied again) and `broken_columns`. An
unmapped item lists its `columns` and types.

### `GET /api/ops/timeline/status` (`timeline:read`)

Every mapping (`program`, `status` active or paused, `version`, `spec_sha256`,
`ops_run_ref`, `reason`, `applied_at`, `applied_by`, `kinds`), each source
table's health (`ok`, `drifted`, `broken` or `missing`, with `drift_diff`),
the mapping's overall `health`, `compiled: {installed, installed_sha256,
expected_sha256, in_sync}` (whether `events_for` was compiled from the active
rows) and the 20 latest history rows.

### `POST /api/ops/timeline/apply` (`timeline:write`)

    {
      "mapping": { "spec_version": 2, "program": "macondo", "sources": { … } },
      "ops_run_ref": "<your run id>",     // required
      "reason": "…",
      "dry_run": true,                    // default false
      "expected_sha256": "<spec_sha256>", // required to replace an existing mapping
      "status": "active"                  // or "paused": keep the mapping, drop its events
    }

`mapping` may be an object or JSON text (text also refuses duplicate keys).
The structure is checked first (`400`), then, in one transaction: the mapping
table is locked; `expected_sha256` must match the program's current
`spec_sha256` (`409` otherwise; leave it out for a new program); every table,
column and type the mapping reads is checked against the live catalog (`400`
naming each problem); events are counted per kind before and after, as the
read-only query login, and a kind whose key is missing or not unique is
refused (`400`); the mapping and a history row are written; and
`marts_timeline.events_for` is recompiled from every active mapping. With
`dry_run: true` all of it runs and is rolled back.

Returns `{program, dry_run, applied, changed, status, version,
previous_version, spec_sha256, previous_sha256, compiled_sha256, kinds,
relations, totals: {before, after}, counts: {kind: {before, after, change}}}`.
When the mapping has an email link, each kind's counts add `after_with_email`
(events with an email after the apply).
Applying the same mapping again, with no column change, writes nothing
(`changed: false`). The audit row keeps the digests and counts. `503` if this
server has no query login set up.

## Freshness

### `GET /api/ops/freshness` (`freshness:read`)

`marts_ops.mirror_freshness`: one row per warehouse schema. Query: `schema`,
`status` (`fresh`, `stale`, `never_synced`, `paused`, `partially_paused`,
`untracked`), `stale_only=true`. Returns `{schemas_total, status_counts, count,
schemas: […]}`; `status_counts` always covers every schema.

### `GET /api/ops/freshness/assets` (`freshness:read`)

`marts_ops.asset_freshness`: one row per tracked asset. Query: `schema`,
`stale_only=true`.

## Integrity

### `GET /api/ops/integrity` (`freshness:read`)

`ops.warehouse_integrity_alerts`: the alerts `warehouse_integrity_monitor_job`
raises every 30 minutes for repeated job failures, incomplete reconciliation,
stale dbt models and missing source coverage. Open alerts only unless
`include_resolved=true`; filter with `severity` (`warning`, `critical`) and
`area` (`job_failures`, `reconciliation`, `stale_models`, `source_coverage`).
Returns `{open_counts, count, alerts: […]}`; each alert has its `summary`, a
`remediation` hint and `details` (counts, names, a redacted error line).

## Warehouse

### `POST /api/ops/warehouse/query` (`warehouse:query`)

Runs one read-only SQL query against the warehouse and returns the rows.

    {
      "sql": "SELECT schema_name, status FROM marts_ops.mirror_freshness LIMIT 5",
      "max_rows": 1000,        // 1-10000, default 1000
      "timeout_seconds": 30,   // 1-110, default 30
      "ops_run_ref": "…",      // optional
      "reason": "…"            // optional
    }

    curl -sS -H "Authorization: Bearer $WAREHOUSE_OPS_API_KEY" \
      -H 'Content-Type: application/json' \
      -d '{"sql": "SELECT count(*) FROM marts_ops.mirror_freshness"}' \
      '{BASE_URL}/api/ops/warehouse/query'

Returns `{columns: [{name, type}], rows: [[…], …], row_count, truncated,
truncated_reason, max_rows, duration_ms}`. Rows are arrays in column order.
`numeric` values come back as strings, so no precision is lost; `bytea` as
`\x…` hex; times as ISO 8601. The result stops at `max_rows` rows or about
10 MB of JSON, whichever comes first (`truncated: true`, `truncated_reason`
`max_rows` or `max_bytes`); add a `LIMIT` or aggregate instead.

The rules, the same as the warehouse-mcp query tool's:

- One statement: a `SELECT`, `VALUES`, `TABLE` or `WITH … SELECT`. No writes,
  DDL, `SET`, transaction control, `DO`, `COPY`, `EXPLAIN`, `SHOW` or `$1`
  parameters, and no function that sleeps, signals other sessions, reads
  files or runs text as SQL (`400` says which). The check itself lets
  `EXPLAIN` and `SHOW` through, as warehouse-mcp does, but here the query runs
  in a cursor and PostgreSQL refuses them there (`400`). Statements are checked by
  position, so columns and aliases named like keywords (`owner`, `comment`,
  `lock`, `set`, `delete`) are fine; `SELECT … INTO` and `FOR UPDATE` are not.
- It runs as its own read-only login (not the ops login), in a read-only
  transaction that is always rolled back. A query past `timeout_seconds` is
  cancelled (`400`). A few queries run at once per server (`429` beyond that).
- It holds explicit schema-level `USAGE` and `SELECT` grants on all non-hidden
  data schemas (`base_*`, `derived_*`, `marts_*`, `finance_2026`) and `ops`
  (including `ops.ops_api_audit`). It does not hold `pg_read_all_data`, so
  queries against `private`, `internal`, `ops_metabase_uploads`,
  `pg_catalog.pg_authid`, and `pg_catalog.pg_statistic` fail with permission
  denied (`400`, SQLSTATE `42501`).
- A query error is `400` with PostgreSQL's message and SQLSTATE.
- The audit log keeps the SQL's SHA-256 and length, the row and column counts
  and whether it was truncated: never the SQL text, a column name or a value.
  The SQL runs with a `/* warehouse-ops <request_id> key:<id> */` prefix.
- `503` if this server has no query login set up.

Query results hold real data. Keep them in memory; never commit or paste them.

## Admin (`admin`)

- `GET /api/ops/admin/keys`: every key (never tokens) and the known scopes.
- `POST /api/ops/admin/keys` with `{"name", "scopes": […], "expires_in_days"?, "reason"?}`:
  makes a key. The response holds the token once; it cannot be read again.
- `POST /api/ops/admin/keys/{key_id}/revoke` with `{"reason": "…"}`: revokes at once.
- `GET /api/ops/admin/kill-switch`, `PUT /api/ops/admin/kill-switch` with
  `{"engaged": true|false, "reason": "…"}`.
- `GET /api/ops/admin/audit?limit=100&key_id=&endpoint=`: recent audit rows.

## Other

- `GET /api/ops/whoami` (any key): the key's name, prefix, scopes and expiry,
  whether the kill switch is engaged, and the deployed commit.
- `GET /healthz` (no key): `{"ok": true, "database": true, "commit": "…"}`.
