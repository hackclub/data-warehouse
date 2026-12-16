"""The mapping store (``ops.timeline_mappings``) and its review loop: pending, status, apply.

Every function takes an open connection as the login that owns the timeline
(``hc_warehouse_ops`` in production). That login reads ``pg_catalog`` only:
it never reads a mirrored row. Event counts for a dry run come from a second
connection, the read-only query login, through ``connect_query``.

``apply`` runs in one transaction: lock the mapping table, check the expected
digest, check the mapping against the live catalog, count events before and
after, write the mapping and its history row, and recompile
``marts_timeline.events_for`` from every active mapping. A dry run does all of
it and rolls back.
"""

from __future__ import annotations

import json
import re
from typing import Any, Callable, Iterable

from . import compiler
from .spec import SCHEMA_RE, TABLE_RE, Plan, SpecError, plan as plan_spec, sha256

MAPPINGS_TABLE = "ops.timeline_mappings"
HISTORY_TABLE = "ops.timeline_mapping_history"
STATUSES = ("active", "paused")
_SHA_RE = re.compile(r"^[0-9a-f]{64}$")
MAX_PENDING_ITEMS = 2000

TABLE_DDL = (
    f"""
    CREATE TABLE IF NOT EXISTS {MAPPINGS_TABLE} (
        program TEXT PRIMARY KEY CHECK (program ~ '^[a-z][a-z0-9_]{{0,62}}$'),
        status TEXT NOT NULL CHECK (status IN ('active', 'paused')),
        version INTEGER NOT NULL CHECK (version > 0),
        spec_json JSONB NOT NULL,
        spec_sha256 TEXT NOT NULL CHECK (spec_sha256 ~ '^[0-9a-f]{{64}}$'),
        schema_fingerprints JSONB NOT NULL,
        ops_run_ref TEXT NOT NULL,
        reason TEXT,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        applied_by TEXT NOT NULL
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {HISTORY_TABLE} (
        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        program TEXT NOT NULL,
        version INTEGER NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('active', 'paused')),
        spec_json JSONB NOT NULL,
        spec_sha256 TEXT NOT NULL,
        schema_fingerprints JSONB NOT NULL,
        previous_sha256 TEXT,
        compiled_sha256 TEXT NOT NULL,
        event_counts JSONB NOT NULL DEFAULT '{{}}'::jsonb,
        ops_run_ref TEXT NOT NULL,
        reason TEXT,
        request_id UUID,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        applied_by TEXT NOT NULL,
        UNIQUE (program, version)
    )
    """,
)


class Conflict(RuntimeError):
    """The active mapping changed since the caller read it (HTTP 409)."""


def _rows(cur: Any) -> list[dict[str, Any]]:
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def _json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


def active_entries(cur: Any, *, skip: str | None = None) -> list[tuple[Plan, dict[str, Any]]]:
    cur.execute(
        f"SELECT program, spec_json, schema_fingerprints FROM {MAPPINGS_TABLE} "
        "WHERE status = 'active' ORDER BY program"
    )
    out = []
    for program, spec_json, fps in cur.fetchall():
        if program == skip:
            continue
        out.append((plan_spec(_json(spec_json)), _json(fps)))
    return out


def compiled_sha256(cur: Any) -> str | None:
    """The digest of the installed function body, or None when it is not installed."""
    cur.execute(
        "SELECT p.prosrc FROM pg_proc p WHERE p.oid = to_regprocedure(%s)",
        (compiler.FUNCTION_SIGNATURE,),
    )
    row = cur.fetchone()
    return compiler.body_sha256(row[0]) if row else None


_ACL_SQL = {
    "view": "SELECT c.relacl IS NOT NULL, pg_get_userbyid(c.relowner), "
            "(SELECT coalesce(json_agg(json_build_array(pg_get_userbyid(a.grantee), a.grantee = 0, "
            "a.privilege_type, a.is_grantable) ORDER BY 1), '[]') "
            " FROM aclexplode(c.relacl) a WHERE a.grantee <> c.relowner) "
            "FROM pg_class c WHERE c.oid = to_regclass(%s)",
    "function": "SELECT p.proacl IS NOT NULL, pg_get_userbyid(p.proowner), "
                "(SELECT coalesce(json_agg(json_build_array(pg_get_userbyid(a.grantee), a.grantee = 0, "
                "a.privilege_type, a.is_grantable) ORDER BY 1), '[]') "
                " FROM aclexplode(p.proacl) a WHERE a.grantee <> p.proowner) "
                "FROM pg_proc p WHERE p.oid = to_regprocedure(%s)",
}


def _privileges(cur: Any, kind: str, name: str) -> list[str]:
    """Statements that give ``name`` (a view or function) the owner and grants it has now."""
    cur.execute(_ACL_SQL[kind], (name,))
    row = cur.fetchone()
    if row is None:
        return []
    explicit, owner, grants = row
    target = name if kind == "view" else f"FUNCTION {name}"
    out = [f"ALTER {'VIEW' if kind == 'view' else 'FUNCTION'} {name} OWNER TO {compiler.ident(owner)}"]
    if explicit:  # NULL means the defaults, which a new object has anyway
        out.append(f"REVOKE ALL ON {target} FROM PUBLIC")
        for grantee, public, privilege, grantable in _json(grants):
            who = "PUBLIC" if public else compiler.ident(grantee)
            out.append(f"GRANT {privilege} ON {target} TO {who}" + (" WITH GRANT OPTION" if grantable else ""))
    return out


def recompile(cur: Any, entries: Iterable[tuple[Plan, dict[str, Any]]]) -> str:
    """Replace events_for with the given mappings and list their programs in the schema
    comment. Returns the body's digest.

    ``CREATE OR REPLACE FUNCTION`` cannot change the columns a function
    returns. When the installed one returns other columns (it predates
    ``email``), the view and the function are dropped and created again in
    this transaction, with the same owner, grants and comments.
    """
    entries = list(entries)
    sql, digest = compiler.compile_function(entries)
    cur.execute(compiler.INSTALLED_RESULT_SQL, (compiler.FUNCTION_SIGNATURE,))
    installed = cur.fetchone()[0]
    if installed is not None and installed != compiler.result_signature():
        restore = _privileges(cur, "function", compiler.FUNCTION_SIGNATURE) + _privileges(cur, "view", compiler.VIEW)
        cur.execute(f"DROP VIEW IF EXISTS {compiler.VIEW}")
        cur.execute(f"DROP FUNCTION {compiler.FUNCTION_SIGNATURE}")
        cur.execute(sql)
        for statement in compiler.view_sql():
            cur.execute(statement)
        for statement in restore:
            cur.execute(statement)
    else:
        cur.execute(sql)
        for statement in compiler.view_sql()[1:]:  # refresh view and column comments in place
            cur.execute(statement)
    cur.execute(f"COMMENT ON SCHEMA {compiler.SCHEMA} IS %s",
                (compiler.schema_comment(plan.program for plan, _ in entries),))
    cur.execute(f"COMMENT ON FUNCTION {compiler.FUNCTION_SIGNATURE} IS %s",
                (f"Compiled from the active rows of {MAPPINGS_TABLE}; body sha256 {digest}. "
                 f"Read through {compiler.VIEW}; change it with POST /api/ops/timeline/apply.",))
    return digest


def _counts(rows: Iterable[tuple]) -> dict[str, dict[str, int]]:
    """Per kind: events, distinct_ids, null_ids, attributed, and with_email when counted."""
    names = ("events", "distinct_ids", "null_ids", "attributed", "with_email")
    return {row[0]: {name: int(value) for name, value in zip(names, row[1:])} for row in rows}


def _query_counts(connect_query: Callable[[], Any], sql: str, params: tuple = ()) -> dict[str, dict[str, int]]:
    conn = connect_query()
    try:
        conn.autocommit = False
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute(sql, params)
            rows = cur.fetchall()
        conn.rollback()
        return _counts(rows)
    finally:
        conn.close()


def count_diff(before: dict[str, dict[str, int]], after: dict[str, dict[str, int]]) -> dict[str, dict[str, int]]:
    out = {}
    for kind in sorted(set(before) | set(after)):
        b = before.get(kind, {}).get("events", 0)
        a = after.get(kind, {}).get("events", 0)
        out[kind] = {"before": b, "after": a, "change": a - b}
        if "with_email" in after.get(kind, {}):
            out[kind]["after_with_email"] = after[kind]["with_email"]
    return out


def apply(
    conn: Any,
    doc: Any,
    *,
    ops_run_ref: str,
    applied_by: str,
    reason: str | None = None,
    dry_run: bool = False,
    expected_sha256: str | None = None,
    status: str = "active",
    request_id: str | None = None,
    connect_query: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Validate, count and (unless dry_run) install one program's mapping. See the module doc."""
    if not ops_run_ref:
        raise SpecError("ops_run_ref is required")
    if status not in STATUSES:
        raise SpecError("status must be active or paused")
    if expected_sha256 is not None and not (isinstance(expected_sha256, str) and _SHA_RE.match(expected_sha256)):
        raise SpecError("expected_sha256 must be a 64-character lowercase hex digest")
    plan = plan_spec(doc)
    digest = sha256(doc)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '10s'")
            cur.execute(f"LOCK TABLE {MAPPINGS_TABLE} IN SHARE ROW EXCLUSIVE MODE")
            cur.execute(
                f"SELECT version, spec_sha256, status, schema_fingerprints FROM {MAPPINGS_TABLE} "
                "WHERE program = %s",
                (plan.program,),
            )
            current = cur.fetchone()
            previous_sha = current[1] if current else None
            if current and expected_sha256 != previous_sha:
                raise Conflict(
                    f"{plan.program} already has a mapping (version {current[0]}, sha256 {previous_sha}); "
                    "send expected_sha256 with that digest to replace it"
                )
            if not current and expected_sha256 is not None:
                raise Conflict(f"{plan.program} has no mapping yet; leave expected_sha256 out")

            live = compiler.live_columns(cur, plan.relations())
            fingerprints = compiler.resolve(plan, live)
            unchanged = bool(current and previous_sha == digest and current[2] == status
                             and _json(current[3]) == fingerprints)

            before: dict[str, dict[str, int]] = {}
            after: dict[str, dict[str, int]] = {}
            if connect_query is not None:
                before = _query_counts(connect_query, compiler.BEFORE_COUNTS_SQL, (plan.program,))
                if status == "active":
                    after = _query_counts(connect_query, compiler.preview_sql(plan, fingerprints))
                    if not any(plan.email_link(s) for s in plan.sources):
                        for c in after.values():  # no email link: keep the counts as they were
                            c.pop("with_email", None)
                bad = sorted(k for k, c in after.items()
                             if c["null_ids"] or c["distinct_ids"] != c["events"])
                if bad:
                    raise SpecError("missing or duplicate event ids for kind(s) " + ", ".join(bad)
                                    + "; each kind's key column must be unique and not null")

            entries = active_entries(cur, skip=plan.program)
            if status == "active":
                entries.append((plan, fingerprints))
            compiled_sql, compiled = compiler.compile_function(entries)
            version = (current[0] if current else 0) + (0 if unchanged else 1)
            counts = count_diff(before, after)
            if not unchanged:
                cur.execute(
                    f"""
                    INSERT INTO {MAPPINGS_TABLE}
                        (program, status, version, spec_json, spec_sha256, schema_fingerprints,
                         ops_run_ref, reason, applied_at, applied_by)
                    VALUES (%s, %s, %s, %s::jsonb, %s, %s::jsonb, %s, %s, now(), %s)
                    ON CONFLICT (program) DO UPDATE SET
                        status = EXCLUDED.status, version = EXCLUDED.version,
                        spec_json = EXCLUDED.spec_json, spec_sha256 = EXCLUDED.spec_sha256,
                        schema_fingerprints = EXCLUDED.schema_fingerprints,
                        ops_run_ref = EXCLUDED.ops_run_ref, reason = EXCLUDED.reason,
                        applied_at = EXCLUDED.applied_at, applied_by = EXCLUDED.applied_by
                    """,
                    (plan.program, status, version, json.dumps(doc), digest, json.dumps(fingerprints),
                     ops_run_ref, reason, applied_by),
                )
                cur.execute(
                    f"""
                    INSERT INTO {HISTORY_TABLE}
                        (program, version, status, spec_json, spec_sha256, schema_fingerprints,
                         previous_sha256, compiled_sha256, event_counts, ops_run_ref, reason,
                         request_id, applied_by)
                    VALUES (%s, %s, %s, %s::jsonb, %s, %s::jsonb, %s, %s, %s::jsonb, %s, %s, %s, %s)
                    """,
                    (plan.program, version, status, json.dumps(doc), digest, json.dumps(fingerprints),
                     previous_sha, compiled, json.dumps(counts), ops_run_ref, reason, request_id,
                     applied_by),
                )
            recompile(cur, entries)
        if dry_run:
            conn.rollback()
        else:
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {
        "program": plan.program,
        "dry_run": dry_run,
        "applied": not dry_run,
        "changed": not unchanged,
        "status": status,
        "version": version,
        "previous_version": current[0] if current else None,
        "spec_sha256": digest,
        "previous_sha256": previous_sha,
        "compiled_sha256": compiled,
        "kinds": list(plan.kinds),
        "relations": list(plan.relations()),
        "counts": counts,
        "counted": connect_query is not None,
        "totals": {"before": sum(c["before"] for c in counts.values()),
                   "after": sum(c["after"] for c in counts.values())},
        "compiled_sql_chars": len(compiled_sql),
    }


def _relation_health(recorded: dict[str, Any], live: dict[str, str] | None,
                     used: dict[str, tuple[str, ...]]) -> dict[str, Any]:
    if live is None:
        return {"state": "missing"}
    diff = compiler.drift_diff(recorded["columns"], live)
    broken = [c for c in used if live.get(c) != recorded["columns"].get(c)]
    state = "broken" if broken else ("drifted" if compiler.has_drift(diff) else "ok")
    out: dict[str, Any] = {"state": state}
    if compiler.has_drift(diff):
        out["drift_diff"] = diff
    if broken:
        out["broken_columns"] = sorted(broken)
    return out


def status(conn: Any) -> dict[str, Any]:
    """Every mapping, its digest and last apply, each source table's health, and the compiled state."""
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT program, status, version, spec_sha256, spec_json, schema_fingerprints, ops_run_ref, "
            f"reason, applied_at, applied_by FROM {MAPPINGS_TABLE} ORDER BY program"
        )
        rows = _rows(cur)
        relations = {r for row in rows for r in _json(row["schema_fingerprints"])}
        live = compiler.live_columns(cur, relations)
        mappings = []
        for row in rows:
            doc, fps = _json(row.pop("spec_json")), _json(row.pop("schema_fingerprints"))
            try:
                plan = plan_spec(doc)
                requirements = plan.requirements()
                row["kinds"] = list(plan.kinds)
            except SpecError as exc:
                requirements, row["kinds"], row["spec_error"] = {}, [], str(exc)
            health = {rel: _relation_health(fp, live.get(rel), requirements.get(rel, {}))
                      for rel, fp in sorted(fps.items())}
            row["sources"] = health
            states = {h["state"] for h in health.values()}
            row["health"] = ("broken" if states & {"broken", "missing"}
                             else "drifted" if "drifted" in states else "ok")
            mappings.append(row)
        installed = compiled_sha256(cur)
        expected = None
        try:
            _, expected = compiler.compile_function(
                [(plan_spec(_json(r[1])), _json(r[2])) for r in _active_raw(cur)])
        except SpecError as exc:
            expected = f"error: {exc}"
        cur.execute(
            f"SELECT program, version, status, spec_sha256, ops_run_ref, applied_at, applied_by "
            f"FROM {HISTORY_TABLE} ORDER BY id DESC LIMIT 20"
        )
        history = _rows(cur)
    return {
        "count": len(mappings),
        "mappings": mappings,
        "compiled": {"installed": installed is not None, "installed_sha256": installed,
                     "expected_sha256": expected, "in_sync": installed == expected},
        "recent_history": history,
    }


def _active_raw(cur: Any) -> list[tuple]:
    cur.execute(
        f"SELECT program, spec_json, schema_fingerprints FROM {MAPPINGS_TABLE} "
        "WHERE status = 'active' ORDER BY program"
    )
    return cur.fetchall()


TABLES_IN_SCHEMAS_SQL = f"""
SELECT n.nspname || '.' || c.relname
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ({", ".join(compiler.literal(k) for k in compiler.SOURCE_RELKINDS)})
  AND n.nspname = ANY(%s::text[])
ORDER BY 1
"""


def pending(conn: Any, *, schema: str | None = None, table: str | None = None,
            include_ok: bool = False) -> dict[str, Any]:
    """Tables that need a review: unmapped tables and mapped tables whose columns changed.

    With ``schema`` (and optionally ``table``), every table there; with
    neither, every table a mapping reads plus the other tables in those
    schemas. Reads ``pg_catalog`` only.
    """
    if schema is not None and not SCHEMA_RE.match(schema):
        raise SpecError("schema must be a base_* or derived_* schema name")
    if table is not None:
        if schema is None:
            raise SpecError("table needs schema")
        if not TABLE_RE.match(table):
            raise SpecError("table must be a table name")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT program, status, version, spec_sha256, spec_json, schema_fingerprints "
            f"FROM {MAPPINGS_TABLE} ORDER BY program"
        )
        mapped: dict[str, list[dict[str, Any]]] = {}
        for program, state, version, digest, spec_json, fps in cur.fetchall():
            try:
                requirements = plan_spec(_json(spec_json)).requirements()
            except SpecError:
                requirements = {}
            for rel, fp in _json(fps).items():
                mapped.setdefault(rel, []).append({
                    "program": program, "status": state, "version": version, "spec_sha256": digest,
                    "recorded": fp, "used": requirements.get(rel, {}),
                })
        if schema is not None:
            schemas = [schema]
        else:
            schemas = sorted({rel.partition(".")[0] for rel in mapped})
        cur.execute(TABLES_IN_SCHEMAS_SQL, (schemas,))
        scope = {row[0] for row in cur.fetchall()}
        scope |= {rel for rel in mapped if rel.partition(".")[0] in schemas}
        if table is not None:
            scope = {rel for rel in scope if rel == f"{schema}.{table}"} or {f"{schema}.{table}"}
        live = compiler.live_columns(cur, scope)
    items = []
    for rel in sorted(scope):
        sch, _, tbl = rel.partition(".")
        cols = live.get(rel)
        if rel not in mapped:
            if cols is None:
                continue  # asked for a table that does not exist and no mapping reads
            items.append({"schema": sch, "table": tbl, "status": "unmapped", "columns": cols,
                          "fingerprint_sha256": compiler.fingerprint(cols)["sha256"], "mappings": []})
            continue
        for entry in mapped[rel]:
            health = _relation_health(entry["recorded"], cols, entry["used"])
            if health["state"] == "ok" and not include_ok:
                continue
            item = {
                "schema": sch, "table": tbl,
                "status": health["state"] if health["state"] != "broken" else "drifted",
                "breaks_mapping": health["state"] in ("broken", "missing"),
                "drift_diff": health.get("drift_diff", {"added": [], "removed": [], "type_changed": []}),
                "broken_columns": health.get("broken_columns", []),
                "mappings": [{k: entry[k] for k in ("program", "status", "version", "spec_sha256")}],
                "recorded_sha256": entry["recorded"].get("sha256"),
                "fingerprint_sha256": compiler.fingerprint(cols)["sha256"] if cols is not None else None,
            }
            items.append(item)
    truncated = len(items) > MAX_PENDING_ITEMS
    counts: dict[str, int] = {}
    for item in items:
        counts[item["status"]] = counts.get(item["status"], 0) + 1
    return {"count": len(items), "status_counts": counts, "schemas": schemas,
            "items": items[:MAX_PENDING_ITEMS], "truncated": truncated}
