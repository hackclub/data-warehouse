"""Move the program databases Sling mirrored onto the native Orchard sync, once.

``warehouse_catalog.json`` pins each such Orchard database to its old
``base_orchard_<program>`` schema, and ``sling_migration.py`` records what its
Sling config copied. For each pinned database this module:

1. Plans (read-only): one approval per table from the Sling config (copied
   tables included, with the columns it left out excluded, plus every credential
   column ``secret_columns/inventory.py`` lists; every other table excluded), the
   schema the database must move to, and the Sling tables in that schema that no
   approved table will replace (``leftovers``: ``*_tmp`` copies, tables Sling
   kept after the app dropped them, ``ariw`` tables the native sync names
   ``ariw__<table>``). A Sling table for a listed table the source no longer has
   as a table (a view or materialized view, which the native sync does not copy)
   is reported as ``kept_tables`` and never dropped.
2. Applies (``--apply``), holding the data sync's advisory lock so no sync cycle
   runs in between: moves the database's rows in the sync's own tables to the
   pinned schema, records the approval (``apply_approval_spec``, which replaces a
   whole-database ``exclude_db``), and with ``--drop-leftovers`` drops the
   leftovers. The next data sync then replaces each Sling table in place (one
   transaction per table, grants kept) and keeps it current.

It is idempotent: a database already on its pinned schema whose current approvals
match the plan needs nothing, and a second run changes nothing. A database that is
not enrolled yet, or whose columns the catalog sync has not recorded, is
reported as blocked and left alone.
"""

from __future__ import annotations

import dataclasses
import json
import time
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

from psycopg2 import sql

from orpheus_engine.defs.secret_columns.inventory import excluded_columns as inventory_excluded_columns

from .approvals import APPROVALS_TABLE, TABLE_STATUS_TABLE, apply_approval_spec
from .catalog import CATALOG_COLUMNS_TABLE, CATALOG_DATABASES_TABLE
from .config import target_table_name
from .introspect import compute_table_schema_fingerprint
from .sling_migration import SLING_MIRRORS, SlingMirror
from .state import (
    DATA_SYNC_LOCK_NAME,
    DB_STATE_TABLE,
    TARGETS_TABLE,
    cycle_advisory_lock_key,
    release_advisory_lock_database,
    try_advisory_lock_database,
)

APPROVED_BY = "sling-cutover"
DEFAULT_OPS_RUN_REF = "orpheus_engine/defs/orchard_sync/sling_migration.py"
NOT_COPIED_REASON = (
    "Not copied by the Sling mirror this database replaced ({program}); "
    "approve it to start copying."
)
COPIED_REASON = "Copied by the Sling mirror this database replaced ({program})."
EXCLUDED_COLUMN_REASON = "Left out by the Sling mirror this database replaced ({program})."
SECRET_COLUMN_REASON = "Credential column listed in secret_columns/inventory.py."
DB_RATIONALE = (
    "Native Orchard sync replaces the Sling mirror {schema} ({program}); tables and "
    "columns as its Sling config copied them."
)

# Tables whose rows move from the old schema name to the pinned one, in this order.
_REKEY_TABLES = (
    TARGETS_TABLE,
    DB_STATE_TABLE,
    CATALOG_DATABASES_TABLE,
    CATALOG_COLUMNS_TABLE,
    TABLE_STATUS_TABLE,
)


@dataclass(frozen=True)
class CurrentApproval:
    table_action: str
    target_schema: str
    table_schema_fingerprint: str | None
    column_actions: Mapping[str, str]


@dataclass(frozen=True)
class DatabaseState:
    """What the warehouse knows about one pinned database (read by ``load_states``)."""

    database_id: str
    enrolled_schema: str | None  # private.orchard_sync_targets.target_schema
    catalog_schema: str | None  # ops.orchard_catalog_databases.target_schema
    catalog_columns: Mapping[tuple[str, str], Mapping[str, str]]  # (schema, table) -> {col: type}, ordered
    db_action: str | None  # current whole-database approval: include, exclude_db or None
    approvals: Mapping[tuple[str, str], CurrentApproval]
    warehouse_tables: tuple[str, ...]  # base tables now in the pinned schema
    schema_owners: Mapping[str, str] = field(default_factory=dict)  # other enrolled db -> pinned schema clash


@dataclass(frozen=True)
class TablePlan:
    source_schema: str
    table_name: str
    warehouse_table: str
    action: str  # include | exclude
    excluded_columns: tuple[str, ...] = ()
    secret_columns: tuple[str, ...] = ()
    unknown_rule_columns: tuple[str, ...] = ()  # named by the Sling config, not in the live table
    changed: bool = True


@dataclass
class DatabasePlan:
    schema: str
    database_id: str
    program: str
    current_schema: str | None
    blockers: list[str] = field(default_factory=list)
    tables: list[TablePlan] = field(default_factory=list)
    missing_tables: list[str] = field(default_factory=list)  # in the Sling config, not in the source
    leftovers: list[str] = field(default_factory=list)
    # Sling tables for a listed table the source no longer has as a table (a view,
    # a materialized view, or dropped): never dropped by --drop-leftovers.
    kept_tables: list[str] = field(default_factory=list)
    approval_spec: dict[str, Any] | None = None

    @property
    def rekey(self) -> bool:
        return self.current_schema is not None and self.current_schema != self.schema

    @property
    def status(self) -> str:
        if self.blockers:
            return "blocked"
        if self.rekey or self.approval_spec is not None:
            return "ready"
        return "done"

    def summary(self) -> dict[str, Any]:
        included = [t for t in self.tables if t.action == "include"]
        return {
            "schema": self.schema,
            "database_id": self.database_id,
            "program": self.program,
            "status": self.status,
            "blockers": list(self.blockers),
            "current_schema": self.current_schema,
            "rekey": self.rekey,
            "tables_included": len(included),
            "tables_excluded": sum(1 for t in self.tables if t.action == "exclude"),
            "approvals_to_write": len(self.approval_spec["tables"]) if self.approval_spec else 0,
            "columns_excluded": sum(len(t.excluded_columns) for t in included),
            "secret_columns_excluded": sorted(
                f"{t.warehouse_table}.{c}" for t in included for c in t.secret_columns
            ),
            "renamed_tables": sorted(
                f"{t.source_schema}.{t.table_name} -> {t.warehouse_table}"
                for t in included
                if t.source_schema != "public"
            ),
            "missing_tables": list(self.missing_tables),
            "unknown_rule_columns": sorted(
                f"{t.source_schema}.{t.table_name}.{c}" for t in self.tables for c in t.unknown_rule_columns
            ),
            "leftovers": list(self.leftovers),
            "kept_tables": list(self.kept_tables),
        }


def check_mirrors_match_pins(pins: Mapping[str, str], mirrors: Mapping[str, SlingMirror] = SLING_MIRRORS) -> None:
    """Fail unless every pinned Orchard schema has exactly one Sling record and vice versa."""
    pinned = set(pins.values())
    recorded = set(mirrors)
    if pinned != recorded:
        raise ValueError(
            "warehouse_catalog.json Orchard pins and sling_migration.SLING_MIRRORS differ: "
            f"pinned only {sorted(pinned - recorded)}, recorded only {sorted(recorded - pinned)}"
        )


def plan_database(
    *,
    schema: str,
    database_id: str,
    mirror: SlingMirror,
    state: DatabaseState,
    ops_run_ref: str = DEFAULT_OPS_RUN_REF,
) -> DatabasePlan:
    """The approval and moves one pinned database needs (pure: reads nothing)."""
    plan = DatabasePlan(
        schema=schema,
        database_id=database_id,
        program=mirror.program,
        current_schema=state.enrolled_schema,
    )
    if state.enrolled_schema is None:
        plan.blockers.append("not enrolled in private.orchard_sync_targets (run discover-targets)")
    if not state.catalog_columns:
        plan.blockers.append("no columns in ops.orchard_catalog_columns (run sync-catalog)")
    elif state.catalog_schema not in (None, schema, state.enrolled_schema):
        plan.blockers.append(
            f"ops.orchard_catalog_databases names {state.catalog_schema!r}, "
            f"neither the pin nor the enrolled schema"
        )
    for other_db, other_schema in sorted(state.schema_owners.items()):
        plan.blockers.append(f"{other_schema} is already the target of Orchard database {other_db}")

    live_keys = set(state.catalog_columns)
    for key in sorted(mirror.tables):
        src_schema, _, tbl = key.partition(".")
        if (src_schema, tbl) not in live_keys:
            plan.missing_tables.append(key)

    approved_names: set[str] = set()
    spec_tables: dict[str, Any] = {}
    db_was_excluded = state.db_action == "exclude_db"
    for (src_schema, tbl), columns in sorted(state.catalog_columns.items()):
        wh_table = target_table_name(src_schema, tbl)
        rule = mirror.rule_for(src_schema, tbl)
        current = state.approvals.get((src_schema, tbl))
        if rule is None:
            table_plan = TablePlan(src_schema, tbl, wh_table, "exclude")
            desired_matches = (
                current is not None
                and current.table_action == "exclude"
                and current.target_schema == schema
            )
            spec_entry: dict[str, Any] = {
                "table_action": "exclude",
                "rationale": NOT_COPIED_REASON.format(program=mirror.program),
            }
        else:
            col_names = list(columns)
            rule_named = rule.only if rule.only is not None else rule.exclude
            unknown = tuple(c for c in rule_named if c not in columns)
            secret = tuple(c for c in inventory_excluded_columns(schema, wh_table) if c in columns)
            excluded = tuple(dict.fromkeys((*rule.excluded_columns(col_names), *secret)))
            fingerprint = compute_table_schema_fingerprint(columns.items())
            column_actions = {c: ("exclude" if c in excluded else "include") for c in col_names}
            table_plan = TablePlan(
                src_schema,
                tbl,
                wh_table,
                "include",
                excluded_columns=excluded,
                secret_columns=tuple(c for c in secret if c in excluded),
                unknown_rule_columns=unknown,
            )
            approved_names.add(wh_table)
            desired_matches = (
                current is not None
                and current.table_action == "include"
                and current.target_schema == schema
                and current.table_schema_fingerprint == fingerprint
                and dict(current.column_actions) == column_actions
            )
            spec_entry = {
                "table_action": "include",
                "table_schema_fingerprint": fingerprint,
                "rationale": COPIED_REASON.format(program=mirror.program),
                "columns": {
                    c: (
                        {
                            "action": "exclude",
                            "reason": SECRET_COLUMN_REASON
                            if c in secret
                            else EXCLUDED_COLUMN_REASON.format(program=mirror.program),
                        }
                        if column_actions[c] == "exclude"
                        else {"action": "include"}
                    )
                    for c in col_names
                },
            }
        changed = db_was_excluded or not desired_matches
        plan.tables.append(dataclasses.replace(table_plan, changed=changed))
        if table_plan.action == "include" and len(table_plan.excluded_columns) == len(columns):
            plan.blockers.append(
                f"{src_schema}.{tbl}: the Sling rule keeps none of the live columns"
            )
        if changed:
            spec_tables[f"{src_schema}.{tbl}"] = spec_entry

    missing_names = {target_table_name(*key.split(".", 1)) for key in plan.missing_tables}
    unreplaced = [t for t in state.warehouse_tables if t not in approved_names]
    plan.kept_tables = sorted(t for t in unreplaced if t in missing_names)
    plan.leftovers = sorted(t for t in unreplaced if t not in missing_names)
    if spec_tables or db_was_excluded:
        plan.approval_spec = {
            "schema_version": 1,
            "database_id": database_id,
            "target_schema": schema,
            "ops_run_ref": ops_run_ref,
            "approved_by": APPROVED_BY,
            "db_action": "include",
            "db_rationale": DB_RATIONALE.format(schema=schema, program=mirror.program),
            "tables": spec_tables,
        }
    if plan.approval_spec is not None and not plan.approval_spec["tables"]:
        plan.blockers.append("the source has no tables to approve")
    return plan


# ---------------------------------------------------------------------------
# Reading the warehouse (read-only)
# ---------------------------------------------------------------------------


def _regclass(cur: Any, name: str) -> bool:
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (name,))
    return bool(cur.fetchone()[0])


def load_states(conn: Any, pins: Mapping[str, str]) -> dict[str, DatabaseState]:
    """Read every pinned database's state from the warehouse. Reads only.

    ``private.orchard_sync_targets`` has row-level security: only the sync's own
    login sees its rows, so run this as that login (bin/warehouse-orchard-sync).
    """
    ids = sorted(pins)
    enrolled: dict[str, str] = {}
    owners: dict[str, str] = {}
    catalog_schema: dict[str, str] = {}
    columns: dict[str, dict[tuple[str, str], dict[str, str]]] = {i: {} for i in ids}
    db_action: dict[str, str] = {}
    approvals: dict[str, dict[tuple[str, str], CurrentApproval]] = {i: {} for i in ids}
    tables: dict[str, list[str]] = {}
    with conn.cursor() as cur:
        if _regclass(cur, TARGETS_TABLE):
            cur.execute(f"SELECT database_id, target_schema FROM {TARGETS_TABLE}")
            for db_id, schema in cur.fetchall():
                if db_id in pins:
                    enrolled[db_id] = schema
                elif schema in set(pins.values()):
                    owners[schema] = db_id
        if _regclass(cur, CATALOG_DATABASES_TABLE):
            cur.execute(
                f"SELECT database_id, target_schema FROM {CATALOG_DATABASES_TABLE} WHERE database_id = ANY(%s)",
                (ids,),
            )
            catalog_schema.update({r[0]: r[1] for r in cur.fetchall()})
        if _regclass(cur, CATALOG_COLUMNS_TABLE):
            cur.execute(
                f"""
                SELECT database_id, source_schema, table_name, column_name, pg_type
                FROM {CATALOG_COLUMNS_TABLE}
                WHERE database_id = ANY(%s)
                ORDER BY database_id, source_schema, table_name, ordinal_position
                """,
                (ids,),
            )
            for db_id, src_schema, tbl, col, pg_type in cur.fetchall():
                columns[db_id].setdefault((src_schema, tbl), {})[col] = pg_type
        if _regclass(cur, APPROVALS_TABLE):
            cur.execute(
                f"""
                SELECT database_id, source_schema, table_name, target_schema, db_action,
                       table_action, table_schema_fingerprint, column_rules_json
                FROM {APPROVALS_TABLE}
                WHERE is_current AND database_id = ANY(%s)
                """,
                (ids,),
            )
            for db_id, src_schema, tbl, schema, d_action, t_action, fp, rules in cur.fetchall():
                if src_schema == "*" and tbl == "*":
                    db_action[db_id] = d_action
                    continue
                rules = rules if isinstance(rules, dict) else json.loads(rules or "{}")
                approvals[db_id][(src_schema, tbl)] = CurrentApproval(
                    table_action=t_action,
                    target_schema=schema,
                    table_schema_fingerprint=fp,
                    column_actions={c: str(r.get("action")) for c, r in rules.items()},
                )
        cur.execute(
            """
            SELECT n.nspname, c.relname
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = ANY(%s) AND c.relkind IN ('r', 'p')
            ORDER BY 1, 2
            """,
            (sorted(set(pins.values())),),
        )
        for schema, rel in cur.fetchall():
            tables.setdefault(schema, []).append(rel)
    conn.commit()
    return {
        db_id: DatabaseState(
            database_id=db_id,
            enrolled_schema=enrolled.get(db_id),
            catalog_schema=catalog_schema.get(db_id),
            catalog_columns=columns[db_id],
            db_action=db_action.get(db_id),
            approvals=approvals[db_id],
            warehouse_tables=tuple(tables.get(pins[db_id], ())),
            schema_owners={owners[pins[db_id]]: pins[db_id]} if pins[db_id] in owners else {},
        )
        for db_id in ids
    }


def plan_all(
    conn: Any,
    pins: Mapping[str, str],
    *,
    database_ids: Iterable[str] | None = None,
    ops_run_ref: str = DEFAULT_OPS_RUN_REF,
) -> list[DatabasePlan]:
    check_mirrors_match_pins(pins, SLING_MIRRORS)
    wanted = set(database_ids or pins)
    unknown = wanted - set(pins)
    if unknown:
        raise ValueError(f"Not pinned in warehouse_catalog.json: {sorted(unknown)}")
    selected = {db: schema for db, schema in pins.items() if db in wanted}
    states = load_states(conn, selected)
    return [
        plan_database(
            schema=schema,
            database_id=db_id,
            mirror=SLING_MIRRORS[schema],
            state=states[db_id],
            ops_run_ref=ops_run_ref,
        )
        for db_id, schema in sorted(selected.items(), key=lambda kv: kv[1])
    ]


# ---------------------------------------------------------------------------
# Applying (writes, under the data sync's advisory lock)
# ---------------------------------------------------------------------------


def _acquire_data_sync_lock(conn: Any, *, wait_s: float, poll_s: float = 5.0) -> bool:
    key = cycle_advisory_lock_key(DATA_SYNC_LOCK_NAME)
    deadline = time.monotonic() + max(0.0, wait_s)
    while True:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (key,))
            got = bool(cur.fetchone()[0])
        conn.commit()
        if got or time.monotonic() >= deadline:
            return got
        time.sleep(poll_s)


def _release_data_sync_lock(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s)", (cycle_advisory_lock_key(DATA_SYNC_LOCK_NAME),))
    conn.commit()


def _rekey(conn: Any, plan: DatabasePlan) -> dict[str, int]:
    moved: dict[str, int] = {}
    with conn.cursor() as cur:
        for table in _REKEY_TABLES:
            if not _regclass(cur, table):
                continue
            schema_name, rel = table.split(".", 1)
            cur.execute(
                sql.SQL("UPDATE {}.{} SET target_schema = %s WHERE database_id = %s AND target_schema <> %s").format(
                    sql.Identifier(schema_name), sql.Identifier(rel)
                ),
                (plan.schema, plan.database_id, plan.schema),
            )
            moved[table] = cur.rowcount
    conn.commit()
    return moved


def _rekey_back(conn: Any, plan: DatabasePlan) -> None:
    """Undo ``_rekey`` after a failed approval, so an excluded database never sits on its pin."""
    assert plan.current_schema is not None
    with conn.cursor() as cur:
        for table in _REKEY_TABLES:
            if not _regclass(cur, table):
                continue
            schema_name, rel = table.split(".", 1)
            cur.execute(
                sql.SQL("UPDATE {}.{} SET target_schema = %s WHERE database_id = %s AND target_schema = %s").format(
                    sql.Identifier(schema_name), sql.Identifier(rel)
                ),
                (plan.current_schema, plan.database_id, plan.schema),
            )
    conn.commit()


def _drop_leftovers(conn: Any, plan: DatabasePlan) -> list[str]:
    dropped: list[str] = []
    with conn.cursor() as cur:
        for rel in plan.leftovers:
            cur.execute(
                sql.SQL("DROP TABLE IF EXISTS {}.{}").format(sql.Identifier(plan.schema), sql.Identifier(rel))
            )
            dropped.append(rel)
    conn.commit()
    return dropped


def apply_plans(
    conn: Any,
    plans: list[DatabasePlan],
    *,
    drop_leftovers: bool = False,
    lock_wait_s: float = 900.0,
) -> list[dict[str, Any]]:
    """Apply every ready plan, holding the data sync's advisory lock throughout.

    Each database's moves and approval commit before the next one starts, so a
    failure leaves earlier databases done and later ones untouched; run it again.
    """
    results: list[dict[str, Any]] = []
    ready = [p for p in plans if p.status == "ready" or (drop_leftovers and p.status == "done" and p.leftovers)]
    if not ready:
        return [{**p.summary(), "applied": False} for p in plans]
    if not _acquire_data_sync_lock(conn, wait_s=lock_wait_s):
        raise RuntimeError(
            f"Another orchard_data_sync cycle held the {DATA_SYNC_LOCK_NAME!r} lock for {lock_wait_s:.0f}s; try again"
        )
    try:
        for plan in plans:
            entry: dict[str, Any] = {**plan.summary(), "applied": False}
            if plan not in ready:
                results.append(entry)
                continue
            if not try_advisory_lock_database(conn, plan.database_id):
                entry["error"] = "another session holds this database's sync lock"
                results.append(entry)
                continue
            try:
                if plan.rekey:
                    entry["rekeyed_rows"] = _rekey(conn, plan)
                if plan.approval_spec is not None:
                    try:
                        applied = apply_approval_spec(conn, plan.approval_spec)
                    except Exception:
                        conn.rollback()
                        if plan.rekey:
                            _rekey_back(conn, plan)
                            entry["rekey_undone"] = True
                        raise
                    entry["approvals_written"] = len(applied["approvals"])
                if drop_leftovers and plan.leftovers:
                    entry["leftovers_dropped"] = _drop_leftovers(conn, plan)
                entry["applied"] = True
            except Exception as exc:
                conn.rollback()
                entry["error"] = f"{type(exc).__name__}: {exc}"
            finally:
                release_advisory_lock_database(conn, plan.database_id)
            results.append(entry)
    finally:
        _release_data_sync_lock(conn)
    return results
