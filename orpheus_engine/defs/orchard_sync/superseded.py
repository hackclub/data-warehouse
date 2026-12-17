"""Find superseded copies of Orchard databases: ``base_orchard_*`` schemas no sync writes any more.

The native Orchard sync names a database's schema after its Orchard project
(``sanitize_target_schema``) unless ``warehouse_catalog.json`` pins another name.
When a database moves to a new schema (a pin added after its first sync, or a
second database in the same project, which adds the database label to the name),
the sync writes the new schema and never touches the old one again. The old
schema keeps a frozen copy of the data, still readable and still listed beside
the live one, with nothing to say which is current.

This module finds those schemas from the sync's own records, so no schema name is
written down here:

* an *orphan* is a ``base_orchard_*`` schema that none of the sync's registries
  (``ops.orchard_sync_state``, ``ops.orchard_sync_table_status``,
  ``ops.orchard_catalog_databases``) names;
* ``ops.orchard_catalog_history`` keeps the schema each database was catalogued
  under, so it tells which database an orphan held and where that database syncs
  now (its *replacement*).

An orphan is **superseded** when every check below passes, and **needs review**
otherwise (it stays visible, with the reasons):

1. it is not declared in ``warehouse_catalog.json`` (a declared schema is never a
   copy);
2. the history names exactly one database for it, and that database now syncs
   into exactly one other schema, which exists;
3. that replacement synced within ``REPLACEMENT_MAX_AGE``;
4. it holds plain tables only, and each one exists in the replacement, with every
   column, and is ``syncing`` or ``drift_paused`` there (so the replacement holds
   the same data, newer). A table the replacement excludes, errors on or has not
   copied yet could hold data found nowhere else, so it needs review;
5. nothing outside it depends on it (views, rules, foreign keys), and no role but
   its owner holds a grant on it or its tables.

An orphan with no history at all is left alone: nothing shows what it was.

Reading only: the SQL selects from the sync's ``ops`` tables and ``pg_catalog``.
Nothing here drops or changes a schema. ``render_drop_sql`` prints guarded SQL for
a reviewed drop, to be run by a person with ``bin/warehouse-admin-psql``.

warehouse-mcp keeps a copy of ``SUPERSEDED_SCHEMAS_SQL`` and ``classify`` (its
Docker image holds only ``warehouse-mcp/``); ``test_orchard_superseded.py`` fails
when the copies drift.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping, Optional, Sequence

from orpheus_engine.warehouse_catalog import CATALOG_PATH, load_schemas, pinned_schemas

from .config import ORCHARD_TARGET_PREFIX

VERDICT_SUPERSEDED = "superseded"
VERDICT_NEEDS_REVIEW = "needs_review"

# How recently the replacement must have synced for the old copy to count as
# superseded. Generous, so a sync outage of a few hours does not bring every old
# copy back into discovery; the replacement's own freshness row shows the outage.
REPLACEMENT_MAX_AGE = timedelta(hours=24)

# Replacement table statuses that hold the database's data. drift_paused tables
# stopped at a schema change, after the move, so they are still newer than the
# old copy.
REPLACEMENT_HOLDS_DATA_STATUSES = ("syncing", "drift_paused")

# One row per orphan base_orchard_* schema, with the evidence classify() reads.
# Arrays are text[] so both psycopg2 and psycopg 3 return Python lists.
SUPERSEDED_SCHEMAS_SQL = """
WITH registered AS (
    SELECT target_schema FROM ops.orchard_sync_state
    UNION SELECT target_schema FROM ops.orchard_sync_table_status
    UNION SELECT target_schema FROM ops.orchard_catalog_databases
),
orphan AS (
    SELECT n.oid, n.nspname, n.nspowner, n.nspacl
    FROM pg_catalog.pg_namespace n
    WHERE n.nspname LIKE 'base\\_orchard\\_%%'
      AND n.nspname NOT IN (SELECT target_schema FROM registered WHERE target_schema IS NOT NULL)
),
history AS (
    SELECT h.target_schema, h.database_id
    FROM ops.orchard_catalog_history h
    WHERE h.target_schema IN (SELECT nspname FROM orphan)
    GROUP BY 1, 2
),
mapped AS (
    SELECT o.oid AS schema_oid,
           o.nspname AS schema_name,
           array_agg(DISTINCT h.database_id::text)
               FILTER (WHERE h.database_id IS NOT NULL) AS database_ids,
           array_agg(DISTINCT d.target_schema::text)
               FILTER (WHERE d.target_schema IS NOT NULL) AS replacement_schemas
    FROM orphan o
    LEFT JOIN history h ON h.target_schema = o.nspname
    LEFT JOIN ops.orchard_catalog_databases d ON d.database_id = h.database_id
    GROUP BY o.oid, o.nspname
),
old_rel AS (
    SELECT m.schema_name, c.oid, c.relname, c.relkind, c.relowner, c.relacl
    FROM mapped m
    JOIN pg_catalog.pg_class c ON c.relnamespace = m.schema_oid
    WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f')
),
single AS (
    SELECT schema_name, replacement_schemas[1] AS replacement
    FROM mapped
    WHERE cardinality(replacement_schemas) = 1
)
SELECT m.schema_name,
       coalesce(m.database_ids, ARRAY[]::text[]) AS database_ids,
       coalesce(m.replacement_schemas, ARRAY[]::text[]) AS replacement_schemas,
       (SELECT to_regnamespace(quote_ident(s.replacement)) IS NOT NULL
          FROM single s WHERE s.schema_name = m.schema_name) AS replacement_exists,
       (SELECT max(st.last_synced_at) FROM ops.orchard_sync_state st
          JOIN single s ON s.replacement = st.target_schema
         WHERE s.schema_name = m.schema_name) AS replacement_last_synced_at,
       (SELECT count(*) FROM old_rel r WHERE r.schema_name = m.schema_name)::integer
           AS relation_count,
       (SELECT count(*) FROM old_rel r
         WHERE r.schema_name = m.schema_name AND r.relkind NOT IN ('r', 'p'))::integer
           AS non_table_count,
       (SELECT count(*) FROM old_rel r
          LEFT JOIN single s ON s.schema_name = r.schema_name
         WHERE r.schema_name = m.schema_name
           AND (s.replacement IS NULL
                OR to_regclass(format('%%I.%%I', s.replacement, r.relname)) IS NULL))::integer
           AS tables_missing_in_replacement,
       (SELECT count(*) FROM old_rel r
          JOIN single s ON s.schema_name = r.schema_name
         WHERE r.schema_name = m.schema_name
           AND NOT EXISTS (
               SELECT 1 FROM ops.orchard_sync_table_status ts
               WHERE ts.target_schema = s.replacement
                 AND ts.warehouse_table_name = r.relname
                 AND ts.sync_status = ANY(%(holds_data)s)))::integer
           AS tables_without_data_in_replacement,
       (SELECT count(*) FROM old_rel r
          JOIN single s ON s.schema_name = r.schema_name
          JOIN pg_catalog.pg_attribute a
            ON a.attrelid = r.oid AND a.attnum > 0 AND NOT a.attisdropped
         WHERE r.schema_name = m.schema_name
           AND NOT EXISTS (
               SELECT 1 FROM pg_catalog.pg_attribute b
               WHERE b.attrelid = to_regclass(format('%%I.%%I', s.replacement, r.relname))
                 AND b.attname = a.attname AND b.attnum > 0 AND NOT b.attisdropped))::integer
           AS columns_only_in_old,
       (SELECT count(DISTINCT (dep.classid, dep.objid)) FROM old_rel r
          JOIN pg_catalog.pg_depend dep
            ON dep.refobjid = r.oid AND dep.refclassid = 'pg_catalog.pg_class'::regclass
          LEFT JOIN pg_catalog.pg_rewrite rw
            ON dep.classid = 'pg_catalog.pg_rewrite'::regclass AND rw.oid = dep.objid
          LEFT JOIN pg_catalog.pg_constraint con
            ON dep.classid = 'pg_catalog.pg_constraint'::regclass AND con.oid = dep.objid
          LEFT JOIN pg_catalog.pg_class depc ON depc.oid = coalesce(rw.ev_class, con.conrelid)
         WHERE r.schema_name = m.schema_name
           AND (rw.oid IS NOT NULL OR con.oid IS NOT NULL)
           AND depc.relnamespace IS DISTINCT FROM m.schema_oid)::integer
           AS outside_dependents,
       (SELECT count(*) FROM (
            SELECT e.grantee
            FROM pg_catalog.pg_namespace n, LATERAL aclexplode(n.nspacl) e
            WHERE n.oid = m.schema_oid AND e.grantee <> n.nspowner
              AND pg_catalog.pg_get_userbyid(e.grantee) NOT IN ('hc_warehouse_mcp', 'hc_warehouse_agent', 'hc_warehouse_ops_query')
            UNION ALL
            SELECT e.grantee
            FROM old_rel r, LATERAL aclexplode(r.relacl) e
            WHERE r.schema_name = m.schema_name AND e.grantee <> r.relowner
              AND pg_catalog.pg_get_userbyid(e.grantee) NOT IN ('hc_warehouse_mcp', 'hc_warehouse_agent', 'hc_warehouse_ops_query')
        ) g)::integer AS extra_grants
FROM mapped m
ORDER BY m.schema_name
"""


@dataclass(frozen=True)
class OrphanEvidence:
    """One row of ``SUPERSEDED_SCHEMAS_SQL``."""

    schema_name: str
    database_ids: tuple[str, ...]
    replacement_schemas: tuple[str, ...]
    replacement_exists: Optional[bool]
    replacement_last_synced_at: Optional[datetime]
    relation_count: int
    non_table_count: int
    tables_missing_in_replacement: int
    tables_without_data_in_replacement: int
    columns_only_in_old: int
    outside_dependents: int
    extra_grants: int

    @classmethod
    def from_row(cls, row: Sequence[Any]) -> "OrphanEvidence":
        (
            schema_name, database_ids, replacement_schemas, replacement_exists,
            replacement_last_synced_at, relation_count, non_table_count,
            tables_missing, tables_without_data, columns_only_in_old,
            outside_dependents, extra_grants,
        ) = row
        return cls(
            schema_name=str(schema_name),
            database_ids=tuple(sorted(str(d) for d in (database_ids or ()))),
            replacement_schemas=tuple(sorted(str(s) for s in (replacement_schemas or ()))),
            replacement_exists=replacement_exists,
            replacement_last_synced_at=replacement_last_synced_at,
            relation_count=int(relation_count or 0),
            non_table_count=int(non_table_count or 0),
            tables_missing_in_replacement=int(tables_missing or 0),
            tables_without_data_in_replacement=int(tables_without_data or 0),
            columns_only_in_old=int(columns_only_in_old or 0),
            outside_dependents=int(outside_dependents or 0),
            extra_grants=int(extra_grants or 0),
        )


@dataclass(frozen=True)
class OrphanSchema:
    """An orphan ``base_orchard_*`` schema and what to do with it."""

    schema_name: str
    verdict: str  # VERDICT_SUPERSEDED | VERDICT_NEEDS_REVIEW
    replacement: Optional[str]
    database_ids: tuple[str, ...]
    relation_count: int
    reasons: tuple[str, ...] = field(default=())

    @property
    def superseded(self) -> bool:
        return self.verdict == VERDICT_SUPERSEDED

    def describe(self) -> str:
        """One line for a freshness reason, a log or a reply."""
        if self.superseded:
            return (
                f"Superseded copy of Orchard database {self.database_ids[0]}: no sync writes it "
                f"since the database moved to {self.replacement}. Use {self.replacement}."
            )
        target = f" (database moved to {self.replacement})" if self.replacement else ""
        return f"Orphaned Orchard schema{target}, needs review: " + "; ".join(self.reasons) + "."

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema_name": self.schema_name,
            "verdict": self.verdict,
            "replacement": self.replacement,
            "database_ids": list(self.database_ids),
            "relation_count": self.relation_count,
            "reasons": list(self.reasons),
        }


def _plural(n: int, word: str) -> str:
    return f"{n} {word}{'' if n == 1 else 's'}"


def classify(
    evidence: OrphanEvidence,
    *,
    declared: Iterable[str] = (),
    now: Optional[datetime] = None,
    max_age: timedelta = REPLACEMENT_MAX_AGE,
) -> Optional[OrphanSchema]:
    """The verdict for one orphan, or None for an orphan with no history.

    ``declared`` is every schema ``warehouse_catalog.json`` declares (schemas and
    pins); such a schema is never superseded.
    """
    if not evidence.database_ids:
        return None
    now = now or datetime.now(timezone.utc)
    reasons: list[str] = []
    replacement = evidence.replacement_schemas[0] if len(evidence.replacement_schemas) == 1 else None

    if evidence.schema_name in set(declared):
        reasons.append("declared in warehouse_catalog.json")
    if len(evidence.database_ids) != 1:
        reasons.append(f"the sync's history names {len(evidence.database_ids)} databases for it")
    if not evidence.replacement_schemas:
        reasons.append("its database is no longer in the Orchard catalog")
    elif len(evidence.replacement_schemas) > 1:
        reasons.append("its databases now sync into " + ", ".join(evidence.replacement_schemas))
    elif not evidence.replacement_exists:
        reasons.append(f"the replacement schema {replacement} does not exist")
    else:
        synced = evidence.replacement_last_synced_at
        if synced is None:
            reasons.append(f"{replacement} has never synced")
        elif now - synced > max_age:
            hours = int((now - synced).total_seconds() // 3600)
            reasons.append(f"{replacement} last synced {hours} h ago")
    if evidence.non_table_count:
        reasons.append(f"it holds {_plural(evidence.non_table_count, 'view or foreign table')}")
    if evidence.tables_missing_in_replacement:
        reasons.append(
            f"{_plural(evidence.tables_missing_in_replacement, 'table')} missing from the replacement"
        )
    if evidence.tables_without_data_in_replacement:
        reasons.append(
            f"{_plural(evidence.tables_without_data_in_replacement, 'table')} not syncing in the replacement"
        )
    if evidence.columns_only_in_old:
        reasons.append(f"{_plural(evidence.columns_only_in_old, 'column')} found only in the old copy")
    if evidence.outside_dependents:
        reasons.append(f"{_plural(evidence.outside_dependents, 'view or constraint')} elsewhere depends on it")
    if evidence.extra_grants:
        reasons.append(f"{_plural(evidence.extra_grants, 'grant')} to roles other than its owner")

    return OrphanSchema(
        schema_name=evidence.schema_name,
        verdict=VERDICT_NEEDS_REVIEW if reasons else VERDICT_SUPERSEDED,
        replacement=replacement,
        database_ids=evidence.database_ids,
        relation_count=evidence.relation_count,
        reasons=tuple(reasons),
    )


def declared_orchard_schemas(catalog_path=CATALOG_PATH) -> frozenset[str]:
    """Every ``base_orchard_*`` name ``warehouse_catalog.json`` declares or pins."""
    names = {s.name for s in load_schemas(catalog_path)}
    names.update(pinned_schemas(ORCHARD_TARGET_PREFIX, catalog_path).values())
    return frozenset(n for n in names if n.startswith(ORCHARD_TARGET_PREFIX))


_REGISTRY_TABLES = (
    "ops.orchard_sync_state",
    "ops.orchard_sync_table_status",
    "ops.orchard_catalog_databases",
    "ops.orchard_catalog_history",
)


def fetch_orphan_evidence(cur: Any) -> list[OrphanEvidence]:
    """Run ``SUPERSEDED_SCHEMAS_SQL`` (read-only). Empty if the sync's tables do not exist yet."""
    cur.execute(
        "SELECT " + " AND ".join(f"to_regclass('{t}') IS NOT NULL" for t in _REGISTRY_TABLES)
    )
    if not cur.fetchone()[0]:
        return []
    cur.execute(SUPERSEDED_SCHEMAS_SQL, {"holds_data": list(REPLACEMENT_HOLDS_DATA_STATUSES)})
    return [OrphanEvidence.from_row(row) for row in cur.fetchall()]


def find_orphan_schemas(
    cur: Any,
    *,
    declared: Optional[Iterable[str]] = None,
    now: Optional[datetime] = None,
) -> list[OrphanSchema]:
    """Every orphan ``base_orchard_*`` schema with history, classified. Read-only."""
    declared_names = declared_orchard_schemas() if declared is None else frozenset(declared)
    out = []
    for evidence in fetch_orphan_evidence(cur):
        verdict = classify(evidence, declared=declared_names, now=now)
        if verdict is not None:
            out.append(verdict)
    return out


def orphans_by_schema(orphans: Iterable[OrphanSchema]) -> Mapping[str, OrphanSchema]:
    return {o.schema_name: o for o in orphans}


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def render_drop_sql(orphans: Sequence[OrphanSchema], schemas: Sequence[str]) -> str:
    """Guarded SQL that drops reviewed superseded schemas, for a person to run.

    Refuses (ValueError) unless every requested schema is currently superseded.
    The SQL re-checks at run time that no sync registry names the schema and
    that its replacement still exists, then drops it with CASCADE (it holds only
    its own tables: ``classify`` found no outside dependents), in one transaction.
    """
    by_name = orphans_by_schema(orphans)
    if not schemas:
        raise ValueError("name at least one schema to drop")
    problems = []
    for name in schemas:
        orphan = by_name.get(name)
        if orphan is None:
            problems.append(f"{name}: not an orphan base_orchard_* schema with sync history")
        elif not orphan.superseded:
            problems.append(f"{name}: needs review ({'; '.join(orphan.reasons)})")
    if problems:
        raise ValueError("refusing to render a drop:\n  " + "\n  ".join(problems))

    lines = [
        "-- Drops superseded Orchard copies after review. Generated by",
        "-- scripts/orchard_superseded_schemas.py render-drop-sql; run only with approval.",
        "BEGIN;",
        "SET LOCAL lock_timeout = '5s';",
    ]
    for name in sorted(set(schemas)):
        orphan = by_name[name]
        lit, repl = _quote_literal(name), _quote_literal(orphan.replacement or "")
        lines += [
            "DO $$",
            "BEGIN",
            "  IF EXISTS (SELECT 1 FROM ops.orchard_sync_state WHERE target_schema = " + lit + ")",
            "     OR EXISTS (SELECT 1 FROM ops.orchard_sync_table_status WHERE target_schema = " + lit + ")",
            "     OR EXISTS (SELECT 1 FROM ops.orchard_catalog_databases WHERE target_schema = " + lit + ") THEN",
            f"    RAISE EXCEPTION 'a sync registry names %, refusing to drop it', {lit};",
            "  END IF;",
            f"  IF to_regnamespace({_quote_literal(_quote_ident(orphan.replacement or ''))}) IS NULL THEN",
            f"    RAISE EXCEPTION 'replacement % is missing, refusing to drop %', {repl}, {lit};",
            "  END IF;",
            "END $$;",
            f"DROP SCHEMA {_quote_ident(name)} CASCADE;",
        ]
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"
