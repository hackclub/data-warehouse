"""Superseded copies of Orchard databases, for the catalog tools (copy).

A ``base_orchard_*`` schema that no Orchard sync registry names, but that the
sync's catalog history ties to a database now syncing into another schema, is an
orphan: a frozen copy left behind when the database moved. ``classify`` calls it
superseded when the replacement holds all of it and is current, and needs review
otherwise. list_schemas and search_catalog leave superseded schemas out unless
asked; the other tools warn when one is named.

This is a copy of the shared part of orpheus_engine/defs/orchard_sync/superseded.py
(the Docker image is built from warehouse-mcp/ alone); the module docstring there
explains every check. orpheus_engine_tests/test_orchard_superseded.py fails when
the copies drift: change both together.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Optional, Sequence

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
