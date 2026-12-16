"""Reviewed cross-source joins that a timeline mapping can name as its relation.

A mapping source reads one warehouse table directly, or names an adapter here:
a reviewed SQL ``WITH`` chain whose final CTE has the adapter's name. Adapters
let one program's events come from another program's tables (Ari reviews,
Unified YSWS approvals, Theseus letters) while staying scoped to that program's
rows. The mapping JSON never carries SQL; it can only pick an adapter by name.

Each adapter declares

* ``program``: the only mapping program that may use it;
* ``source``: the ``schema.table`` a mapping source must be keyed by (the
  table the facts come from, shown as ``source_schema``/``source_table``);
* ``requires``: every ``schema.table`` the SQL reads, with every column it
  references and the type families each column may have. ``events_for``
  skips the adapter's events unless the caller can read all of them and each
  column still has the type recorded when the mapping was applied;
* ``outputs``: each output column and the ``schema.table.column`` it passes
  through, so its type is the source column's.

The SQL is the Macondo experiment's ``adapters.sql``, split so each adapter
stands alone (``experiments/one_off_timeline/adapters.sql``).
"""

from __future__ import annotations

from dataclasses import dataclass, field

TEXT = "text"
INTEGER = "integer"
NUMBER = "number"
UUID = "uuid"
TIMESTAMP = "timestamp"
TIMESTAMPTZ = "timestamptz"
DATE = "date"
BOOLEAN = "boolean"
JSONB = "jsonb"

# PostgreSQL base type names (format_type(atttypid, NULL)) in each family.
FAMILIES: dict[str, frozenset[str]] = {
    TEXT: frozenset({"text", "character varying", "character"}),
    INTEGER: frozenset({"smallint", "integer", "bigint"}),
    NUMBER: frozenset({"smallint", "integer", "bigint", "numeric", "real", "double precision"}),
    UUID: frozenset({"uuid"}),
    TIMESTAMP: frozenset({"timestamp without time zone"}),
    TIMESTAMPTZ: frozenset({"timestamp with time zone"}),
    DATE: frozenset({"date"}),
    BOOLEAN: frozenset({"boolean"}),
    JSONB: frozenset({"jsonb"}),
}
KEYLIKE = (TEXT, INTEGER, UUID)


@dataclass(frozen=True)
class Adapter:
    name: str
    program: str
    source: str
    sql: str
    requires: dict[str, dict[str, tuple[str, ...]]]
    outputs: dict[str, str] = field(default_factory=dict)


_SHIPS = """ships AS (
    SELECT id, created_at, user_id, project_id, ari_submission_id, airtable_record_id
    FROM base_orchard_macondo.ships
), unique_ari_links AS (
    SELECT ari_submission_id, min(id) AS ship_id
    FROM ships WHERE ari_submission_id IS NOT NULL
    GROUP BY ari_submission_id HAVING count(*) = 1
), ari_submissions AS (
    SELECT s.id AS ship_id, s.user_id, s.project_id, a.id, a."receivedAt"
    FROM ships s
    JOIN unique_ari_links l ON l.ship_id = s.id
    JOIN base_orchard_ari."Submission" a ON a.id = l.ari_submission_id
)"""

_SHIPS_REQUIRES = {
    "base_orchard_macondo.ships": {
        "id": KEYLIKE, "created_at": (TIMESTAMP, TIMESTAMPTZ), "user_id": KEYLIKE,
        "project_id": KEYLIKE, "ari_submission_id": KEYLIKE, "airtable_record_id": (TEXT,),
    },
    "base_orchard_ari.Submission": {"id": KEYLIKE, "receivedAt": (TIMESTAMP, TIMESTAMPTZ)},
}

ADAPTERS: dict[str, Adapter] = {}


def _register(adapter: Adapter) -> None:
    ADAPTERS[adapter.name] = adapter


_register(Adapter(
    name="macondo_ari_submissions",
    program="macondo",
    source="base_orchard_ari.Submission",
    sql=f"WITH {_SHIPS},\nmacondo_ari_submissions AS (SELECT * FROM ari_submissions)",
    requires=_SHIPS_REQUIRES,
    outputs={
        "id": "base_orchard_ari.Submission.id",
        "receivedAt": "base_orchard_ari.Submission.receivedAt",
        "ship_id": "base_orchard_macondo.ships.id",
        "user_id": "base_orchard_macondo.ships.user_id",
        "project_id": "base_orchard_macondo.ships.project_id",
    },
))

_register(Adapter(
    name="macondo_ari_reviews",
    program="macondo",
    source="base_orchard_ari.Review",
    sql=f"""WITH {_SHIPS},
macondo_ari_reviews AS (
    SELECT r.id, r."createdAt", r.decision, a.user_id, a.project_id, a.ship_id
    FROM ari_submissions a JOIN base_orchard_ari."Review" r ON r."submissionId" = a.id
)""",
    requires={
        **_SHIPS_REQUIRES,
        "base_orchard_ari.Review": {
            "id": KEYLIKE, "submissionId": KEYLIKE, "decision": (TEXT,),
            "createdAt": (TIMESTAMP, TIMESTAMPTZ),
        },
    },
    outputs={
        "id": "base_orchard_ari.Review.id",
        "createdAt": "base_orchard_ari.Review.createdAt",
        "decision": "base_orchard_ari.Review.decision",
        "ship_id": "base_orchard_macondo.ships.id",
        "user_id": "base_orchard_macondo.ships.user_id",
        "project_id": "base_orchard_macondo.ships.project_id",
    },
))

_register(Adapter(
    name="macondo_ari_reviews_with_reviewer",
    program="macondo",
    source="base_orchard_ari.Review",
    sql=f"""WITH {_SHIPS},
ari_reviewers AS (
    SELECT id, (array_agg(email))[1] AS email
    FROM base_orchard_ari."User"
    WHERE id IS NOT NULL
    GROUP BY id HAVING count(*) = 1
),
macondo_ari_reviews_with_reviewer AS (
    SELECT r.id, r."createdAt", r.decision, r."reviewerId" AS reviewer_id,
           u.email AS reviewer_email, a.user_id, a.project_id, a.ship_id
    FROM ari_submissions a
    JOIN base_orchard_ari."Review" r ON r."submissionId" = a.id
    LEFT JOIN ari_reviewers u ON u.id = r."reviewerId"
)""",
    requires={
        **_SHIPS_REQUIRES,
        "base_orchard_ari.Review": {
            "id": KEYLIKE, "submissionId": KEYLIKE, "reviewerId": KEYLIKE, "decision": (TEXT,),
            "createdAt": (TIMESTAMP, TIMESTAMPTZ),
        },
        "base_orchard_ari.User": {"id": KEYLIKE, "email": (TEXT,)},
    },
    outputs={
        "id": "base_orchard_ari.Review.id",
        "createdAt": "base_orchard_ari.Review.createdAt",
        "decision": "base_orchard_ari.Review.decision",
        "reviewer_id": "base_orchard_ari.Review.reviewerId",
        "reviewer_email": "base_orchard_ari.User.email",
        "ship_id": "base_orchard_macondo.ships.id",
        "user_id": "base_orchard_macondo.ships.user_id",
        "project_id": "base_orchard_macondo.ships.project_id",
    },
))

_register(Adapter(
    name="macondo_ysws_approvals",
    program="macondo",
    source="base_airtable_unified_ysws_projects_db.approved_projects",
    sql="""WITH ships AS (
    SELECT id, user_id, project_id, airtable_record_id FROM base_orchard_macondo.ships
), author_links AS (
    -- The submitter and contributor records can point to the same Airtable row.
    SELECT id AS ship_id, user_id, airtable_record_id FROM ships
    UNION
    SELECT ship_id, user_id, airtable_record_id FROM base_orchard_macondo.ship_contributors
), approval_links AS (
    SELECT DISTINCT p.record_id, p.approved_at, l.user_id, s.project_id, s.id AS ship_id
    FROM author_links l
    JOIN ships s ON s.id = l.ship_id
    JOIN base_airtable_ysws_macondo.ysws_project_submission t ON t.record_id = l.airtable_record_id
    JOIN base_airtable_unified_ysws_projects_db.approved_projects p
      ON p.record_id = t.automation_ysws_record_id
), macondo_ysws_approvals AS (
    SELECT * FROM approval_links
    WHERE record_id IN (
        SELECT record_id FROM approval_links GROUP BY record_id HAVING count(*) = 1
    )
)""",
    requires={
        "base_orchard_macondo.ships": {
            "id": KEYLIKE, "user_id": KEYLIKE, "project_id": KEYLIKE, "airtable_record_id": (TEXT,),
        },
        "base_orchard_macondo.ship_contributors": {
            "ship_id": KEYLIKE, "user_id": KEYLIKE, "airtable_record_id": (TEXT,),
        },
        "base_airtable_ysws_macondo.ysws_project_submission": {
            "record_id": (TEXT,), "automation_ysws_record_id": (TEXT,),
        },
        "base_airtable_unified_ysws_projects_db.approved_projects": {
            "record_id": (TEXT,), "approved_at": (DATE, TEXT, TIMESTAMP, TIMESTAMPTZ),
        },
    },
    outputs={
        "record_id": "base_airtable_unified_ysws_projects_db.approved_projects.record_id",
        "approved_at": "base_airtable_unified_ysws_projects_db.approved_projects.approved_at",
        "user_id": "base_orchard_macondo.ships.user_id",
        "project_id": "base_orchard_macondo.ships.project_id",
        "ship_id": "base_orchard_macondo.ships.id",
    },
))

_register(Adapter(
    name="macondo_order_letters",
    program="macondo",
    source="base_orchard_theseus.letters",
    sql="""WITH macondo_order_letters AS (
    SELECT l.id, l.printed_at, l.mailed_at, l.received_at, o.user_id, o.id AS order_id
    FROM base_orchard_theseus.letters l
    JOIN base_orchard_macondo.shop_orders o ON o.id::text = split_part(l.idempotency_key, '-', 3)
    WHERE l.idempotency_key ~ '^macondo-order-[0-9]+(-v[0-9]+)?$'
)""",
    requires={
        "base_orchard_theseus.letters": {
            "id": KEYLIKE, "idempotency_key": (TEXT,), "printed_at": (TIMESTAMP, TIMESTAMPTZ),
            "mailed_at": (TIMESTAMP, TIMESTAMPTZ), "received_at": (TIMESTAMP, TIMESTAMPTZ),
        },
        "base_orchard_macondo.shop_orders": {"id": KEYLIKE, "user_id": KEYLIKE},
    },
    outputs={
        "id": "base_orchard_theseus.letters.id",
        "printed_at": "base_orchard_theseus.letters.printed_at",
        "mailed_at": "base_orchard_theseus.letters.mailed_at",
        "received_at": "base_orchard_theseus.letters.received_at",
        "user_id": "base_orchard_macondo.shop_orders.user_id",
        "order_id": "base_orchard_macondo.shop_orders.id",
    },
))

# The experiment's adapter names (compile.py ADAPTERS) and the names here.
LEGACY_ADAPTER_NAMES = {
    "ari_submissions": "macondo_ari_submissions",
    "ari_reviews": "macondo_ari_reviews",
    "ysws_approvals": "macondo_ysws_approvals",
    "order_letters": "macondo_order_letters",
}
