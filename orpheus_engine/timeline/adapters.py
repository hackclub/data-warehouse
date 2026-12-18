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
  through, so its type is the source column's;
* optionally ``plain_sql`` and ``plain_requires``: the same rows and columns
  from fewer tables, with the actor columns that need the other tables NULL.
  A reader who may read ``plain_requires`` but not every table in
  ``requires`` gets these rows (actor and email NULL) instead of none, so an
  actor lookup never hides an event.

The Ari, YSWS and letter adapters' SQL is the Macondo experiment's
``adapters.sql``, split so each adapter stands alone
(``experiments/one_off_timeline/adapters.sql``); the actor adapters after them
(``macondo_project_grants``, ``terra_review_decisions``,
``phantom_submission_transitions``, ``ysws_spotchecks``,
``ysws_project_fines``) are new here.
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
class AdapterVariant:
    """An intermediate fallback between ``sql`` and ``plain_sql`` using fewer tables."""

    sql: str
    requires: dict[str, dict[str, tuple[str, ...]]]


@dataclass(frozen=True)
class Adapter:
    name: str
    program: str
    source: str
    sql: str
    requires: dict[str, dict[str, tuple[str, ...]]]
    outputs: dict[str, str] = field(default_factory=dict)
    plain_sql: str | None = None
    plain_requires: dict[str, dict[str, tuple[str, ...]]] | None = None
    variants: tuple[AdapterVariant, ...] = ()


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
    if (adapter.plain_sql is None) != (adapter.plain_requires is None):
        raise ValueError(f"{adapter.name}: plain_sql and plain_requires go together")
    if adapter.variants and adapter.plain_sql is None:
        raise ValueError(f"{adapter.name}: variants require plain_sql and plain_requires")
    for relation, cols in (adapter.plain_requires or {}).items():
        # The plain query reads a subset of what the full one reads, so the
        # fingerprints recorded for the full one type its columns.
        if not set(cols) <= set(adapter.requires.get(relation, {})):
            raise ValueError(f"{adapter.name}: plain_requires reads {relation} beyond requires")
    for variant in adapter.variants:
        for relation, cols in variant.requires.items():
            if not set(cols) <= set(adapter.requires.get(relation, {})):
                raise ValueError(f"{adapter.name}: variant reads {relation} beyond requires")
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

_GRANT_COLUMNS = ("id", "created_at", "sent_at", "sent_by_user_id", "cancelled_at",
                  "cancelled_by_user_id", "user_id", "project_id", "ship_id")
_GRANTS_REQUIRES = {
    "base_orchard_macondo.project_grants": {
        "id": KEYLIKE, "created_at": (TIMESTAMP, TIMESTAMPTZ), "sent_at": (TIMESTAMP, TIMESTAMPTZ),
        "sent_by_user_id": KEYLIKE, "cancelled_at": (TIMESTAMP, TIMESTAMPTZ),
        "cancelled_by_user_id": KEYLIKE, "user_id": KEYLIKE, "project_id": KEYLIKE, "ship_id": KEYLIKE,
    },
}

# grant_created's actor is the actor Macondo's audit log records for the action
# that created the grant: enqueue_project_grant (written when a ship approval
# queues it; server/lib/finalize-ship-approval.ts) or reissue_project_grant (an
# admin's reissue; server/api/internal/grants/[id]/reissue.post.ts). Only a
# grant with exactly one such row gets an actor. audit_logs.actor_id is NOT
# NULL, so when Ari's reviewer maps to no Macondo user, ari-inbound.ts records
# the ship's owner instead: an actor equal to the grant's recipient or the
# ship's owner is that fallback, not who acted, and stays NULL.
_register(Adapter(
    name="macondo_project_grants",
    program="macondo",
    source="base_orchard_macondo.project_grants",
    sql=f"""WITH grant_creators AS (
    SELECT l.entity_id, (array_agg(l.actor_id))[1] AS actor_id
    FROM base_orchard_macondo.audit_logs l
    WHERE l.entity_type = 'project_grant'
      AND l.action IN ('enqueue_project_grant', 'reissue_project_grant')
    GROUP BY l.entity_id HAVING count(*) = 1
), macondo_project_grants AS (
    SELECT {", ".join("g." + c for c in _GRANT_COLUMNS)},
           CASE WHEN c.actor_id IS NOT NULL
                 AND c.actor_id::text IS DISTINCT FROM g.user_id::text
                 AND c.actor_id::text IS DISTINCT FROM s.user_id::text
                THEN c.actor_id END AS created_by_user_id
    FROM base_orchard_macondo.project_grants g
    LEFT JOIN grant_creators c ON c.entity_id::text = g.id::text
    LEFT JOIN (
        SELECT id, (array_agg(user_id))[1] AS user_id
        FROM base_orchard_macondo.ships GROUP BY id HAVING count(*) = 1
    ) s ON s.id = g.ship_id
)""",
    requires={
        **_GRANTS_REQUIRES,
        "base_orchard_macondo.audit_logs": {
            # text, as the plain query's NULL::text stands in for it
            "entity_type": (TEXT,), "entity_id": KEYLIKE, "action": (TEXT,), "actor_id": (TEXT,),
        },
        "base_orchard_macondo.ships": {"id": KEYLIKE, "user_id": KEYLIKE},
    },
    outputs={
        **{c: f"base_orchard_macondo.project_grants.{c}" for c in _GRANT_COLUMNS},
        "created_by_user_id": "base_orchard_macondo.audit_logs.actor_id",
    },
    plain_sql=f"""WITH macondo_project_grants AS (
    SELECT {", ".join("g." + c for c in _GRANT_COLUMNS)}, NULL::text AS created_by_user_id
    FROM base_orchard_macondo.project_grants g
)""",
    plain_requires=_GRANTS_REQUIRES,
))

_DECISIONS_REQUIRES = {
    "base_orchard_terra.review_decisions": {
        "id": KEYLIKE, "shipment_id": KEYLIKE, "reviewer_id": KEYLIKE, "decision": (TEXT,),
        "created_at": (TIMESTAMP, TIMESTAMPTZ),
    },
}

_TERRA_SHIPMENTS_REQUIRES = {
    "base_orchard_terra.review_decisions": {
        **_DECISIONS_REQUIRES["base_orchard_terra.review_decisions"],
        "queue": (TEXT,), "source": (TEXT,),
    },
    "base_orchard_terra.ysws_shipments": {"id": KEYLIKE, "user_id": KEYLIKE},
}

_TERRA_USERS_REQUIRES = {
    "base_orchard_terra.users": {"id": KEYLIKE, "email": (TEXT,)},
}

_TELESCREEN_REQUIRES = {
    "base_orchard_terra.review_decisions": {
        **_DECISIONS_REQUIRES["base_orchard_terra.review_decisions"],
        "source": (TEXT,), "trust_score": (INTEGER,), "external_reviewer": (TEXT,),
    },
    "base_orchard_telescreen_db1.ysws_events": {"id": KEYLIKE, "slug": (TEXT,)},
    "base_orchard_telescreen_db1.ysws_projects": {
        "id": KEYLIKE, "event_id": KEYLIKE, "external_id": (TEXT,),
        "reviewed_by": (TEXT,), "reviewed_at": (TIMESTAMP, TIMESTAMPTZ),
        "outcome_by": (TEXT,), "outcome_at": (TIMESTAMP, TIMESTAMPTZ),
    },
    "base_orchard_telescreen_db1.ysws_webhook_deliveries": {
        "event_id": KEYLIKE, "project_id": KEYLIKE, "kind": (TEXT,),
        "status": (TEXT,), "payload": (JSONB,),
    },
}

_TERRA_SHIPMENTS_CTE = """terra_shipments AS (
    SELECT id, (array_agg(user_id))[1] AS user_id
    FROM base_orchard_terra.ysws_shipments
    GROUP BY id HAVING count(*) = 1
)"""

_TERRA_USERS_CTE = """terra_users AS (
    SELECT id, NULLIF(lower(btrim((array_agg(email))[1]::text)), '') AS email
    FROM base_orchard_terra.users
    WHERE id IS NOT NULL
    GROUP BY id HAVING count(*) = 1
)"""

_TERRA_RESUBMIT_ACTOR = """coalesce(d.reviewer_id,
    CASE WHEN d.queue = 'system' AND d.decision = 'resubmit'
              AND coalesce(d.source, 'terra') = 'terra'
         THEN s.user_id END)"""

_TELESCREEN_ACTORS_CTE = """telescreen_outcomes AS MATERIALIZED (
    SELECT split_part(p.external_id, ':', 1) AS shipment_id,
           w.payload->'outcome'->>'status' AS status,
           NULLIF(lower(btrim(w.payload->'outcome'->>'reviewerName')), '') AS reviewer_name,
           w.payload->'outcome'->>'trustScore' AS trust_score,
           (w.payload->'outcome'->>'reviewedAt')::timestamptz AS reviewed_at,
           CASE
               WHEN p.reviewed_at IS NOT NULL AND p.outcome_at IS NOT NULL
                AND abs(extract(epoch FROM ((w.payload->'outcome'->>'reviewedAt')::timestamptz - p.reviewed_at))) < 0.01
                AND abs(extract(epoch FROM ((w.payload->'outcome'->>'reviewedAt')::timestamptz - p.outcome_at))) < 0.01
                AND NULLIF(lower(btrim(p.reviewed_by)), '') IS NOT NULL
                AND NULLIF(lower(btrim(p.outcome_by)), '') IS NOT NULL
                AND lower(btrim(p.reviewed_by)) <> lower(btrim(p.outcome_by))
               THEN NULL
               WHEN p.outcome_at IS NOT NULL
                AND abs(extract(epoch FROM ((w.payload->'outcome'->>'reviewedAt')::timestamptz - p.outcome_at))) < 0.01
                AND strpos(lower(btrim(p.outcome_by)), '@') > 0
               THEN lower(btrim(p.outcome_by))
               WHEN p.reviewed_at IS NOT NULL
                AND abs(extract(epoch FROM ((w.payload->'outcome'->>'reviewedAt')::timestamptz - p.reviewed_at))) < 0.01
                AND strpos(lower(btrim(p.reviewed_by)), '@') > 0
               THEN lower(btrim(p.reviewed_by))
           END AS email
    FROM base_orchard_telescreen_db1.ysws_events e
    JOIN base_orchard_telescreen_db1.ysws_projects p ON p.event_id = e.id
    JOIN base_orchard_telescreen_db1.ysws_webhook_deliveries w
      ON w.event_id = e.id AND w.project_id = p.id
    WHERE e.slug = 'terra'
      AND p.external_id IS NOT NULL
      AND w.kind = 'outcome.set'
      AND w.status = 'delivered'
      AND pg_input_is_valid(w.payload->'outcome'->>'reviewedAt', 'timestamptz')
), telescreen_actors AS (
    SELECT d.id AS decision_id, min(o.email) AS email
    FROM base_orchard_terra.review_decisions d
    JOIN telescreen_outcomes o ON o.shipment_id = d.shipment_id::text
    WHERE d.reviewer_id IS NULL
      AND d.source = 'telescreen'
      AND o.email IS NOT NULL
      AND (o.reviewed_at AT TIME ZONE 'UTC')
          BETWEEN d.created_at - interval '120 seconds' AND d.created_at + interval '2 seconds'
      AND (
          (d.decision = 'fraud_pass' AND o.status = 'approved')
          OR (d.decision = 'fraud_fail' AND o.status = 'rejected')
      )
      AND d.trust_score::text IS NOT DISTINCT FROM o.trust_score
      AND (
          NULLIF(lower(btrim(d.external_reviewer)), '') IS NULL
          OR o.reviewer_name = lower(btrim(d.external_reviewer))
      )
    GROUP BY d.id
    HAVING count(DISTINCT o.email) = 1
)"""

# A review decision's actor is its reviewer. Terra writes a reviewer-less
# 'system' 'resubmit' decision only in reshipShipment
# (packages/api/src/routes/ysws-projects.ts), which first checks that the
# shipment belongs to the signed-in caller: that row's actor is the shipment's
# maker. For reviewer-less Telescreen decisions (source = 'telescreen'), we
# match the Terra shipment's Telescreen project round (external_id prefix
# '<shipment_id>:', covering both current robert_project_id and historical
# rounds) and its delivered 'outcome.set' webhook on outcome status, trust
# score, reviewer name (when recorded) and reviewedAt matching the project's
# outcome_at or reviewed_at (guarding against later overwrites and later
# reviews). Every other reviewer-less decision (changes_expired, send_admin,
# hackatime_ban, ...) is automated or unlogged and keeps a NULL actor.
_register(Adapter(
    name="terra_review_decisions",
    program="terra",
    source="base_orchard_terra.review_decisions",
    sql=f"""WITH {_TERRA_SHIPMENTS_CTE},
{_TERRA_USERS_CTE},
{_TELESCREEN_ACTORS_CTE},
terra_review_decisions AS (
    SELECT d.id, d.created_at, d.decision, d.shipment_id, d.reviewer_id,
           {_TERRA_RESUBMIT_ACTOR} AS actor_id,
           coalesce(u.email, ts.email) AS actor_email
    FROM base_orchard_terra.review_decisions d
    LEFT JOIN terra_shipments s ON s.id = d.shipment_id
    LEFT JOIN terra_users u ON u.id = {_TERRA_RESUBMIT_ACTOR}
    LEFT JOIN telescreen_actors ts ON ts.decision_id = d.id
)""",
    requires={
        "base_orchard_terra.review_decisions": {
            **_TERRA_SHIPMENTS_REQUIRES["base_orchard_terra.review_decisions"],
            "trust_score": (INTEGER,), "external_reviewer": (TEXT,),
        },
        "base_orchard_terra.ysws_shipments": _TERRA_SHIPMENTS_REQUIRES["base_orchard_terra.ysws_shipments"],
        **_TERRA_USERS_REQUIRES,
        **{k: v for k, v in _TELESCREEN_REQUIRES.items() if k != "base_orchard_terra.review_decisions"},
    },
    outputs={
        "id": "base_orchard_terra.review_decisions.id",
        "created_at": "base_orchard_terra.review_decisions.created_at",
        "decision": "base_orchard_terra.review_decisions.decision",
        "shipment_id": "base_orchard_terra.review_decisions.shipment_id",
        "reviewer_id": "base_orchard_terra.review_decisions.reviewer_id",
        "actor_id": "base_orchard_terra.review_decisions.reviewer_id",
        "actor_email": "base_orchard_terra.users.email",
    },
    variants=(
        # Reader with Terra (shipments + users) but not Telescreen.
        AdapterVariant(
            sql=f"""WITH {_TERRA_SHIPMENTS_CTE},
{_TERRA_USERS_CTE},
terra_review_decisions AS (
    SELECT d.id, d.created_at, d.decision, d.shipment_id, d.reviewer_id,
           {_TERRA_RESUBMIT_ACTOR} AS actor_id,
           u.email AS actor_email
    FROM base_orchard_terra.review_decisions d
    LEFT JOIN terra_shipments s ON s.id = d.shipment_id
    LEFT JOIN terra_users u ON u.id = {_TERRA_RESUBMIT_ACTOR}
)""",
            requires={**_TERRA_SHIPMENTS_REQUIRES, **_TERRA_USERS_REQUIRES},
        ),
        # Reader with Terra decisions + users, without shipments or Telescreen.
        AdapterVariant(
            sql=f"""WITH {_TERRA_USERS_CTE},
terra_review_decisions AS (
    SELECT d.id, d.created_at, d.decision, d.shipment_id, d.reviewer_id,
           d.reviewer_id AS actor_id,
           u.email AS actor_email
    FROM base_orchard_terra.review_decisions d
    LEFT JOIN terra_users u ON u.id = d.reviewer_id
)""",
            requires={**_DECISIONS_REQUIRES, **_TERRA_USERS_REQUIRES},
        ),
        # Reader with Terra decisions + shipments, without users or Telescreen.
        AdapterVariant(
            sql=f"""WITH {_TERRA_SHIPMENTS_CTE},
terra_review_decisions AS (
    SELECT d.id, d.created_at, d.decision, d.shipment_id, d.reviewer_id,
           {_TERRA_RESUBMIT_ACTOR} AS actor_id,
           NULL::text AS actor_email
    FROM base_orchard_terra.review_decisions d
    LEFT JOIN terra_shipments s ON s.id = d.shipment_id
)""",
            requires=_TERRA_SHIPMENTS_REQUIRES,
        ),
        # Reader with Terra decisions + Telescreen, without Terra shipments or users.
        AdapterVariant(
            sql=f"""WITH {_TELESCREEN_ACTORS_CTE},
terra_review_decisions AS (
    SELECT d.id, d.created_at, d.decision, d.shipment_id, d.reviewer_id,
           d.reviewer_id AS actor_id,
           ts.email AS actor_email
    FROM base_orchard_terra.review_decisions d
    LEFT JOIN telescreen_actors ts ON ts.decision_id = d.id
)""",
            requires=_TELESCREEN_REQUIRES,
        ),
    ),
    plain_sql="""WITH terra_review_decisions AS (
    SELECT d.id, d.created_at, d.decision, d.shipment_id, d.reviewer_id,
           d.reviewer_id AS actor_id, NULL::text AS actor_email
    FROM base_orchard_terra.review_decisions d
)""",
    plain_requires=_DECISIONS_REQUIRES,
))

_PHANTOM_TRANSITIONS_REQUIRES = {
    "base_orchard_phantom.submission_transitions": {
        "id": KEYLIKE, "submission_id": KEYLIKE, "to_state": (TEXT,),
        "actor_id": KEYLIKE, "created_at": (TIMESTAMP, TIMESTAMPTZ),
    },
}

# A Phantom submission transition's actor is its actor_id (a Phantom user).
# When an Ari review webhook arrived for a reviewer without a Phantom account,
# actor_id is NULL and metadata.ari carries the deliveryId, submission id and
# reviewerSlackId. Resolve ari_reviewer_email only when actor_id is NULL,
# automatic is explicitly 'false', anonymous is absent (legacy pre-flag rows)
# or 'false', a unique DELIVERED OutboundDelivery matches deliveryId,
# submissionId and to_state's event, a unique Ari Review matches submissionId
# and decision, and its Ari User's slackId agrees with reviewerSlackId.
# Automatic transitions, anonymous reviews and erased Phantom users stay NULL.
_register(Adapter(
    name="phantom_submission_transitions",
    program="phantom",
    source="base_orchard_phantom.submission_transitions",
    sql="""WITH ari_deliveries AS (
    SELECT d.id,
           (array_agg(d."submissionId"))[1] AS submission_id,
           (array_agg(d.event))[1] AS event,
           (array_agg(d.status))[1] AS status
    FROM base_orchard_ari."OutboundDelivery" d
    WHERE d.id IS NOT NULL
    GROUP BY d.id
    HAVING count(*) = 1
), ari_reviews AS (
    SELECT r."submissionId" AS submission_id,
           r.decision::text AS decision,
           (array_agg(r."reviewerId"))[1] AS reviewer_id
    FROM base_orchard_ari."Review" r
    WHERE r."submissionId" IS NOT NULL
      AND r.decision::text IN ('approved', 'changes', 'rejected')
    GROUP BY r."submissionId", r.decision::text
    HAVING count(*) = 1
), ari_reviewers AS (
    SELECT u.id,
           (array_agg(u.email))[1] AS email,
           (array_agg(u."slackId"))[1] AS slack_id
    FROM base_orchard_ari."User" u
    WHERE u.id IS NOT NULL
    GROUP BY u.id
    HAVING count(*) = 1
), phantom_submission_transitions AS (
    SELECT t.id, t.submission_id, t.to_state, t.actor_id, t.created_at,
           CASE WHEN t.actor_id IS NULL
                 AND t.metadata->'ari'->>'automatic' = 'false'
                 AND (t.metadata->'ari'->>'anonymous' IS NULL
                      OR t.metadata->'ari'->>'anonymous' = 'false')
                 AND NULLIF(t.metadata->'ari'->>'id', '') IS NOT NULL
                 AND NULLIF(t.metadata->'ari'->>'deliveryId', '') IS NOT NULL
                 AND NULLIF(t.metadata->'ari'->>'reviewerSlackId', '') IS NOT NULL
                 AND d.id IS NOT NULL
                 AND d.status = 'DELIVERED'
                 AND d.submission_id = t.metadata->'ari'->>'id'
                 AND d.event = CASE t.to_state
                         WHEN 'approved' THEN 'review.approved'
                         WHEN 'changes_requested' THEN 'review.changes'
                         WHEN 'rejected' THEN 'review.rejected'
                     END
                 AND rv.reviewer_id IS NOT NULL
                 AND u.slack_id = t.metadata->'ari'->>'reviewerSlackId'
                THEN u.email END AS ari_reviewer_email
    FROM base_orchard_phantom.submission_transitions t
    LEFT JOIN ari_deliveries d ON d.id = t.metadata->'ari'->>'deliveryId'
    LEFT JOIN ari_reviews rv
      ON rv.submission_id = d.submission_id
     AND rv.decision = CASE t.to_state
             WHEN 'changes_requested' THEN 'changes'
             ELSE t.to_state
         END
    LEFT JOIN ari_reviewers u ON u.id = rv.reviewer_id
)""",
    requires={
        "base_orchard_phantom.submission_transitions": {
            **_PHANTOM_TRANSITIONS_REQUIRES["base_orchard_phantom.submission_transitions"],
            "metadata": (JSONB,),
        },
        "base_orchard_ari.OutboundDelivery": {
            "id": KEYLIKE, "submissionId": KEYLIKE, "event": (TEXT,), "status": (TEXT,),
        },
        "base_orchard_ari.Review": {
            "submissionId": KEYLIKE, "decision": (TEXT,), "reviewerId": KEYLIKE,
        },
        "base_orchard_ari.User": {
            "id": KEYLIKE, "email": (TEXT,), "slackId": (TEXT,),
        },
    },
    outputs={
        "id": "base_orchard_phantom.submission_transitions.id",
        "submission_id": "base_orchard_phantom.submission_transitions.submission_id",
        "to_state": "base_orchard_phantom.submission_transitions.to_state",
        "actor_id": "base_orchard_phantom.submission_transitions.actor_id",
        "created_at": "base_orchard_phantom.submission_transitions.created_at",
        "ari_reviewer_email": "base_orchard_ari.User.email",
    },
    plain_sql="""WITH phantom_submission_transitions AS (
    SELECT t.id, t.submission_id, t.to_state, t.actor_id, t.created_at,
           NULL::text AS ari_reviewer_email
    FROM base_orchard_phantom.submission_transitions t
)""",
    plain_requires=_PHANTOM_TRANSITIONS_REQUIRES,
))

# Drydock verdict provenance shared by the YSWS spotcheck and fine adapters.
#
# Drydock records each Airtable write as an immutable completed AirtableIntent
# inside an AirtableIntentGroup keyed by projectId (orderingKey). The
# authenticated reviewer email is written to AuditResult.reviewedByEmail, which
# is mutable and overwritten on any later verdict for the same project
# (including same-verdict re-clicks swallowed by ProcessedEvent deduplication).
# To verify event-time identity without guessing, we require:
#   1. The intent group is the project's latest completed spotchecks/fines
#      intent group;
#   2. Every AuditResult row for that project agrees on reviewedByEmail,
#      thirdReviewStatus and eliminated, and matches the intent's event-time
#      status_third_review (fldx0XjQx9ayd48ZY);
#   3. reviewedByEmail belongs to an unambiguous Employee row whose name
#      matches the intent's event-time second_review_by (fldc3OkgnpXOgkQjt)
#      exactly (case-insensitive, trimmed).
# Anything overwritten, ambiguous, or missing stays NULL.
_DRYDOCK_VERDICT_CTES = """unambiguous_employees AS MATERIALIZED (
    SELECT email, name
    FROM (
        SELECT lower(btrim(email)) AS email,
               lower(btrim(name)) AS name,
               count(*) OVER (PARTITION BY lower(btrim(email))) AS email_cnt,
               count(*) OVER (PARTITION BY lower(btrim(name))) AS name_cnt
        FROM base_orchard_drydock."Employee"
        WHERE email IS NOT NULL AND strpos(btrim(email), '@') > 1
          AND name IS NOT NULL AND btrim(name) <> ''
    ) e
    WHERE e.email_cnt = 1 AND e.name_cnt = 1
), unique_audits AS MATERIALIZED (
    SELECT "projectId" AS project_id,
           min(lower(btrim("reviewedByEmail"))) AS reviewed_by_email,
           min("thirdReviewStatus") AS third_review_status,
           bool_and(eliminated) AS eliminated
    FROM base_orchard_drydock."AuditResult"
    WHERE "projectId" IS NOT NULL
    GROUP BY "projectId"
    HAVING count(*) = count(NULLIF(btrim("reviewedByEmail"), ''))
       AND bool_and(strpos(btrim("reviewedByEmail"), '@') > 1)
       AND min(lower(btrim("reviewedByEmail"))) = max(lower(btrim("reviewedByEmail")))
       AND count(*) = count("thirdReviewStatus")
       AND min("thirdReviewStatus") = max("thirdReviewStatus")
       AND count(*) = count(eliminated)
       AND bool_and(eliminated) = bool_or(eliminated)
), project_latest_group AS MATERIALIZED (
    SELECT DISTINCT ON (g."orderingKey")
           g."orderingKey" AS project_id,
           g.id AS latest_group_id
    FROM base_orchard_drydock."AirtableIntentGroup" g
    JOIN (
        SELECT DISTINCT "groupId"
        FROM base_orchard_drydock."AirtableIntent"
        WHERE "table" IN ('spotchecks', 'fines') AND status = 'completed'
    ) vg ON vg."groupId" = g.id
    WHERE g."orderingKey" IS NOT NULL
    ORDER BY g."orderingKey", g."createdAt" DESC, g.id DESC
)"""

_DRYDOCK_VERDICT_REQUIRES = {
    "base_orchard_drydock.AirtableIntentGroup": {
        "id": KEYLIKE, "orderingKey": (TEXT,), "createdAt": (TIMESTAMP, TIMESTAMPTZ),
    },
    "base_orchard_drydock.AuditResult": {
        "projectId": (TEXT,), "reviewedByEmail": (TEXT,),
        "thirdReviewStatus": (TEXT,), "eliminated": (BOOLEAN,),
    },
    "base_orchard_drydock.Employee": {"email": (TEXT,), "name": (TEXT,)},
}

_YSWS_SPOTCHECKS_PLAIN_REQUIRES = {
    "base_airtable_unified_ysws_projects_db.ysws_spotchecks": {
        "record_id": (TEXT,),
        "first_review_at": (TIMESTAMP, TIMESTAMPTZ),
        "second_review_at": (TIMESTAMP, TIMESTAMPTZ),
    },
}

# spotcheck_first_review rows are bot-generated or auto-created placeholders
# (ensureSpotcheck) and carry no actor email. spotcheck_second_review resolves
# only when a unique completed Drydock spotchecks intent matches record_id,
# second_review_by and exact second_review_at, and passes the event-time
# AuditResult + Employee verification above.
_register(Adapter(
    name="ysws_spotchecks",
    program="ysws",
    source="base_airtable_unified_ysws_projects_db.ysws_spotchecks",
    sql=f"""WITH {_DRYDOCK_VERDICT_CTES},
spotcheck_review_intents AS MATERIALIZED (
    SELECT g.project_id,
           i."recordId" AS spotcheck_id,
           i.fields->>'fldc3OkgnpXOgkQjt' AS reviewer_name,
           CASE WHEN pg_input_is_valid(i.fields->>'fldPbKjZb6iu9fCl4', 'timestamptz')
                THEN (i.fields->>'fldPbKjZb6iu9fCl4')::timestamptz END AS review_at,
           i.fields->>'fldx0XjQx9ayd48ZY' AS status_third
    FROM base_orchard_drydock."AirtableIntent" i
    JOIN project_latest_group g ON g.latest_group_id = i."groupId"
    WHERE i."table" = 'spotchecks' AND i.status = 'completed'
      AND i."recordId" IS NOT NULL
      AND i.fields ? 'fldPbKjZb6iu9fCl4'
      AND pg_input_is_valid(i.fields->>'fldPbKjZb6iu9fCl4', 'timestamptz')
      AND NULLIF(btrim(i.fields->>'fldc3OkgnpXOgkQjt'), '') IS NOT NULL
), verified_spotchecks AS MATERIALIZED (
    SELECT i.spotcheck_id,
           min(i.reviewer_name) AS reviewer_name,
           min(i.review_at) AS review_at,
           (array_agg(e.email))[1] AS verified_email
    FROM spotcheck_review_intents i
    JOIN unique_audits a ON a.project_id = i.project_id
    JOIN unambiguous_employees e
      ON e.email = a.reviewed_by_email
     AND e.name = lower(btrim(i.reviewer_name))
    WHERE a.third_review_status = i.status_third
      AND a.eliminated = (i.status_third IS DISTINCT FROM 'Passed')
    GROUP BY i.spotcheck_id
    HAVING count(*) = 1
), ysws_spotchecks AS (
    SELECT sc.record_id, sc.first_review_at, sc.second_review_at,
           m.verified_email AS second_review_email
    FROM base_airtable_unified_ysws_projects_db.ysws_spotchecks sc
    LEFT JOIN verified_spotchecks m
      ON m.spotcheck_id = sc.record_id
     AND m.reviewer_name = sc.second_review_by
     AND m.review_at = sc.second_review_at
)""",
    requires={
        "base_airtable_unified_ysws_projects_db.ysws_spotchecks": {
            **_YSWS_SPOTCHECKS_PLAIN_REQUIRES["base_airtable_unified_ysws_projects_db.ysws_spotchecks"],
            "second_review_by": (TEXT,),
        },
        "base_orchard_drydock.AirtableIntent": {
            "groupId": KEYLIKE, "table": (TEXT,), "status": (TEXT,),
            "recordId": (TEXT,), "fields": (JSONB,),
        },
        **_DRYDOCK_VERDICT_REQUIRES,
    },
    outputs={
        "record_id": "base_airtable_unified_ysws_projects_db.ysws_spotchecks.record_id",
        "first_review_at": "base_airtable_unified_ysws_projects_db.ysws_spotchecks.first_review_at",
        "second_review_at": "base_airtable_unified_ysws_projects_db.ysws_spotchecks.second_review_at",
        "second_review_email": "base_orchard_drydock.Employee.email",
    },
    plain_sql="""WITH ysws_spotchecks AS (
    SELECT sc.record_id, sc.first_review_at, sc.second_review_at,
           NULL::text AS second_review_email
    FROM base_airtable_unified_ysws_projects_db.ysws_spotchecks sc
)""",
    plain_requires=_YSWS_SPOTCHECKS_PLAIN_REQUIRES,
))

_YSWS_PROJECT_FINES_PLAIN_REQUIRES = {
    "base_airtable_unified_ysws_projects_db.project_fines": {
        "record_id": (TEXT,),
        "created": (TIMESTAMP, TIMESTAMPTZ),
    },
}

# project_fine_created resolves via the completed Drydock fines intent
# (resolvedId = record_id) and its sibling spotchecks intent in the same intent
# group (recordId = the sole element of ysws_spotchecks), verified against the
# latest verdict's AuditResult and unambiguous Employee row.
_register(Adapter(
    name="ysws_project_fines",
    program="ysws",
    source="base_airtable_unified_ysws_projects_db.project_fines",
    sql=f"""WITH {_DRYDOCK_VERDICT_CTES},
fine_intents AS MATERIALIZED (
    SELECT f."resolvedId" AS fine_id, f."groupId" AS group_id, g.project_id
    FROM base_orchard_drydock."AirtableIntent" f
    JOIN project_latest_group g ON g.latest_group_id = f."groupId"
    WHERE f."table" = 'fines' AND f.status = 'completed'
      AND f."resolvedId" IS NOT NULL
), spotcheck_intents AS MATERIALIZED (
    SELECT "groupId" AS group_id,
           "recordId" AS spotcheck_id,
           fields->>'fldc3OkgnpXOgkQjt' AS reviewer_name,
           fields->>'fldx0XjQx9ayd48ZY' AS status_third
    FROM base_orchard_drydock."AirtableIntent"
    WHERE "table" = 'spotchecks' AND status = 'completed'
      AND "recordId" IS NOT NULL
      AND NULLIF(btrim(fields->>'fldc3OkgnpXOgkQjt'), '') IS NOT NULL
), verified_fines AS MATERIALIZED (
    SELECT f.fine_id,
           min(s.spotcheck_id) AS spotcheck_id,
           (array_agg(e.email))[1] AS verified_email
    FROM fine_intents f
    JOIN spotcheck_intents s ON s.group_id = f.group_id
    JOIN unique_audits a ON a.project_id = f.project_id
    JOIN unambiguous_employees e
      ON e.email = a.reviewed_by_email
     AND e.name = lower(btrim(s.reviewer_name))
    WHERE a.third_review_status = s.status_third
      AND a.eliminated = (s.status_third IS DISTINCT FROM 'Passed')
    GROUP BY f.fine_id
    HAVING count(*) = 1
), ysws_project_fines AS (
    SELECT pf.record_id, pf.created,
           m.verified_email AS created_by_email
    FROM base_airtable_unified_ysws_projects_db.project_fines pf
    LEFT JOIN verified_fines m
      ON m.fine_id = pf.record_id
     AND m.spotcheck_id = (
         CASE WHEN jsonb_typeof(pf.ysws_spotchecks) = 'array' THEN
             CASE WHEN jsonb_array_length(pf.ysws_spotchecks) = 1 THEN pf.ysws_spotchecks->>0 END
         END
     )
)""",
    requires={
        "base_airtable_unified_ysws_projects_db.project_fines": {
            **_YSWS_PROJECT_FINES_PLAIN_REQUIRES["base_airtable_unified_ysws_projects_db.project_fines"],
            "ysws_spotchecks": (JSONB,),
        },
        "base_orchard_drydock.AirtableIntent": {
            "groupId": KEYLIKE, "table": (TEXT,), "status": (TEXT,),
            "recordId": (TEXT,), "resolvedId": (TEXT,), "fields": (JSONB,),
        },
        **_DRYDOCK_VERDICT_REQUIRES,
    },
    outputs={
        "record_id": "base_airtable_unified_ysws_projects_db.project_fines.record_id",
        "created": "base_airtable_unified_ysws_projects_db.project_fines.created",
        "created_by_email": "base_orchard_drydock.Employee.email",
    },
    plain_sql="""WITH ysws_project_fines AS (
    SELECT pf.record_id, pf.created, NULL::text AS created_by_email
    FROM base_airtable_unified_ysws_projects_db.project_fines pf
)""",
    plain_requires=_YSWS_PROJECT_FINES_PLAIN_REQUIRES,
))

# The experiment's adapter names (compile.py ADAPTERS) and the names here.
LEGACY_ADAPTER_NAMES = {
    "ari_submissions": "macondo_ari_submissions",
    "ari_reviews": "macondo_ari_reviews",
    "ysws_approvals": "macondo_ysws_approvals",
    "order_letters": "macondo_order_letters",
}
