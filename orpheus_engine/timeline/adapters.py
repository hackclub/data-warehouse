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
(``macondo_project_grants``, ``terra_review_decisions``) are new here.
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
    plain_sql: str | None = None
    plain_requires: dict[str, dict[str, tuple[str, ...]]] | None = None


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
    for relation, cols in (adapter.plain_requires or {}).items():
        # The plain query reads a subset of what the full one reads, so the
        # fingerprints recorded for the full one type its columns.
        if not set(cols) <= set(adapter.requires.get(relation, {})):
            raise ValueError(f"{adapter.name}: plain_requires reads {relation} beyond requires")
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

# A review decision's actor is its reviewer. Terra writes a reviewer-less
# 'system' 'resubmit' decision only in reshipShipment
# (packages/api/src/routes/ysws-projects.ts), which first checks that the
# shipment belongs to the signed-in caller: that row's actor is the shipment's
# maker. Every other reviewer-less decision (changes_expired, send_admin,
# hackatime_ban, ...) is automated or unlogged and keeps a NULL actor.
_register(Adapter(
    name="terra_review_decisions",
    program="terra",
    source="base_orchard_terra.review_decisions",
    sql="""WITH terra_review_decisions AS (
    SELECT d.id, d.created_at, d.decision, d.shipment_id, d.reviewer_id,
           coalesce(d.reviewer_id,
                    CASE WHEN d.queue = 'system' AND d.decision = 'resubmit'
                              AND coalesce(d.source, 'terra') = 'terra'
                         THEN s.user_id END) AS actor_id
    FROM base_orchard_terra.review_decisions d
    LEFT JOIN (
        SELECT id, (array_agg(user_id))[1] AS user_id
        FROM base_orchard_terra.ysws_shipments GROUP BY id HAVING count(*) = 1
    ) s ON s.id = d.shipment_id
)""",
    requires={
        "base_orchard_terra.review_decisions": {
            **_DECISIONS_REQUIRES["base_orchard_terra.review_decisions"],
            "queue": (TEXT,), "source": (TEXT,),
        },
        "base_orchard_terra.ysws_shipments": {"id": KEYLIKE, "user_id": KEYLIKE},
    },
    outputs={
        "id": "base_orchard_terra.review_decisions.id",
        "created_at": "base_orchard_terra.review_decisions.created_at",
        "decision": "base_orchard_terra.review_decisions.decision",
        "shipment_id": "base_orchard_terra.review_decisions.shipment_id",
        "reviewer_id": "base_orchard_terra.review_decisions.reviewer_id",
        "actor_id": "base_orchard_terra.review_decisions.reviewer_id",
    },
    plain_sql="""WITH terra_review_decisions AS (
    SELECT d.id, d.created_at, d.decision, d.shipment_id, d.reviewer_id, d.reviewer_id AS actor_id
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

# The experiment's adapter names (compile.py ADAPTERS) and the names here.
LEGACY_ADAPTER_NAMES = {
    "ari_submissions": "macondo_ari_submissions",
    "ari_reviews": "macondo_ari_reviews",
    "ysws_approvals": "macondo_ysws_approvals",
    "order_letters": "macondo_order_letters",
}
