"""Per-person scoped read access to the warehouse, enforced by Postgres.

``reconcile`` turns the access each person has in Orchard and Airtable
(``ops.permission_effective_grants``) into Postgres roles and schema grants:
one ``wh_u_<hash>`` role per person, with ``USAGE`` on only the
``base_orchard_*`` and ``base_airtable_*`` schemas that person may read.
``definitions`` runs it as ``warehouse_access_reconcile_job`` after each
permission sync and every 15 minutes.
"""
