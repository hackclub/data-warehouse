"""warehouse-ops: the authenticated HTTP Ops API for the warehouse's sync review work.

A small Starlette service, deployed as its own container next to Dagster and
warehouse-mcp. It runs the Orchard and Airtable review operations
(``orpheus_engine.defs.orchard_sync`` / ``airtable_sync``) as its own warehouse
login, ``hc_warehouse_ops``, which may touch only the sync bookkeeping tables
listed in :mod:`warehouse_ops.schema`. Callers hold a scoped, revocable bearer
key; every request is written to ``ops.ops_api_audit``.

Docs: ``GET /api/ops`` (``warehouse_ops/docs.md``).
"""
