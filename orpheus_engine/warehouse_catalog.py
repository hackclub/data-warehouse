"""The warehouse schema catalog (``warehouse_catalog.json`` at the repo root).

One entry per warehouse schema under its name from Phase 2 on (``name``): its
layer, its name before the Phase 2 schema reorganization (``previous_name``,
absent when it kept its name), whether agents discover it, who may read it, and
what it holds. ``(previous_name, name)`` is the single old-to-new mapping that
the cutover, Metabase and other follow-ups read.
``orpheus_engine_tests/test_warehouse_catalog.py`` checks it against the code
(every Sling, dlt, dbt and code-created schema is declared);
``scripts/schema_reorg_cutover.py`` renames each ``previous_name`` to ``name``
and checks a live database against the catalog (``check-catalog``).

Layers
------
The three data layers match the personal data warehouse and HCB CRM:

``base``      faithful source data (Sling mirrors, dlt and Dagster syncs, Fivetran)
``derived``   the dbt models' materialized tables (``derived_<domain>``)
``marts``     stable read interfaces: a ``security_invoker`` view
              ``marts_<domain>.<model>`` over each derived table
              (``orpheus_engine_dbt/macros/mart_views.sql``), and marts_ops
``ops``       operational, not analysis data: sync machinery (``ops``) and
              Metabase uploads (``ops_metabase_uploads``). Hidden.
``private``   credentials a sync needs, behind row-level security. Hidden.
``internal``  implementation-only objects such as extensions. Hidden.
``system``    Postgres's own ``public`` schema. Hidden.

Names
-----
``base_orchard_<name>`` for Orchard-hosted program databases,
``base_airtable_<base>`` for Airtable data, ``base_<name>`` for other sources,
``derived_<name>`` for the dbt models' tables (dbt writes ``derived_<schema>``
through ``orpheus_engine_dbt/macros/generate_schema_name.sql``),
``marts_<name>`` for the views over them (``marts_ops`` holds the freshness
views), the hidden schemas as they are, and the exceptions in
``phase2_exceptions`` (``finance_2026``: compatibility views under Fivetran's
old schema name, kept until their last reader switches to ``base_finance_2026``).

Phase 3 (the derived layer) adds the ``derived_*`` schemas (status
``new_phase3``). ``scripts/derived_layer_cutover.py`` creates them with the
grants of their ``marts_*`` schema and moves each dbt table there, leaving a
view; dbt does the same on its next run if the script has not.

Dynamic schemas
---------------
The Dagster-native Airtable and Orchard syncs create one schema per Airtable
base (``base_airtable_<base>``) or Orchard database (``base_orchard_<db>``) at
run time. They are declared as families under ``dynamic_schemas`` rather than
one by one: a live schema belongs to a family when its name has the family's
prefix and one of its registry tables (``ops.airtable_sync_state``,
``ops.orchard_sync_state``, ``ops.orchard_sync_table_status``) names it.

A family's ``pinned_schemas`` fix the schema name of particular source bases.
The Airtable family uses them for bases that per-base dlt loads or Fivetran
wrote before the native sync took over: the native sync keeps their old names
(``base_airtable_unified_ysws_projects_db``, not a name derived from the base's
current title), so every reader keeps its schema.

The Orchard family pins the program databases that Sling mirrored until the
native Orchard sync took them over (2026-12): each Orchard database ID keeps its
``base_orchard_<program>`` name (``base_orchard_ari``, not ``base_orchard_ari_1``
derived from the Orchard project slug).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Optional

CATALOG_PATH = Path(__file__).resolve().parents[1] / "warehouse_catalog.json"

LAYERS = ("base", "derived", "marts", "ops", "private", "internal", "system")
# Layers agents discover (warehouse-mcp lists them).
DATA_LAYERS = ("base", "derived", "marts")
HIDDEN_LAYERS = ("ops", "private", "internal", "system")
ACCESS_VALUES = ("agents", "hidden", "owner_only")
SOURCES = ("sling", "dlt", "dagster", "dbt", "fivetran", "metabase", "postgres", "legacy")
SOURCE_HOSTS = ("orchard", "external")
STATUSES = (
    "live", "frozen", "new_phase1", "drop_phase1", "new_phase2", "drop_phase2", "new_phase3",
)
MAX_IDENTIFIER_BYTES = 63


@dataclass(frozen=True)
class CatalogSchema:
    name: str
    layer: str
    domain: str
    source: str
    status: str
    discoverable: bool
    access: str
    comment: str
    previous_name: Optional[str] = None
    source_host: Optional[str] = None
    dbt_schema: Optional[str] = None
    phase2_note: Optional[str] = None
    phase2_owner: Optional[str] = None

    @property
    def dropped_in_phase1(self) -> bool:
        return self.status == "drop_phase1"

    @property
    def renamed_in_phase2(self) -> bool:
        return self.previous_name is not None and self.previous_name != self.name

    @property
    def phase1_name(self) -> Optional[str]:
        """Its name before the Phase 2 cutover (None if Phase 2 or 3 creates it)."""
        if self.status in ("new_phase2", "new_phase3"):
            return None
        return self.previous_name or self.name

    @property
    def exists_after_phase2(self) -> bool:
        """Whether it exists once Phase 2 ran (a Phase 3 schema counts: it may or may not yet)."""
        return self.status not in ("drop_phase1", "drop_phase2")

    @property
    def new_in_phase3(self) -> bool:
        return self.status == "new_phase3"


@lru_cache(maxsize=1)
def load_catalog_document(path: Path = CATALOG_PATH) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def load_schemas(path: Path = CATALOG_PATH) -> tuple[CatalogSchema, ...]:
    document = load_catalog_document(path)
    return tuple(CatalogSchema(**entry) for entry in document["schemas"])


def schemas_by_name(path: Path = CATALOG_PATH) -> dict[str, CatalogSchema]:
    return {schema.name: schema for schema in load_schemas(path)}


def hidden_schemas(path: Path = CATALOG_PATH) -> tuple[str, ...]:
    """The hidden schemas (internal, ops, ops_metabase_uploads, private)."""
    return tuple(load_catalog_document(path)["hidden_schemas"])


def phase1_dropped_schemas(path: Path = CATALOG_PATH) -> tuple[str, ...]:
    return tuple(s.name for s in load_schemas(path) if s.dropped_in_phase1)


def phase2_renames(path: Path = CATALOG_PATH) -> tuple[tuple[str, str], ...]:
    """(previous name, name) for every schema Phase 2 renames, sorted by previous name."""
    return tuple(
        sorted(
            (s.previous_name, s.name)  # type: ignore[misc]
            for s in load_schemas(path)
            if s.renamed_in_phase2
        )
    )


def phase2_name_map(path: Path = CATALOG_PATH) -> dict[str, str]:
    """Previous name -> name, for every renamed schema."""
    return dict(phase2_renames(path))


def phase2_owner_transfers(path: Path = CATALOG_PATH) -> tuple[tuple[str, str], ...]:
    """(name, new owner) for every schema the cutover gives to another owner."""
    return tuple(sorted((s.name, s.phase2_owner) for s in load_schemas(path) if s.phase2_owner))


@dataclass(frozen=True)
class SchemaRegistry:
    """A table and column where a native sync records the schemas it created."""

    table: str  # schema-qualified, e.g. ops.airtable_sync_state
    column: str


@dataclass(frozen=True)
class PinnedSchema:
    """A source base whose schema keeps a fixed name instead of the one the sync would derive.

    ``replaced`` names the old loader whose schema had that name before the native
    sync took it over (``dlt``, ``fivetran`` or ``sling``); it is empty for a base
    pinned from the start (a program added through dashbored), whose existing
    native schema the sync renames to the pinned name.
    """

    source_id: str
    schema: str
    comment: str
    replaced: str = ""


@dataclass(frozen=True)
class DynamicSchemaFamily:
    """Schemas a Dagster-native sync creates at run time, one per source base or database."""

    prefix: str
    layer: str
    source: str
    discoverable: bool
    access: str
    registries: tuple[SchemaRegistry, ...]
    comment: str
    source_host: Optional[str] = None
    pinned_schemas: tuple[PinnedSchema, ...] = ()

    def owns(self, schema: str) -> bool:
        return schema.startswith(self.prefix) and len(schema) > len(self.prefix)


def dynamic_schema_families(path: Path = CATALOG_PATH) -> tuple[DynamicSchemaFamily, ...]:
    """The native Airtable and Orchard schema families (``dynamic_schemas`` in the catalog)."""
    families = load_catalog_document(path).get("dynamic_schemas", {}).get("families", [])
    return tuple(
        DynamicSchemaFamily(
            **{
                **family,
                "registries": tuple(SchemaRegistry(**r) for r in family["registries"]),
                "pinned_schemas": tuple(PinnedSchema(**p) for p in family.get("pinned_schemas", [])),
            }
        )
        for family in families
    )


def loaded_by_in_phase2(schema: CatalogSchema, path: Path = CATALOG_PATH) -> str:
    """Who loaded the schema at the Phase 2 cutover (2026-12-09).

    A pinned schema's own ``source`` is the native sync that took it over later;
    its pin records the loader it replaced (``dlt``, ``fivetran`` or ``sling``).
    """
    for family in dynamic_schema_families(path):
        for pin in family.pinned_schemas:
            if pin.schema == schema.name and pin.replaced:
                return pin.replaced
    return schema.source


def pinned_schemas(prefix: str, path: Path = CATALOG_PATH) -> dict[str, str]:
    """Source id -> fixed schema name, for the dynamic family with this prefix."""
    for family in dynamic_schema_families(path):
        if family.prefix == prefix:
            return {p.source_id: p.schema for p in family.pinned_schemas}
    return {}


def phase2_steps(path: Path = CATALOG_PATH) -> dict:
    """The cutover's steps besides renames (relation moves, view options, drops)."""
    return load_catalog_document(path)["phase2"]


HIDDEN_SCHEMAS: tuple[str, ...] = hidden_schemas()


def derived_marts_pairs(path: Path = CATALOG_PATH) -> tuple[tuple[str, str, str], ...]:
    """(dbt schema, derived schema, marts schema) for every dbt domain, sorted.

    dbt builds the tables in the derived schema and keeps a view of each in the
    marts schema of the same domain (orpheus_engine_dbt/macros/mart_views.sql).
    """
    schemas = load_schemas(path)
    marts = {s.dbt_schema: s.name for s in schemas if s.layer == "marts" and s.source == "dbt" and s.status == "live"}
    return tuple(
        sorted(
            (s.dbt_schema, s.name, marts[s.dbt_schema])  # type: ignore[index]
            for s in schemas
            if s.layer == "derived" and s.source == "dbt"
        )
    )
