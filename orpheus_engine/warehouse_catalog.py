"""The warehouse schema catalog (``warehouse_catalog.json`` at the repo root).

One entry per warehouse schema: its layer, the name it gets in the Phase 2
schema reorganization, whether agents discover it, who may read it, and what it
holds. ``orpheus_engine_tests/test_warehouse_catalog.py`` checks it against the
code (every Sling, dlt, dbt and code-created schema is declared);
``scripts/phase1_schema_prep.py --check-catalog`` checks it against a live
database; ``scripts/schema_reorg_cutover.py`` renames schemas to ``phase2_name``.

Layers
------
``base``      faithful source data (Sling mirrors, dlt and Dagster syncs, Fivetran)
``marts``     modelled, stable interfaces (dbt models, warehouse_metadata)
``ops``       sync machinery: dlt staging tables, sync state. Hidden.
``private``   credentials a sync needs, behind row-level security. Hidden.
``internal``  implementation-only objects such as extensions. Hidden.
``system``    Postgres's own ``public`` schema. Hidden.

Phase 2 names
-------------
``base_orchard_<name>`` for Sling mirrors of Orchard-hosted program databases,
``base_airtable_<base>`` for Airtable data, ``base_<name>`` for other sources,
``marts_<name>`` for modelled schemas (``marts_ops`` for warehouse_metadata),
``ops`` / ``private`` / ``internal`` as they are, and the exceptions in
``phase2_exceptions`` (``finance_2026``: Fivetran cannot rename a live
destination schema).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Optional

CATALOG_PATH = Path(__file__).resolve().parents[1] / "warehouse_catalog.json"

LAYERS = ("base", "marts", "ops", "private", "internal", "system")
HIDDEN_LAYERS = ("ops", "private", "internal", "system")
ACCESS_VALUES = ("agents", "hidden", "owner_only")
SOURCES = ("sling", "dlt", "dagster", "dbt", "fivetran", "metabase", "postgres", "legacy")
SOURCE_HOSTS = ("orchard", "external")
STATUSES = ("live", "frozen", "new_phase1", "drop_phase1")
MAX_IDENTIFIER_BYTES = 63


@dataclass(frozen=True)
class CatalogSchema:
    name: str
    phase2_name: Optional[str]
    layer: str
    domain: str
    source: str
    status: str
    discoverable: bool
    access: str
    comment: str
    source_host: Optional[str] = None
    dbt_schema: Optional[str] = None
    phase2_note: Optional[str] = None

    @property
    def dropped_in_phase1(self) -> bool:
        return self.status == "drop_phase1"

    @property
    def renamed_in_phase2(self) -> bool:
        return self.phase2_name is not None and self.phase2_name != self.name


@lru_cache(maxsize=1)
def load_catalog_document(path: Path = CATALOG_PATH) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def load_schemas(path: Path = CATALOG_PATH) -> tuple[CatalogSchema, ...]:
    document = load_catalog_document(path)
    return tuple(CatalogSchema(**entry) for entry in document["schemas"])


def schemas_by_name(path: Path = CATALOG_PATH) -> dict[str, CatalogSchema]:
    return {schema.name: schema for schema in load_schemas(path)}


def hidden_schemas(path: Path = CATALOG_PATH) -> tuple[str, ...]:
    """The hidden internal schemas (ops, private, internal)."""
    return tuple(load_catalog_document(path)["hidden_schemas"])


def phase1_dropped_schemas(path: Path = CATALOG_PATH) -> tuple[str, ...]:
    return tuple(s.name for s in load_schemas(path) if s.dropped_in_phase1)


def phase2_renames(path: Path = CATALOG_PATH) -> tuple[tuple[str, str], ...]:
    """(current name, Phase 2 name) for every schema Phase 2 renames, sorted by current name."""
    return tuple(
        (s.name, s.phase2_name)  # type: ignore[misc]
        for s in sorted(load_schemas(path), key=lambda s: s.name)
        if s.renamed_in_phase2 and not s.dropped_in_phase1
    )


HIDDEN_SCHEMAS: tuple[str, ...] = hidden_schemas()
