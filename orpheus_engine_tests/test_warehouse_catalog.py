"""warehouse_catalog.json declares every warehouse schema, consistently.

Checks the catalog's own rules (layers, Phase 2 naming, hidden schemas) and its
completeness against the code: every Sling mirror, dlt dataset, dbt schema and
schema the Dagster code creates must be declared, and the hidden-schema list
must match warehouse-mcp and DuckLake. A live database is checked by
``scripts/phase1_schema_prep.py --check-catalog``.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from orpheus_engine import warehouse_catalog as wc

REPO_ROOT = Path(__file__).resolve().parents[1]
SLING_DIR = REPO_ROOT / "orpheus_engine" / "defs" / "sling"
DBT_MODELS = REPO_ROOT / "orpheus_engine_dbt" / "models"

SCHEMAS = wc.load_schemas()
BY_NAME = {s.name: s for s in SCHEMAS}
DOCUMENT = wc.load_catalog_document()

_SLING_OBJECT_RE = re.compile(r'"object":\s*f?"([a-z0-9_]+)\.')
_PHASE2_RE = re.compile(r"^(base|marts)_[a-z0-9]+(?:_[a-z0-9]+)*$")
_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


# --- Structure -----------------------------------------------------------------


def test_document_shape():
    assert DOCUMENT["version"] == 1
    assert set(DOCUMENT["layers"]) == set(wc.LAYERS)
    assert set(DOCUMENT["access"]) == set(wc.ACCESS_VALUES)
    assert set(DOCUMENT["sources"]) == set(wc.SOURCES)
    assert set(DOCUMENT["source_hosts"]) == set(wc.SOURCE_HOSTS)
    assert set(DOCUMENT["statuses"]) == set(wc.STATUSES)
    # The file is kept sorted and formatted, so diffs stay readable.
    names = [s["name"] for s in DOCUMENT["schemas"]]
    assert names == sorted(names)
    text = wc.CATALOG_PATH.read_text()
    assert text == json.dumps(DOCUMENT, indent=2) + "\n"


@pytest.mark.parametrize("schema", SCHEMAS, ids=lambda s: s.name)
def test_entry_values_are_valid(schema):
    assert _IDENT_RE.match(schema.name), schema.name
    assert schema.layer in wc.LAYERS
    assert schema.access in wc.ACCESS_VALUES
    assert schema.source in wc.SOURCES
    assert schema.status in wc.STATUSES
    assert isinstance(schema.discoverable, bool)
    assert schema.comment and schema.comment.strip() == schema.comment
    assert schema.domain
    if schema.source == "sling":
        assert schema.source_host in wc.SOURCE_HOSTS, schema.name
    else:
        assert schema.source_host is None, schema.name
    if schema.source == "dbt":
        assert schema.dbt_schema and schema.name == f"public_{schema.dbt_schema}"


def test_names_are_unique():
    names = [s.name for s in SCHEMAS]
    assert len(names) == len(set(names))


def test_phase2_names_are_unique_valid_identifiers():
    targets = [s.phase2_name for s in SCHEMAS if s.phase2_name is not None]
    assert len(targets) == len(set(targets)), "two schemas share a Phase 2 name"
    for target in targets:
        assert _IDENT_RE.match(target), target
        assert len(target.encode()) <= wc.MAX_IDENTIFIER_BYTES, target


def test_no_phase2_name_is_another_schemas_current_name():
    """A rename can never land on a schema that still exists under that name."""
    current = {s.name for s in SCHEMAS}
    for schema in SCHEMAS:
        if schema.renamed_in_phase2:
            assert schema.phase2_name not in current, (schema.name, schema.phase2_name)


@pytest.mark.parametrize("schema", SCHEMAS, ids=lambda s: s.name)
def test_phase2_naming_rules(schema):
    exceptions = DOCUMENT["phase2_exceptions"]
    hidden = set(DOCUMENT["hidden_schemas"])
    target = schema.phase2_name
    if schema.status == "drop_phase1":
        assert target is None
        assert schema.discoverable is False
        return
    assert target is not None, schema.name
    if schema.layer in ("ops", "private", "internal"):
        assert target == schema.name and target in hidden
    elif target in exceptions:
        assert schema.phase2_note or target in ("public", "marts_ops"), schema.name
    else:
        assert _PHASE2_RE.match(target), (schema.name, target)
        if schema.layer == "base":
            assert target.startswith("base_"), schema.name
        if schema.layer == "marts":
            assert target.startswith("marts_"), schema.name
    if schema.source == "sling" and schema.layer == "base":
        expected = (
            f"base_orchard_{schema.name}" if schema.source_host == "orchard" else f"base_{schema.name}"
        )
        assert target == expected, schema.name
    if target.startswith("base_orchard_"):
        assert schema.source == "sling" and schema.source_host == "orchard"
    if schema.source == "dlt" and schema.name.startswith("airtable_"):
        assert target == f"base_{schema.name}"
    if schema.source == "dbt":
        assert target == f"marts_{schema.dbt_schema.removesuffix('_analytics')}"


def test_only_finance_2026_is_a_fivetran_exception():
    exceptions = DOCUMENT["phase2_exceptions"]
    assert set(exceptions) == {"finance_2026", "public", "marts_ops"}
    finance = BY_NAME["finance_2026"]
    assert (finance.source, finance.status, finance.phase2_name) == ("fivetran", "live", "finance_2026")
    assert "Fivetran" in finance.phase2_note
    live_fivetran = [s.name for s in SCHEMAS if s.source == "fivetran" and s.status == "live"]
    assert live_fivetran == ["finance_2026"]


# --- Hidden schemas -------------------------------------------------------------


def test_hidden_schemas_are_hidden():
    hidden = DOCUMENT["hidden_schemas"]
    assert hidden == ["internal", "ops", "private"]
    assert wc.HIDDEN_SCHEMAS == tuple(hidden)
    for name in hidden:
        schema = BY_NAME[name]
        assert schema.layer == name
        assert schema.discoverable is False
        assert schema.access in ("hidden", "owner_only")
    assert BY_NAME["private"].access == "owner_only"
    for schema in SCHEMAS:
        if schema.layer in wc.HIDDEN_LAYERS:
            assert schema.discoverable is False, schema.name
            assert schema.access != "agents", schema.name
        if schema.discoverable:
            assert schema.access == "agents" and schema.layer in ("base", "marts"), schema.name


def test_warehouse_mcp_hides_exactly_the_catalogs_hidden_schemas():
    text = (REPO_ROOT / "warehouse-mcp" / "db.py").read_text()
    match = re.search(r"HIDDEN_SCHEMAS = frozenset\(\{([^}]*)\}\)", text)
    assert match, "warehouse-mcp/db.py must define HIDDEN_SCHEMAS"
    assert set(re.findall(r'"([a-z_]+)"', match.group(1))) == set(wc.HIDDEN_SCHEMAS)


def test_ducklake_skips_the_hidden_schemas():
    from orpheus_engine.defs.ducklake.definitions import EXCLUDED_SCHEMAS

    assert set(wc.HIDDEN_SCHEMAS) <= set(EXCLUDED_SCHEMAS)


def test_catalog_publishes_no_hosts_or_credentials():
    text = wc.CATALOG_PATH.read_text()
    for pattern in (
        r"://", r"\b\d{1,3}(?:\.\d{1,3}){3}\b", r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+",
        r"\b[a-z0-9-]+(?:\.[a-z0-9-]+)+\.[a-z]{2,}\b",  # any host name
        r"password", r"_URL\b",
    ):
        assert not re.search(pattern, text, re.IGNORECASE), pattern


# --- Completeness against the code ----------------------------------------------


def _sling_files():
    yield SLING_DIR / "assets.py"
    yield from sorted((SLING_DIR / "programs").glob("*.py"))


def _sling_targets() -> dict[str, bool]:
    """Schema -> enabled, for every Sling replication target in the code."""
    targets: dict[str, bool] = {}
    for path in _sling_files():
        text = path.read_text()
        enabled = "__disabled__ = True" not in text
        for schema in _SLING_OBJECT_RE.findall(text):
            targets[schema] = targets.get(schema, False) or enabled
    return targets


def test_every_sling_target_is_declared():
    targets = _sling_targets()
    assert len(targets) >= 60
    for schema, enabled in targets.items():
        if not enabled and schema not in BY_NAME:
            continue  # a disabled mirror that never created its schema (canvas)
        assert schema in BY_NAME, f"Sling writes {schema!r}; declare it in warehouse_catalog.json"
        entry = BY_NAME[schema]
        assert entry.source == "sling", schema
        assert entry.status == ("live" if enabled else "frozen"), schema
    declared = {s.name for s in SCHEMAS if s.source == "sling" and s.status != "drop_phase1"}
    assert declared <= set(targets), declared - set(targets)


def test_k8s_programs_are_orchard():
    """A program that connects through an Orchard (Kubernetes) URL must be base_orchard_*."""
    for path in sorted((SLING_DIR / "programs").glob("*.py")):
        text = path.read_text()
        if "__disabled__ = True" in text:
            continue
        schemas = set(_SLING_OBJECT_RE.findall(text))
        if "_K8S_URL" in text:
            for schema in schemas:
                assert BY_NAME[schema].source_host == "orchard", schema


def test_orchard_and_external_counts():
    """Classified by each program's production host on 2026-12-09."""
    live_sling = [s for s in SCHEMAS if s.source == "sling" and s.status == "live"]
    orchard = sorted(s.name for s in live_sling if s.source_host == "orchard")
    external = sorted(s.name for s in live_sling if s.source_host == "external")
    assert len(orchard) == 44
    assert {"ari", "attend", "club_starter_grant", "fallen", "flavortown", "flavortown_ahoy",
            "haggle", "haven", "haven_booking", "theseus"} <= set(orchard)
    assert {"hcb", "hackatime", "auth", "stardance", "stardance_ahoy", "blueprint", "forge",
            "siege", "summer_of_making_2025"} <= set(external)
    assert len(external) == 21


def _dlt_datasets() -> set[str]:
    datasets = set()
    for path in (REPO_ROOT / "orpheus_engine").rglob("*.py"):
        text = path.read_text()
        for call in re.finditer(r"= create_airtable_sync_assets\((.*?)\n\)", text, re.S):
            body = call.group(1)
            override = re.search(r'warehouse_dataset_name="([a-z0-9_]+)"', body)
            base = re.search(r'base_name="([a-z0-9_]+)"', body)
            datasets.add(override.group(1) if override else f"airtable_{base.group(1)}")
        datasets.update(re.findall(r'dataset_name\s*=\s*"([a-z0-9_]+)"', text))
    return datasets


def test_every_dlt_dataset_is_declared_and_its_old_staging_schema_is_dropped():
    datasets = _dlt_datasets()
    assert len(datasets) == 20, sorted(datasets)
    for dataset in datasets:
        assert BY_NAME[dataset].source == "dlt" and BY_NAME[dataset].status == "live", dataset
        staging = BY_NAME[f"{dataset}_staging"]
        assert staging.status == "drop_phase1" and staging.layer == "ops", dataset
    dropped_staging = {s.name for s in SCHEMAS if s.name.endswith("_staging")}
    assert dropped_staging == {f"{d}_staging" for d in datasets}


def _dbt_schemas() -> set[str]:
    found = set()
    for path in DBT_MODELS.rglob("*.sql"):
        found.update(re.findall(r"schema\s*=\s*['\"]([a-z0-9_]+)['\"]", path.read_text()))
    return found


def test_every_dbt_schema_is_declared():
    dbt_schemas = _dbt_schemas()
    assert dbt_schemas
    for schema in dbt_schemas:
        entry = BY_NAME.get(f"public_{schema}")
        assert entry is not None, f"dbt builds public_{schema}; declare it"
        assert entry.source == "dbt" and entry.status == "live" and entry.dbt_schema == schema
    live = {s.dbt_schema for s in SCHEMAS if s.source == "dbt" and s.status == "live"}
    assert live == dbt_schemas, live ^ dbt_schemas


def test_every_schema_the_code_creates_is_declared():
    """Schema-name constants and literal CREATE SCHEMA statements in the Dagster code."""
    constant = re.compile(r'^[A-Z_]*SCHEMA[A-Z_]*\s*=\s*"([a-z_][a-z0-9_]*)"', re.M)
    literal = re.compile(r"CREATE SCHEMA IF NOT EXISTS ([a-z_][a-z0-9_]*)\b")
    found = {}
    for path in (REPO_ROOT / "orpheus_engine").rglob("*.py"):
        if "ducklake" in path.parts:  # DuckDB schemas, not the warehouse
            continue
        text = path.read_text()
        for name in constant.findall(text) + literal.findall(text):
            found.setdefault(name, path.relative_to(REPO_ROOT))
    assert {"quickbooks", "private", "ops", "warehouse_metadata", "loops", "slack"} <= set(found)
    for name, path in found.items():
        assert name in BY_NAME, f"{path} uses schema {name!r}; declare it in warehouse_catalog.json"
        assert BY_NAME[name].status != "drop_phase1", f"{path} still uses dropped schema {name!r}"


def test_phase1_moves_point_at_hidden_schemas():
    from orpheus_engine.defs.quickbooks_online import definitions as qbo
    from orpheus_engine.defs.slack import definitions as slack

    assert qbo.TOKEN_SCHEMA == "private" and BY_NAME["private"].access == "owner_only"
    assert slack.AUDIT_LOGS_SYNC_STATE_SCHEMA_NAME == "ops"
    from orpheus_engine.defs.dlt.lock_safe_postgres import OPS_SCHEMA

    assert OPS_SCHEMA == "ops"


def test_phase1_drops():
    assert set(wc.phase1_dropped_schemas()) == {
        *(f"airtable_{b}_staging" for b in (
            "athena_award", "campfire", "campfire_flagship", "daydream", "daydream_ops",
            "flavortown", "genesis", "hack_club_videos_db", "highway", "milkyway", "mipmap",
            "neighborhood", "shipwrecked", "shredder", "slack_nps", "sleepover", "snowglobe",
            "unified_ysws_projects_db", "wrangler",
        )),
        "loops_staging", "_fivetran_log", "public_loops_analytics", "review",
    }


def test_phase2_renames_are_complete():
    renames = dict(wc.phase2_renames())
    assert renames["hcb"] == "base_hcb"
    assert renames["flavortown"] == "base_orchard_flavortown"
    assert renames["public_unified_analytics"] == "marts_unified"
    assert renames["warehouse_metadata"] == "marts_ops"
    for kept in ("finance_2026", "public", "ops", "private", "internal"):
        assert kept not in renames
    assert not set(renames) & set(wc.phase1_dropped_schemas())
