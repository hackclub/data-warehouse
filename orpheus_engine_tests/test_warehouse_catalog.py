"""warehouse_catalog.json declares every warehouse schema, consistently.

Checks the catalog's own rules (layers, Phase 2 naming, the previous_name ->
name mapping, hidden schemas) and its completeness against the code: every
Sling mirror, dlt dataset, dbt schema and schema the Dagster code creates must
be declared under its Phase 2 name, and the hidden-schema list must match
warehouse-mcp and DuckLake. A live database is checked by
``scripts/schema_reorg_cutover.py check-catalog``.
"""

from __future__ import annotations

import io
import json
import re
import tokenize
from pathlib import Path

import pytest

from orpheus_engine import warehouse_catalog as wc

REPO_ROOT = Path(__file__).resolve().parents[1]
SLING_DIR = REPO_ROOT / "orpheus_engine" / "defs" / "sling"
DBT_MODELS = REPO_ROOT / "orpheus_engine_dbt" / "models"

SCHEMAS = wc.load_schemas()
BY_NAME = {s.name: s for s in SCHEMAS}
DOCUMENT = wc.load_catalog_document()
PINNED = {p.schema for f in wc.dynamic_schema_families() for p in f.pinned_schemas}

_SLING_OBJECT_RE = re.compile(r'"object":\s*f?"([a-z0-9_]+)\.')
_PHASE2_RE = re.compile(r"^(base|derived|marts)_[a-z0-9]+(?:_[a-z0-9]+)*$")
_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")

# Frozen Sling copy of a Coolify database -> the schema its Orchard database syncs into.
COOLIFY_TO_ORCHARD = {
    "base_blueprint": "base_orchard_blueprint",
    "base_fallout": "base_orchard_fallout",
    "base_forge": "base_orchard_forge",
    "base_fraud_joe": "base_orchard_telescreen_slackbot",
    "base_stasis": "base_orchard_stasis",
    "base_summer_of_making_2025": "base_orchard_summer_of_making",
}


# --- Structure -----------------------------------------------------------------


def test_document_shape():
    assert DOCUMENT["version"] == 2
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
    # A Sling mirror records its host; it keeps it once a native sync took it over.
    if wc.loaded_by_in_phase2(schema) == "sling":
        assert schema.source_host in wc.SOURCE_HOSTS, schema.name
    else:
        assert schema.source_host is None, schema.name
    if schema.source == "dbt":
        assert schema.dbt_schema
        if schema.layer == "derived":
            # New in Phase 3: no name before it.
            assert schema.new_in_phase3 and schema.previous_name is None, schema.name
        else:
            old = schema.name if schema.dropped_in_phase1 else schema.previous_name
            assert old == f"public_{schema.dbt_schema}"
    if schema.new_in_phase3:
        assert schema.layer == "derived" and schema.previous_name is None, schema.name
    if schema.previous_name is not None:
        assert _IDENT_RE.match(schema.previous_name), schema.previous_name
        assert schema.previous_name != schema.name, schema.name
    if schema.phase2_owner is not None:
        # Paused Fivetran snapshots; a pinned one is now synced by the native Airtable sync.
        assert wc.loaded_by_in_phase2(schema) == "fivetran", schema.name
        assert schema.status == "frozen" or schema.name in PINNED, schema.name


def test_names_are_unique_valid_identifiers():
    names = [s.name for s in SCHEMAS]
    assert len(names) == len(set(names))
    for name in names:
        assert len(name.encode()) <= wc.MAX_IDENTIFIER_BYTES, name


def test_previous_names_are_unique_and_never_a_current_name():
    """Each old name maps to one schema, and no rename lands on a name in use before Phase 2."""
    previous = [s.previous_name for s in SCHEMAS if s.previous_name]
    assert len(previous) == len(set(previous))
    phase1_names = {s.phase1_name for s in SCHEMAS if s.phase1_name}
    for schema in SCHEMAS:
        if schema.renamed_in_phase2:
            assert schema.name not in phase1_names, (schema.previous_name, schema.name)


@pytest.mark.parametrize("schema", SCHEMAS, ids=lambda s: s.name)
def test_phase2_naming_rules(schema):
    exceptions = DOCUMENT["phase2_exceptions"]
    hidden = set(DOCUMENT["hidden_schemas"])
    target = schema.name
    if schema.status in ("drop_phase1", "drop_phase2"):
        assert schema.previous_name is None
        assert schema.discoverable is False
        return
    if schema.layer in ("ops", "private", "internal"):
        assert target in hidden
    elif target in exceptions:
        assert schema.phase2_note or target in ("public", "marts_ops"), schema.name
    else:
        assert _PHASE2_RE.match(target), (schema.name, target)
        if schema.layer == "base":
            assert target.startswith("base_"), schema.name
        if schema.layer == "marts":
            assert target.startswith("marts_"), schema.name
        if schema.layer == "derived":
            assert target.startswith("derived_"), schema.name
    if wc.loaded_by_in_phase2(schema) == "sling" and schema.layer == "base":
        if schema.source_host == "orchard":
            assert target.startswith("base_orchard_"), schema.name
        else:
            assert target.startswith("base_") and not target.startswith("base_orchard_"), schema.name
        if schema.previous_name is not None:
            old = schema.previous_name
            expected = f"base_orchard_{old}" if schema.source_host == "orchard" else f"base_{old}"
            assert target == expected, schema.name
    if target.startswith("base_orchard_"):
        assert wc.loaded_by_in_phase2(schema) == "sling" and schema.source_host == "orchard"
        # Every Orchard mirror is now synced by the native Orchard sync under a pinned name.
        assert schema.source == "dagster" and target in PINNED, schema.name
    if wc.loaded_by_in_phase2(schema) == "dlt" and schema.layer == "base":
        if schema.domain.startswith("airtable_"):
            assert target == f"base_{schema.domain}", schema.name
        if schema.previous_name is not None and schema.previous_name.startswith("airtable_"):
            assert target == f"base_{schema.previous_name}"
    if schema.source == "dbt":
        assert target == f"{schema.layer}_{schema.dbt_schema.removesuffix('_analytics')}"


def test_phase2_exceptions():
    exceptions = DOCUMENT["phase2_exceptions"]
    assert set(exceptions) == {"finance_2026", "public"}
    # finance_2026 keeps Fivetran's name only as compatibility views over
    # base_finance_2026 (scripts/finance_2026_cutover.py), until its last reader switches.
    finance = BY_NAME["finance_2026"]
    assert (finance.layer, finance.source, finance.status, finance.previous_name) == ("marts", "dagster", "live", None)
    assert "base_finance_2026" in finance.comment and "base_finance_2026" in finance.phase2_note
    base = BY_NAME["base_finance_2026"]
    assert (base.layer, base.source, base.status, base.previous_name) == ("base", "dagster", "live", None)


def test_no_fivetran_connector_writes_the_warehouse():
    """Fivetran is retired (2026-12): every schema it wrote is a frozen snapshot."""
    live_fivetran = [s.name for s in SCHEMAS if s.source == "fivetran" and s.status == "live"]
    assert live_fivetran == []


def test_dropped_legacy_unified_ysws_snapshot_is_gone():
    """The old Fivetran copy of the Unified YSWS base was dropped after Metabase
    moved to base_airtable_unified_ysws_projects_db, so the catalog no longer lists it."""
    legacy = "airtable_unified_ysws_projects_db_app3a5kjwyqxmlogh"
    assert legacy not in BY_NAME
    assert legacy not in DOCUMENT["phase2_exceptions"]
    assert "base_airtable_unified_ysws_projects_db" in BY_NAME


def test_named_phase2_targets():
    """The names the task and its follow-ups rely on."""
    renames = wc.phase2_name_map()
    assert renames["agh_fulfillment_zenventory"] == "base_zenventory"
    assert renames["google_sheets_influencer_payments_ledger"] == "base_influencer_payments_sheets"
    assert renames["metabase_user_uploads"] == "ops_metabase_uploads"
    assert renames["airtable_arcade__summer_24__app4kcwulfb02bv8q"] == "base_airtable_arcade"
    assert (
        renames["airtable_analytics___program_engagements_appcgb6lccmzwkjzg"]
        == "base_airtable_program_engagements"
    )
    assert renames["club_shop"] == "base_orchard_club_shop"  # Orchard host in production
    assert "warehouse_metadata" not in renames  # split, then dropped
    assert dict(wc.phase2_owner_transfers()) == {
        name: "hc_warehouse_dagster"
        for name in (
            "base_airtable_arcade", "base_airtable_counterspell", "base_airtable_high_seas",
            "base_airtable_juice", "base_airtable_program_engagements", "base_airtable_scrapyard",
        )
    }
    marts = sorted(s.name for s in SCHEMAS if s.layer == "marts" and s.exists_after_phase2)
    assert set(marts) == {m for _, _, m in wc.derived_marts_pairs()} | {
        "marts_ops", "marts_one_off_timeline_experiment", "marts_timeline", "finance_2026",
        # Limited permission scopes (orpheus_engine/defs/warehouse_access/limited_scopes.py).
        *(f"marts_scope_{name}" for name in _limited_scope_names()),
    }


def _limited_scope_names() -> list[str]:
    from orpheus_engine.defs.warehouse_access.limited_scopes import SCOPES

    return [s.name for s in SCOPES]


def test_every_limited_scope_schema_is_declared():
    from orpheus_engine.defs.warehouse_access.limited_scopes import SCOPES

    for scope in SCOPES:
        entry = BY_NAME.get(scope.schema)
        assert entry is not None, f"declare {scope.schema} in warehouse_catalog.json"
        assert entry.layer == "marts" and entry.source == "postgres" and entry.access == "agents"
        assert scope.role in entry.comment


def test_phase2_steps_split_warehouse_metadata_and_empty_public():
    steps = wc.phase2_steps()
    assert BY_NAME["warehouse_metadata"].status == "drop_phase2"
    assert BY_NAME["marts_ops"].status == "new_phase2" and BY_NAME["marts_ops"].discoverable
    assert {m["from"]: m["to"] for m in steps["relation_moves"]} == {
        "warehouse_metadata.asset_sync_status": "ops",
        "warehouse_metadata.asset_freshness": "marts_ops",
        "warehouse_metadata.mirror_freshness": "marts_ops",
    }
    assert steps["security_invoker_views"] == ["marts_ops.asset_freshness", "marts_ops.mirror_freshness"]
    assert steps["drop_views"] == ["public.fd_cases", "public.gdpr_requests", "public.infra_tickets"]
    from orpheus_engine.defs.freshness import definitions as freshness

    assert freshness.FRESHNESS_TABLE == "ops.asset_sync_status"
    assert freshness.FRESHNESS_VIEW == "marts_ops.mirror_freshness"
    assert freshness.ASSET_FRESHNESS_VIEW == "marts_ops.asset_freshness"


# --- Hidden schemas -------------------------------------------------------------


def test_hidden_schemas_are_hidden():
    hidden = DOCUMENT["hidden_schemas"]
    assert hidden == ["internal", "ops", "ops_metabase_uploads", "private"]
    assert wc.HIDDEN_SCHEMAS == tuple(hidden)
    for name in hidden:
        schema = BY_NAME[name]
        assert schema.layer == name.split("_")[0]
        assert schema.discoverable is False
        assert schema.access in ("hidden", "owner_only")
    assert BY_NAME["private"].access == "owner_only"
    for schema in SCHEMAS:
        if schema.layer in wc.HIDDEN_LAYERS:
            assert schema.discoverable is False, schema.name
            assert schema.access != "agents", schema.name
        if schema.discoverable:
            assert schema.access == "agents" and schema.layer in wc.DATA_LAYERS, schema.name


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
    assert len(targets) >= 15
    for schema, enabled in targets.items():
        if not enabled and schema not in BY_NAME:
            continue  # a disabled mirror that never created its schema
        assert schema in BY_NAME, f"Sling writes {schema!r}; declare it in warehouse_catalog.json"
        entry = BY_NAME[schema]
        assert entry.source == "sling", schema
        assert entry.status == ("live" if enabled else "frozen"), schema
        assert schema.startswith("base_"), schema
    # A live Sling schema needs its config; a frozen one may have none left (its
    # program moved to Orchard and the native Orchard sync copies it elsewhere).
    declared = {s.name for s in SCHEMAS if s.source == "sling" and s.status == "live" and s.exists_after_phase2}
    assert declared <= set(targets), declared - set(targets)


def test_no_sling_program_reads_an_orchard_database():
    """The native Orchard sync copies every Orchard program database; Sling keeps
    only the programs hosted elsewhere (no ``*_K8S_URL`` connection)."""
    for path in sorted((SLING_DIR / "programs").glob("*.py")):
        text = path.read_text()
        assert "_K8S_URL" not in text, path.name
        for schema in _SLING_OBJECT_RE.findall(text):
            assert not schema.startswith("base_orchard_"), (path.name, schema)


def test_orchard_and_external_counts():
    """Classified by each program's production host on 2026-12-09; the Orchard
    mirrors moved to the native Orchard sync in 2026-12."""
    live_sling = [s for s in SCHEMAS if s.source == "sling" and s.status == "live"]
    assert {s.source_host for s in live_sling} == {"external"}
    live_targets = {schema for schema, enabled in _sling_targets().items() if enabled}
    assert {s.name for s in live_sling} == live_targets
    assert {f"base_{n}" for n in (
        "hcb", "hackatime", "hackatime_legacy", "auth", "stardance", "stardance_ahoy", "siege",
    )} <= live_targets
    assert not set(COOLIFY_TO_ORCHARD) & live_targets
    former_orchard = sorted(
        s.name for s in SCHEMAS if wc.loaded_by_in_phase2(s) == "sling" and s.source_host == "orchard"
    )
    assert len(former_orchard) == 44
    assert {f"base_orchard_{n}" for n in (
        "ari", "attend", "club_shop", "club_starter_grant", "crescent", "fallen", "flavortown",
        "flavortown_ahoy", "haggle", "haven", "haven_booking", "terra", "theseus", "thirdspace",
    )} <= set(former_orchard)


def test_programs_moved_from_coolify_to_orchard():
    """Summer of Making, Forge, Joe and Blueprint moved from Coolify to Orchard on
    2026-12-15, Stasis on 2026-12-17, and Fallout's database syncs from Orchard
    too. Their Sling copies stay, frozen, for history; the native Orchard
    sync writes the base_orchard_* schema its discovery names, and dbt reads that."""
    import yaml

    from orpheus_engine.defs.orchard_sync import config as orchard_config

    family = next(
        f for f in wc.dynamic_schema_families() if f.prefix == orchard_config.ORCHARD_TARGET_PREFIX
    )
    targets = _sling_targets()
    for old, new in COOLIFY_TO_ORCHARD.items():
        entry = BY_NAME[old]
        assert (entry.source, entry.status, entry.source_host) == ("sling", "frozen", "external"), old
        assert new in entry.comment, old
        assert old not in targets, f"a Sling config still writes {old}"
        # A dynamic schema of the Orchard family, not declared one by one.
        assert family.owns(new) and new not in BY_NAME and new not in PINNED, new
    sources = {}
    for path in sorted((DBT_MODELS / "sources").glob("*.yml")):
        for source in yaml.safe_load(path.read_text()).get("sources") or []:
            sources[source["name"]] = source
    assert sources["blueprint"]["schema"] == "base_orchard_blueprint"
    assert sources["summer_of_making_2025"]["schema"] == "base_orchard_summer_of_making"
    assert sources["stasis"]["schema"] == "base_orchard_stasis"
    assert sources["fallout"]["schema"] == "base_orchard_fallout"
    for name in ("blueprint", "summer_of_making_2025", "stasis", "fallout"):
        for table in sources[name]["tables"]:
            assert table["meta"]["dagster"]["deps"] == ["orchard_data_sync"], (name, table["name"])
    for path in DBT_MODELS.rglob("*"):
        if path.suffix not in (".sql", ".yml"):
            continue
        # Comments may name a frozen copy; no model or source reads one.
        code = "\n".join(line.split("--")[0].split("#")[0] for line in path.read_text().splitlines())
        for old in COOLIFY_TO_ORCHARD:
            assert not re.search(rf"\b{old}\b", code), (path.name, old)


def test_pinned_orchard_schemas():
    """Orchard databases whose schema keeps the name its Sling mirror wrote
    (dynamic_schemas pinned_schemas); the native Orchard sync loads them there."""
    from orpheus_engine.defs.orchard_sync import config as orchard_config
    from orpheus_engine.defs.orchard_sync.cli import load_pinned_orchard_schemas
    from orpheus_engine.defs.orchard_sync.sling_migration import SLING_MIRRORS

    family = next(
        f for f in wc.dynamic_schema_families() if f.prefix == orchard_config.ORCHARD_TARGET_PREFIX
    )
    pins = family.pinned_schemas
    assert len(pins) == 44
    ids = [p.source_id for p in pins]
    names = [p.schema for p in pins]
    assert len(set(ids)) == len(ids) and len(set(names)) == len(names)
    assert names == sorted(names)
    for pin in pins:
        assert re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", pin.source_id), pin
        assert family.owns(pin.schema) and len(pin.schema.encode()) <= wc.MAX_IDENTIFIER_BYTES, pin
        assert pin.replaced == "sling" and pin.comment, pin
        entry = BY_NAME[pin.schema]
        assert entry.source == "dagster" and entry.status == "live" and entry.layer == "base", pin
        assert entry.source_host == "orchard" and entry.previous_name, pin
    assert load_pinned_orchard_schemas() == {p.source_id: p.schema for p in pins}
    # The migration spec covers exactly the pinned schemas.
    assert set(SLING_MIRRORS) == set(names)


def _dlt_datasets() -> set[str]:
    datasets = set()
    for path in (REPO_ROOT / "orpheus_engine").rglob("*.py"):
        text = path.read_text()
        for call in re.finditer(r"= create_airtable_sync_assets\((.*?)\n\)", text, re.S):
            body = call.group(1)
            override = re.search(r'warehouse_dataset_name="([a-z0-9_]+)"', body)
            base = re.search(r'base_name="([a-z0-9_]+)"', body)
            datasets.add(override.group(1) if override else f"base_airtable_{base.group(1)}")
        datasets.update(re.findall(r'dataset_name\s*=\s*"([a-z0-9_]+)"', text))
    return datasets


def test_every_dlt_dataset_is_declared_and_its_old_staging_schema_is_dropped():
    datasets = _dlt_datasets()
    # Only Loops is still loaded by dlt; the per-base Airtable dlt loads were
    # retired in 2026-12 (their schemas are pinned to the native Airtable sync).
    assert datasets == {"base_loops"}, sorted(datasets)
    live_dlt = {s.name for s in SCHEMAS if s.source == "dlt" and s.status == "live"}
    assert live_dlt == datasets, live_dlt ^ datasets
    phase2_dlt = {s.name for s in SCHEMAS if wc.loaded_by_in_phase2(s) == "dlt" and s.status == "live"}
    assert phase2_dlt - datasets == {p for p in PINNED if wc.loaded_by_in_phase2(BY_NAME[p]) == "dlt"}
    for dataset in phase2_dlt:
        entry = BY_NAME[dataset]
        if entry.previous_name is not None:
            staging = BY_NAME[f"{entry.previous_name}_staging"]
            assert staging.status == "drop_phase1" and staging.layer == "ops", dataset
    dropped_staging = {s.name for s in SCHEMAS if s.name.endswith("_staging")}
    assert dropped_staging == {
        f"{BY_NAME[d].previous_name}_staging" for d in phase2_dlt if BY_NAME[d].previous_name is not None
    }


def test_pinned_airtable_schemas():
    """Bases whose schema keeps the name a dlt load or Fivetran gave it before the
    native Airtable sync took it over (dynamic_schemas pinned_schemas)."""
    from orpheus_engine.defs.airtable_sync import engine

    family = next(f for f in wc.dynamic_schema_families() if f.prefix == engine.AIRTABLE_TARGET_PREFIX)
    pins = family.pinned_schemas
    ids = [p.source_id for p in pins]
    names = [p.schema for p in pins]
    assert len(set(ids)) == len(ids) and len(set(names)) == len(names)
    assert names == sorted(names)
    # The 24 bases the 2026-12 migration took over from dlt and Fivetran.
    migrated = [p for p in pins if p.replaced]
    assert len(migrated) == 24
    for pin in pins:
        assert re.fullmatch(r"app[A-Za-z0-9]{14}", pin.source_id), pin
        assert family.owns(pin.schema) and len(pin.schema.encode()) <= wc.MAX_IDENTIFIER_BYTES, pin
        assert pin.schema not in engine.RESERVED_AIRTABLE_SCHEMAS, pin
        assert pin.replaced in ("", "dlt", "fivetran") and pin.comment, pin
        if pin.replaced:
            # Listed under schemas for its history, now owned by the native sync.
            entry = BY_NAME[pin.schema]
            assert entry.source == "dagster" and entry.status == "live" and entry.layer == "base", pin
        else:
            # Pinned from the start (dashbored): the dynamic family alone declares it.
            assert pin.schema not in BY_NAME, pin
    ids = [p.source_id for p in migrated]
    names = [p.schema for p in migrated]
    assert engine.load_pinned_airtable_schemas() == {p.source_id: p.schema for p in pins}
    # No pinned schema counts as dlt- or Fivetran-managed any more.
    assert not (engine.load_dlt_managed_airtable_schemas() & set(names))
    assert engine.load_dlt_managed_airtable_schemas() == {"base_airtable_program_engagements"}


def _dbt_schemas() -> set[str]:
    found = set()
    for path in DBT_MODELS.rglob("*.sql"):
        found.update(re.findall(r"schema\s*=\s*['\"]([a-z0-9_]+)['\"]", path.read_text()))
    return found


def test_every_dbt_schema_is_declared():
    """dbt builds each model's table in derived_<domain> (macros/generate_schema_name.sql)
    and its view in marts_<domain> (macros/mart_views.sql); both are declared."""
    dbt_schemas = _dbt_schemas()
    assert dbt_schemas
    for schema in dbt_schemas:
        domain = schema.removesuffix("_analytics")
        derived = BY_NAME.get(f"derived_{domain}")
        assert derived is not None, f"dbt builds derived_{domain}; declare it"
        assert (derived.source, derived.layer, derived.dbt_schema) == ("dbt", "derived", schema)
        assert derived.status == "new_phase3" and derived.discoverable and derived.access == "agents"
        marts = BY_NAME.get(f"marts_{domain}")
        assert marts is not None, f"dbt publishes views in marts_{domain}; declare it"
        assert (marts.source, marts.layer, marts.status, marts.dbt_schema) == ("dbt", "marts", "live", schema)
        assert marts.domain == derived.domain
        assert f"derived_{domain}" in marts.comment and f"marts_{domain}" in derived.comment
    live = {s.dbt_schema for s in SCHEMAS if s.source == "dbt" and s.status == "live"}
    assert live == dbt_schemas, live ^ dbt_schemas
    derived = {s.dbt_schema for s in SCHEMAS if s.layer == "derived"}
    assert derived == dbt_schemas, derived ^ dbt_schemas
    assert [(d, m) for _, d, m in wc.derived_marts_pairs()] == sorted(
        (f"derived_{s.removesuffix('_analytics')}", f"marts_{s.removesuffix('_analytics')}") for s in dbt_schemas
    )


def test_layers_match_the_personal_data_warehouse_and_hcb_crm():
    """base_* -> derived_* -> marts_*, and the same hidden schemas."""
    assert wc.DATA_LAYERS == ("base", "derived", "marts")
    assert list(DOCUMENT["layers"])[:3] == ["base", "derived", "marts"]
    assert set(wc.DATA_LAYERS).isdisjoint(wc.HIDDEN_LAYERS)
    layers = {s.layer for s in SCHEMAS if s.discoverable}
    assert layers == set(wc.DATA_LAYERS)
    macro = (REPO_ROOT / "orpheus_engine_dbt" / "macros" / "generate_schema_name.sql").read_text()
    assert "derived_{{ dbt_schema_domain(custom_schema_name) }}" in macro
    project = (REPO_ROOT / "orpheus_engine_dbt" / "dbt_project.yml").read_text()
    assert "{{ publish_mart_view() }}" in project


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
    assert {"base_quickbooks", "private", "ops", "marts_ops", "base_loops", "base_slack"} <= set(found)
    for name, path in found.items():
        assert name in BY_NAME, f"{path} uses schema {name!r}; declare it in warehouse_catalog.json"
        assert BY_NAME[name].exists_after_phase2, f"{path} still uses dropped schema {name!r}"


def test_dynamic_schema_families_match_the_native_syncs():
    """The native Airtable and Orchard syncs name their schemas at run time; the
    catalog declares each family by prefix and the state tables that list them."""
    from orpheus_engine.defs.airtable_sync import engine as airtable_engine
    from orpheus_engine.defs.orchard_sync import approvals as orchard_approvals
    from orpheus_engine.defs.orchard_sync import config as orchard_config
    from orpheus_engine.defs.orchard_sync import state as orchard_state

    families = {f.prefix: f for f in wc.dynamic_schema_families()}
    assert set(families) == {airtable_engine.AIRTABLE_TARGET_PREFIX, orchard_config.ORCHARD_TARGET_PREFIX}

    airtable = families[airtable_engine.AIRTABLE_TARGET_PREFIX]
    assert [(r.table, r.column) for r in airtable.registries] == [
        (airtable_engine.SYNC_STATE_TABLE, "target_schema"),
    ]
    orchard = families[orchard_config.ORCHARD_TARGET_PREFIX]
    assert [(r.table, r.column) for r in orchard.registries] == [
        (orchard_state.DB_STATE_TABLE, "target_schema"),
        (orchard_approvals.TABLE_STATUS_TABLE, "target_schema"),
    ]
    assert orchard.source_host == "orchard"
    for family in families.values():
        assert (family.layer, family.source, family.access, family.discoverable) == (
            "base", "dagster", "agents", True,
        )
        assert family.comment and "marts_ops.mirror_freshness" in family.comment
        for registry in family.registries:
            # Registries live in the hidden ops schema, which the catalog declares.
            assert registry.table.split(".")[0] in DOCUMENT["hidden_schemas"]
        assert family.owns(f"{family.prefix}example")
        assert not family.owns(family.prefix)
        assert not family.owns(f"x{family.prefix}example")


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
    assert len(renames) == 119
    assert renames["hcb"] == "base_hcb"
    assert renames["flavortown"] == "base_orchard_flavortown"
    assert renames["public_unified_analytics"] == "marts_unified"
    for kept in ("finance_2026", "public", "ops", "private", "internal", "warehouse_metadata"):
        assert kept not in renames
    assert not set(renames) & set(wc.phase1_dropped_schemas())
    # Every schema that exists before Phase 2 is renamed, kept or split: none is lost.
    before = {s.phase1_name for s in SCHEMAS if s.status not in ("drop_phase1", "new_phase2", "new_phase3")}
    kept = {s.name for s in SCHEMAS if s.exists_after_phase2 and s.previous_name is None
            and s.status not in ("new_phase2", "new_phase3")}
    assert before == set(renames) | kept | {"warehouse_metadata"}


def _python_strings_and_comments(text: str) -> list[tuple[int, str]]:
    kinds = {tokenize.STRING, tokenize.COMMENT}
    if hasattr(tokenize, "FSTRING_MIDDLE"):
        kinds.add(tokenize.FSTRING_MIDDLE)
    return [
        (tok.start[0], tok.string)
        for tok in tokenize.generate_tokens(io.StringIO(text).readline)
        if tok.type in kinds
    ]


def test_no_code_uses_a_previous_name():
    """Schema-qualified old names (old.table) are gone from the code, SQL and dbt sources."""
    old = sorted(set(wc.phase2_name_map()) | {"warehouse_metadata"}, key=len, reverse=True)
    qualified = re.compile(r'(?<![A-Za-z0-9_./@:-])(' + "|".join(old) + r')\.(?=[a-z_{"])(?!hackclub\.|com\b|so\b|us\b|py\b)')
    allowed = {
        # The cutover and Phase 1 scripts name the old schemas on purpose.
        "scripts/schema_reorg_cutover.py", "scripts/phase1_schema_prep.py",
        # warehouse-mcp's hints for queries that still use an old name, and their tests.
        "warehouse-mcp/schema_renames.py", "warehouse-mcp/test_schema_renames.py",
        "warehouse-mcp/test_db.py", "warehouse-mcp/test_query_tool.py",
    }
    offenders = []
    roots = [REPO_ROOT / "orpheus_engine", REPO_ROOT / "orpheus_engine_dbt" / "models",
             REPO_ROOT / "warehouse-mcp", REPO_ROOT / "scripts"]
    for root in roots:
        for path in root.rglob("*"):
            if path.suffix not in (".py", ".sql", ".yml") or {"dbt_packages", ".venv", "node_modules", "target"} & set(path.parts):
                continue
            rel = str(path.relative_to(REPO_ROOT))
            if rel in allowed:
                continue
            text = path.read_text()
            # In Python only strings and comments hold SQL and table names;
            # zoom.fetch_users or auth.store are variables.
            chunks = _python_strings_and_comments(text) if path.suffix == ".py" else [(1, text)]
            for start, chunk in chunks:
                for offset, line in enumerate(chunk.splitlines()):
                    if qualified.search(line):
                        offenders.append(f"{rel}:{start + offset}: {line.strip()[:100]}")
    for path in (REPO_ROOT / "orpheus_engine_dbt" / "models" / "sources").glob("*.yml"):
        for match in re.finditer(r"^\s*schema:\s*(\S+)", path.read_text(), re.M):
            if match.group(1) in old:
                offenders.append(f"{path.name}: schema {match.group(1)}")
    assert offenders == []
