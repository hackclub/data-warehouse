"""Hints for queries that use a schema name from before the Phase 2 rename.

The Phase 2 reorganisation renamed every schema to its layer name (``loops`` became
``base_loops``, ``public_hcb_analytics`` became ``marts_hcb``) and moved the
freshness views from ``warehouse_metadata`` to ``marts_ops``. Agents and saved
queries still use the old names, and PostgreSQL answers only
``relation "loops.audience" does not exist``. When a query fails that way,
rename_hint() names the current schema.

The maps below come from warehouse_catalog.json: each schema's ``previous_name``,
and ``phase2.relation_moves``. Hidden schemas (ops, ops_metabase_uploads, ...) are
left out, as the catalog tools leave them out. The Docker image is built from
warehouse-mcp/ alone and has no warehouse_catalog.json, so the maps are copied
here; test_schema_renames.py fails when they drift. To refresh them, run
``python3 warehouse-mcp/schema_renames.py`` from the repository root and paste
its output over the two maps.
"""

from __future__ import annotations

import re
from typing import Any, Iterable, Optional

# previous schema name -> current schema name(s)
SCHEMA_RENAMES: dict[str, tuple[str, ...]] = {
    "agh_fulfillment_zenventory": ("base_zenventory",),
    "airtable_analytics___program_engagements_appcgb6lccmzwkjzg": ("base_airtable_program_engagements",),
    "airtable_arcade__summer_24__app4kcwulfb02bv8q": ("base_airtable_arcade",),
    "airtable_athena_award": ("base_airtable_athena_award",),
    "airtable_audit_logs": ("base_airtable_audit_logs",),
    "airtable_campfire": ("base_airtable_campfire",),
    "airtable_campfire_flagship": ("base_airtable_campfire_flagship",),
    "airtable_counterspell_appdpwk5t93tsdg4r": ("base_airtable_counterspell",),
    "airtable_daydream": ("base_airtable_daydream",),
    "airtable_daydream_ops": ("base_airtable_daydream_ops",),
    "airtable_flavortown": ("base_airtable_flavortown",),
    "airtable_genesis": ("base_airtable_genesis",),
    "airtable_hack_club_scrapyard_appigkif7gbvisalg": ("base_airtable_scrapyard",),
    "airtable_hack_club_videos_db": ("base_airtable_hack_club_videos_db",),
    "airtable_high_seas___ysws_apptenfycuiyfgcr6": ("base_airtable_high_seas",),
    "airtable_highway": ("base_airtable_highway",),
    "airtable_juice_appfnfjafslg23jlt": ("base_airtable_juice",),
    "airtable_milkyway": ("base_airtable_milkyway",),
    "airtable_mipmap": ("base_airtable_mipmap",),
    "airtable_neighborhood": ("base_airtable_neighborhood",),
    "airtable_raw_all_bases": ("base_airtable_raw_all_bases",),
    "airtable_shipwrecked": ("base_airtable_shipwrecked",),
    "airtable_shredder": ("base_airtable_shredder",),
    "airtable_slack_nps": ("base_airtable_slack_nps",),
    "airtable_sleepover": ("base_airtable_sleepover",),
    "airtable_snowglobe": ("base_airtable_snowglobe",),
    "airtable_unified_ysws_projects_db": ("base_airtable_unified_ysws_projects_db",),
    "airtable_users": ("base_airtable_users",),
    "airtable_wrangler": ("base_airtable_wrangler",),
    "ari": ("base_orchard_ari",),
    "atlantis": ("base_orchard_atlantis",),
    "attend": ("base_orchard_attend",),
    "auth": ("base_auth",),
    "beest": ("base_beest",),
    "blueprint": ("base_blueprint",),
    "carnival": ("base_carnival",),
    "club_shop": ("base_orchard_club_shop",),
    "club_starter_grant": ("base_orchard_club_starter_grant",),
    "construct": ("base_construct",),
    "contd": ("base_orchard_contd",),
    "coral": ("base_orchard_coral",),
    "crescent": ("base_orchard_crescent",),
    "cubed": ("base_orchard_cubed",),
    "dyad": ("base_orchard_dyad",),
    "embassy": ("base_orchard_embassy",),
    "expedition": ("base_orchard_expedition",),
    "explorables": ("base_orchard_explorables",),
    "fabricate": ("base_orchard_fabricate",),
    "facebook_pages": ("base_facebook_pages",),
    "fallen": ("base_orchard_fallen",),
    "fallout": ("base_fallout",),
    "fillout": ("base_fillout",),
    "flavortown": ("base_orchard_flavortown",),
    "flavortown_ahoy": ("base_orchard_flavortown_ahoy",),
    "forge": ("base_forge",),
    "fraud_joe": ("base_fraud_joe",),
    "google_sheets_influencer_payments_ledger": ("base_influencer_payments_sheets",),
    "grandma": ("base_orchard_grandma",),
    "hack_club_the_game": ("base_hack_club_the_game",),
    "hackatime": ("base_hackatime",),
    "hackatime_legacy": ("base_hackatime_legacy",),
    "haggle": ("base_orchard_haggle",),
    "half_life": ("base_orchard_half_life",),
    "haven": ("base_orchard_haven",),
    "haven_booking": ("base_orchard_haven_booking",),
    "hcb": ("base_hcb",),
    "hcer_public_github_data": ("base_hcer_public_github_data",),
    "highway_github": ("base_highway_github",),
    "horizons": ("base_orchard_horizons",),
    "instagram_business": ("base_instagram_business",),
    "jame_gam": ("base_orchard_jame_gam",),
    "journey": ("base_journey",),
    "loops": ("base_loops",),
    "macondo": ("base_orchard_macondo",),
    "midnight": ("base_orchard_midnight",),
    "mipmap": ("base_orchard_mipmap",),
    "moonshot": ("base_moonshot",),
    "offtrack": ("base_offtrack",),
    "out_to_c": ("base_orchard_out_to_c",),
    "phantom": ("base_orchard_phantom",),
    "pixl": ("base_orchard_pixl",),
    "player_two": ("base_orchard_player_two",),
    "playground": ("base_orchard_playground",),
    "public_finance_2026_analytics": ("marts_finance_2026",),
    "public_gdpr_analytics": ("marts_gdpr",),
    "public_hackatime_analytics": ("marts_hackatime",),
    "public_hackatime_legacy_analytics": ("marts_hackatime_legacy",),
    "public_hcb_analytics": ("marts_hcb",),
    "public_hcb_ysws_true_spend_analytics": ("marts_hcb_ysws_true_spend",),
    "public_infra_ticketing_analytics": ("marts_infra_ticketing",),
    "public_moderation_analytics": ("marts_moderation",),
    "public_spring_2026_analytics": ("marts_spring_2026",),
    "public_stardance_analytics": ("marts_stardance",),
    "public_summer_2026_analytics": ("marts_summer_2026",),
    "public_unified_analytics": ("marts_unified",),
    "quickbooks": ("base_quickbooks",),
    "save_point": ("base_orchard_save_point",),
    "scare": ("base_orchard_scare",),
    "scraps": ("base_orchard_scraps",),
    "shipwrecked_the_bay": ("base_shipwrecked_the_bay",),
    "shrink": ("base_orchard_shrink",),
    "siege": ("base_siege",),
    "slack": ("base_slack",),
    "stack": ("base_stack",),
    "stardance": ("base_stardance",),
    "stardance_ahoy": ("base_stardance_ahoy",),
    "stasis": ("base_stasis",),
    "stern": ("base_orchard_stern",),
    "summer_of_making_2025": ("base_summer_of_making_2025",),
    "taiyaki": ("base_orchard_taiyaki",),
    "terra": ("base_orchard_terra",),
    "theseus": ("base_orchard_theseus",),
    "thirdspace": ("base_orchard_thirdspace",),
    "three_am": ("base_orchard_three_am",),
    "trmnt": ("base_orchard_trmnt",),
    "warehouse_metadata": ("marts_ops",),
    "wrong_tool": ("base_orchard_wrong_tool",),
    "youtube_analytics": ("base_youtube_analytics",),
    "zoom": ("base_zoom",),
}

# previous schema.relation -> current schema.relation (phase2.relation_moves)
RELATION_MOVES: dict[str, str] = {
    "warehouse_metadata.asset_freshness": "marts_ops.asset_freshness",
    "warehouse_metadata.mirror_freshness": "marts_ops.mirror_freshness",
}

# SQLSTATEs for a missing relation (42P01 undefined_table) or schema
# (3F000 invalid_schema_name).
MISSING_OBJECT_SQLSTATES = frozenset({"42P01", "3F000"})


def build_maps(catalog: dict[str, Any]) -> tuple[dict[str, tuple[str, ...]], dict[str, str]]:
    """SCHEMA_RENAMES and RELATION_MOVES as warehouse_catalog.json defines them."""
    hidden = set(catalog.get("hidden_schemas", ()))
    visible = {
        entry["name"]
        for entry in catalog["schemas"]
        if entry.get("discoverable", True) and entry["name"] not in hidden
    }
    renames: dict[str, set[str]] = {}
    for entry in catalog["schemas"]:
        previous = entry.get("previous_name")
        if previous and entry["name"] in visible and previous != entry["name"]:
            renames.setdefault(previous, set()).add(entry["name"])
    moves: dict[str, str] = {}
    for move in catalog.get("phase2", {}).get("relation_moves", ()):
        old_schema, _, relation = move["from"].partition(".")
        if move["to"] not in visible:
            continue
        moves[move["from"]] = f"{move['to']}.{relation}"
        renames.setdefault(old_schema, set()).add(move["to"])
    return (
        {old: tuple(sorted(new)) for old, new in sorted(renames.items())},
        dict(sorted(moves.items())),
    )


_RELATION_IN_MESSAGE = re.compile(r'relation "([^"]+)" does not exist')
_SCHEMA_IN_MESSAGE = re.compile(r'schema "([^"]+)" does not exist')


def _referenced_names(message: str) -> Iterable[tuple[str, Optional[str]]]:
    """(schema, relation or None) pairs a PostgreSQL error message names.

    Only the message counts: scanning the query would mistake table aliases
    (``hcb.id``) for schemas.
    """
    match = _RELATION_IN_MESSAGE.search(message)
    if match:
        schema, dot, relation = match.group(1).rpartition(".")
        if dot:
            yield schema.split(".")[-1].lower(), relation.lower()
    match = _SCHEMA_IN_MESSAGE.search(message)
    if match:
        yield match.group(1).lower(), None


def rename_hint(sqlstate: Optional[str], message: Optional[str]) -> Optional[str]:
    """A hint naming the current schema when a query used a pre-Phase-2 name, else None."""
    if sqlstate not in MISSING_OBJECT_SQLSTATES:
        return None
    hints: list[str] = []
    seen: set[str] = set()
    for schema, relation in _referenced_names(message or ""):
        if schema not in SCHEMA_RENAMES:
            continue
        qualified = f"{schema}.{relation}" if relation else schema
        if qualified in seen:
            continue
        seen.add(qualified)
        moved = RELATION_MOVES.get(qualified) if relation else None
        if moved:
            hints.append(f"{qualified} moved to {moved} in the Phase 2 schema rename.")
            continue
        current = SCHEMA_RENAMES[schema]
        if len(current) == 1:
            target = current[0]
            use = f"{target}.{relation}" if relation else target
            hints.append(
                f'Schema "{schema}" was renamed to "{target}" in the Phase 2 schema rename;'
                f" use {use}."
            )
        else:
            hints.append(
                f'Schema "{schema}" was split in the Phase 2 schema rename; its tables are now in '
                + ", ".join(current) + "."
            )
    if not hints:
        return None
    return "Hint: " + " ".join(dict.fromkeys(hints))


if __name__ == "__main__":  # pragma: no cover - maintenance helper
    import json
    from pathlib import Path

    catalog_path = Path(__file__).resolve().parents[1] / "warehouse_catalog.json"
    renames, moves = build_maps(json.loads(catalog_path.read_text(encoding="utf-8")))
    print("SCHEMA_RENAMES: dict[str, tuple[str, ...]] = {")
    for old, new in renames.items():
        print(f"    {old!r}: {new!r},".replace("'", '"'))
    print("}")
    print("RELATION_MOVES: dict[str, str] = {")
    for old, new in moves.items():
        print(f"    {old!r}: {new!r},".replace("'", '"'))
    print("}")
