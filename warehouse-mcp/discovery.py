"""Ranking and formatting for the catalog tools (list_schemas, list_tables, search_catalog).

Everything here is pure: db.py reads the catalog, server.py calls these to turn
rows into short replies. Keeping it apart lets the tests cover the ranking with
no database.

Schema ranking. The warehouse has over two thousand schemas, most of them one per
Airtable base or Orchard program database, made automatically by airtable_sync and
orchard_sync. A search such as 'hcb' or 'ysws' matches dozens of them, plus dated
copies, temp bases and demos. So matches are ranked by tier, then by how well the
name matches:

0. mart: marts_* (modelled, prefer these)
1. derived: derived_* (the tables dbt builds; each marts_* view reads one)
2. core source: any other base_* or curated schema, i.e. one declared in
   warehouse_catalog.json. Inside the per-base namespaces (base_airtable_*,
   base_orchard_*) the catalog's own schemas (CATALOG_SCHEMAS) are labelled
   [canonical source], even when a native sync has replaced the catalog's schema
   comment with its fixed one (base_airtable_unified_ysws_projects_db). A schema
   in those namespaces that the catalog does not declare is told apart by its
   comment: the syncs write a fixed comment (AUTO_SYNC_COMMENT_MARKERS); any
   other comment counts as curated.
3. per-base / per-program sync, or another schema
4. secondary: a dated, temp, copy, test, demo, staging or deprecated schema, by
   name, or an orphaned Orchard copy that needs review (superseded.py)
5. not synced: an Orchard target schema with no tables in the warehouse
6. superseded: a frozen copy of an Orchard database that now syncs into another
   schema (superseded.py). list_schemas and search_catalog leave these out
   unless asked, and name the schema to use instead. A schema another one
   replaced (SUPERSEDED_SCHEMAS, e.g. the timeline experiment) ranks here too,
   but is still listed and searched.

search_catalog treats a search that is a schema's name, less its layer prefix
('timeline' for marts_timeline), as a name match for that schema's tables.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

# The schema comments airtable_sync and orchard_sync write on schemas they create
# (orpheus_engine/defs/airtable_sync/engine.py, orpheus_engine/defs/orchard_sync/engine.py).
# A schema in a per-base namespace without one of these was declared in
# warehouse_catalog.json, which is how a curated schema is told apart.
AUTO_SYNC_COMMENT_MARKERS = {
    "), synced by airtable_sync.": "per-base sync",
    ", managed by orchard_sync (": "per-program sync",
}

COLLAPSED_PREFIXES = ("base_orchard_", "base_airtable_")

# The base_airtable_* and base_orchard_* schemas warehouse_catalog.json declares:
# the pinned schema for a base or program, among the hundreds the syncs create.
# The Docker image is built from warehouse-mcp/ alone and has no
# warehouse_catalog.json, so the names are copied here; test_list_schemas.py fails
# when they drift. To refresh them, run ``python3 warehouse-mcp/discovery.py`` from
# the repository root and paste its output over this set.
CATALOG_SCHEMAS: frozenset[str] = frozenset({
    "base_airtable_arcade",
    "base_airtable_athena_award",
    "base_airtable_audit_logs",
    "base_airtable_campfire",
    "base_airtable_campfire_flagship",
    "base_airtable_counterspell",
    "base_airtable_daydream",
    "base_airtable_daydream_ops",
    "base_airtable_flavortown",
    "base_airtable_genesis",
    "base_airtable_hack_club_videos_db",
    "base_airtable_high_seas",
    "base_airtable_highway",
    "base_airtable_juice",
    "base_airtable_milkyway",
    "base_airtable_mipmap",
    "base_airtable_neighborhood",
    "base_airtable_program_engagements",
    "base_airtable_raw_all_bases",
    "base_airtable_scrapyard",
    "base_airtable_shipwrecked",
    "base_airtable_shredder",
    "base_airtable_slack_nps",
    "base_airtable_sleepover",
    "base_airtable_snowglobe",
    "base_airtable_unified_ysws_projects_db",
    "base_airtable_users",
    "base_airtable_wrangler",
    "base_orchard_ari",
    "base_orchard_atlantis",
    "base_orchard_attend",
    "base_orchard_club_shop",
    "base_orchard_club_starter_grant",
    "base_orchard_contd",
    "base_orchard_coral",
    "base_orchard_crescent",
    "base_orchard_cubed",
    "base_orchard_dyad",
    "base_orchard_embassy",
    "base_orchard_expedition",
    "base_orchard_explorables",
    "base_orchard_fabricate",
    "base_orchard_fallen",
    "base_orchard_flavortown",
    "base_orchard_flavortown_ahoy",
    "base_orchard_grandma",
    "base_orchard_haggle",
    "base_orchard_half_life",
    "base_orchard_haven",
    "base_orchard_haven_booking",
    "base_orchard_horizons",
    "base_orchard_jame_gam",
    "base_orchard_macondo",
    "base_orchard_midnight",
    "base_orchard_mipmap",
    "base_orchard_out_to_c",
    "base_orchard_phantom",
    "base_orchard_pixl",
    "base_orchard_player_two",
    "base_orchard_playground",
    "base_orchard_save_point",
    "base_orchard_scare",
    "base_orchard_scraps",
    "base_orchard_shrink",
    "base_orchard_stern",
    "base_orchard_taiyaki",
    "base_orchard_terra",
    "base_orchard_theseus",
    "base_orchard_thirdspace",
    "base_orchard_three_am",
    "base_orchard_trmnt",
    "base_orchard_wrong_tool",
})
CANONICAL_LABEL = "canonical source"


def build_catalog_schemas(catalog: dict) -> frozenset[str]:
    """CATALOG_SCHEMAS as warehouse_catalog.json defines them.

    Every visible (discoverable, not hidden) schema in a per-base namespace that is
    not being dropped.
    """
    hidden = set(catalog.get("hidden_schemas", ()))
    return frozenset(
        entry["name"]
        for entry in catalog["schemas"]
        if entry["name"].lower().startswith(COLLAPSED_PREFIXES)
        and entry.get("discoverable", True)
        and entry["name"] not in hidden
        and not str(entry.get("status", "")).startswith("drop_")
    )
LAYER_PREFIXES = ("base_orchard_", "base_airtable_", "marts_", "derived_", "base_")

TIER_MART = 0
TIER_DERIVED = 1
TIER_CORE = 2
TIER_SYNCED = 3
TIER_SECONDARY = 4
TIER_NOT_SYNCED = 5
TIER_SUPERSEDED = 6

# Name words that mark a schema as a secondary copy, and the label each gets.
SECONDARY_WORDS = {
    "temp": "temp", "tmp": "temp", "scratch": "temp",
    "copy": "copy", "duplicate": "copy", "backup": "copy", "bak": "copy",
    "archive": "archive", "archived": "archive", "old": "archive",
    "deprecated": "deprecated", "depricated": "deprecated", "legacy": "deprecated",
    "test": "test", "tests": "test", "testing": "test", "sandbox": "test",
    "loadtest": "test", "dev": "dev", "staging": "staging",
    "demo": "demo", "sample": "demo",
}
# Words that mark a kept-for-history schema, not a copy. The catalog's own
# schemas use them (marts_hackatime_legacy, base_hackatime_legacy are live), so
# they demote only the per-base and per-program syncs, never a mart or a core
# source.
HISTORY_WORDS = frozenset({"archive", "archived", "old", "legacy"})
MONTHS = frozenset({
    "january", "february", "march", "april", "may", "june", "july", "august",
    "september", "october", "november", "december",
    "jan", "feb", "mar", "apr", "jun", "jul", "aug", "sep", "sept", "oct", "nov", "dec",
})

# A dlt load writes these bookkeeping tables in every dataset, and these columns in
# every table. They are hidden unless the caller asks for them.
DLT_INTERNAL_TABLE_PREFIX = "_dlt_"
DLT_COLUMNS = frozenset({"_dlt_id", "_dlt_load_id", "_dlt_parent_id", "_dlt_list_idx", "_dlt_root_id"})

DESCRIPTION_MAX_CHARS = 110


@dataclass(frozen=True)
class SchemaEntry:
    """One schema as list_schemas sees it."""

    name: str
    description: Optional[str] = None
    # For an Orchard target schema with no tables in the warehouse: table count per
    # sync_status from ops.orchard_sync_table_status. None for a real schema.
    unmaterialized: Optional[dict] = field(default=None, compare=False)
    # For an orphaned Orchard copy: its superseded.OrphanSchema verdict.
    orphan: Optional[Any] = field(default=None, compare=False)

    @property
    def all_excluded(self) -> bool:
        """An unmaterialized schema whose every source table is excluded from sync."""
        return bool(self.unmaterialized) and set(self.unmaterialized) == {"excluded"}

    @property
    def superseded(self) -> bool:
        """A frozen copy of an Orchard database that now syncs into another schema."""
        return bool(self.orphan is not None and self.orphan.superseded)


# Schemas (less their layer prefix) another schema replaced: they rank last, as
# superseded, but are not dropped from listings or searches.
SUPERSEDED_SCHEMAS = {
    "one_off_timeline_experiment": "marts_timeline",
}


def replaced_by(name: str) -> Optional[str]:
    """The schema that replaced ``name`` (SUPERSEDED_SCHEMAS), or None."""
    return SUPERSEDED_SCHEMAS.get(strip_layer_prefix(name))


def _tokens(name: str) -> list[str]:
    return [t for t in name.lower().split("_") if t]


def strip_layer_prefix(name: str) -> str:
    low = name.lower()
    for prefix in LAYER_PREFIXES:
        if low.startswith(prefix):
            return low[len(prefix):]
    return low


def secondary_reason(name: str, canonical: bool = False) -> Optional[str]:
    """Why a schema name reads as a secondary copy, or None.

    For a ``canonical`` schema (a mart or core source) the history words
    (HISTORY_WORDS) do not count.
    """
    tokens = _tokens(strip_layer_prefix(name))
    for i, token in enumerate(tokens):
        nxt = tokens[i + 1] if i + 1 < len(tokens) else ""
        if token in MONTHS and nxt[:1].isdigit():
            return "dated copy"
        if re.fullmatch(r"(19|20)\d{2}", token) and re.fullmatch(r"\d{1,2}", nxt):
            return "dated copy"
        if re.fullmatch(r"(19|20)\d{6}", token):
            return "dated copy"
    for token in tokens:
        if token in SECONDARY_WORDS and not (canonical and token in HISTORY_WORDS):
            return SECONDARY_WORDS[token]
    return None


def _status_summary(counts: dict) -> str:
    order = ("syncing", "drift_paused", "pending_initial_review", "excluded", "error")
    keys = [k for k in order if k in counts] + sorted(k for k in counts if k not in order)
    return ", ".join(f"{k}={counts[k]}" for k in keys)


def classify_schema(entry: SchemaEntry) -> tuple[int, str]:
    """(tier, label) for a schema; a lower tier ranks first."""
    if entry.unmaterialized is not None:
        return TIER_NOT_SYNCED, f"not synced: {_status_summary(entry.unmaterialized)}"
    if entry.orphan is not None:
        if entry.superseded:
            return TIER_SUPERSEDED, f"superseded: use {entry.orphan.replacement}"
        return TIER_SECONDARY, "secondary: orphaned Orchard copy, needs review"
    replacement = replaced_by(entry.name)
    if replacement:
        return TIER_SUPERSEDED, f"superseded: use {replacement}"
    tier, label = _base_tier(entry)
    if label == CANONICAL_LABEL:
        # The catalog declares it: never a copy, whatever its name says.
        return tier, label
    reason = secondary_reason(entry.name, canonical=tier in (TIER_MART, TIER_DERIVED, TIER_CORE))
    if reason:
        return TIER_SECONDARY, f"secondary: {reason}"
    return tier, label


def _base_tier(entry: SchemaEntry) -> tuple[int, str]:
    """(tier, label) from the layer and comment alone, before any secondary demotion."""
    low = entry.name.lower()
    if low.startswith("marts_"):
        return TIER_MART, "mart"
    if low.startswith("derived_"):
        return TIER_DERIVED, "derived"
    if low.startswith(COLLAPSED_PREFIXES):
        if low in CATALOG_SCHEMAS:
            return TIER_CORE, CANONICAL_LABEL
        for marker, label in AUTO_SYNC_COMMENT_MARKERS.items():
            if entry.description and marker in entry.description:
                return TIER_SYNCED, label
        if not entry.description:
            return TIER_SYNCED, "per-base sync" if low.startswith("base_airtable_") else "per-program sync"
        return TIER_CORE, "core source"
    if low.startswith("base_"):
        return TIER_CORE, "core source"
    return TIER_SYNCED, "other"


def _search_words(search: str) -> list[str]:
    return [w for w in re.split(r"[\s_\-]+", search.lower()) if w]


def match_quality(entry: SchemaEntry, search: Optional[str]) -> Optional[tuple[int, int]]:
    """(description_only, quality) if ``entry`` matches ``search``, else None.

    quality: 0 the name (less its layer prefix) is the search, 1 a name word starts
    with it, 2 the name contains it. description_only is 1 when only the comment
    matches (every search word must appear in it).
    """
    if not search:
        return (0, 0)
    words = _search_words(search)
    if not words:
        return (0, 0)
    needle = "_".join(words)
    low = entry.name.lower()
    stripped = strip_layer_prefix(low)
    if needle in low:
        if stripped == needle or low == needle:
            return (0, 0)
        if f"_{stripped}".find(f"_{needle}") >= 0:
            return (0, 1)
        return (0, 2)
    description = (entry.description or "").lower()
    if description and all(w in description for w in words):
        return (1, 2)
    return None


def rank_schemas(
    entries: Iterable[SchemaEntry],
    prefix: Optional[str] = None,
    search: Optional[str] = None,
    include_excluded: bool = False,
    include_superseded: bool = False,
) -> tuple[list[SchemaEntry], list[SchemaEntry]]:
    """Filter and rank schemas: (ranked matches, hidden matches).

    ``prefix`` filters names, ``search`` names and comments (case-insensitive).
    Unmaterialized schemas whose every table is excluded are hidden unless
    ``include_excluded``, and superseded Orchard copies unless
    ``include_superseded``; they are returned second so the reply can count them.
    """
    keyed = []
    hidden = []
    low_prefix = prefix.lower() if prefix else None
    for entry in entries:
        if low_prefix and not entry.name.lower().startswith(low_prefix):
            continue
        quality = match_quality(entry, search)
        if quality is None:
            continue
        if (entry.all_excluded and not include_excluded) or (
            entry.superseded and not include_superseded
        ):
            hidden.append(entry)
            continue
        tier, _ = classify_schema(entry)
        keyed.append(((quality[0], tier, quality[1], entry.name.lower()), entry))
    keyed.sort(key=lambda pair: pair[0])
    return [entry for _, entry in keyed], hidden


def short_description(text: Optional[str], limit: int = DESCRIPTION_MAX_CHARS) -> str:
    """First line of a comment, cut to ``limit`` characters."""
    if not text:
        return ""
    line = " ".join(text.split())
    return line if len(line) <= limit else line[: limit - 1].rstrip() + "…"


def compact_description(description: Optional[str]) -> str:
    """A schema comment, shortened. The syncs' fixed comments keep only the base or program."""
    if not description:
        return ""
    airtable = "), synced by airtable_sync."
    if airtable in description:
        # "Airtable base <name> (<base id>), synced by airtable_sync." -> "Airtable base <name> (<base id>)"
        return short_description(description.split(airtable, 1)[0] + ")")
    if ", managed by orchard_sync (" in description and ":" in description:
        # "Orchard project <slug>: near-real-time mirror ..." -> "Orchard project <slug>"
        return short_description(description.split(":", 1)[0])
    return short_description(description)


def format_schema_line(entry: SchemaEntry) -> str:
    _, label = classify_schema(entry)
    line = f"  - {entry.name} [{label}]"
    if entry.orphan is not None and not entry.superseded:
        line += ": " + short_description("; ".join(entry.orphan.reasons), DESCRIPTION_MAX_CHARS)
        return line
    description = compact_description(entry.description)
    if description:
        line += f": {description}"
    return line


# --- Tables ---------------------------------------------------------------------


def format_count(n: Optional[float]) -> str:
    """Approximate row count from pg_class.reltuples: ~12, ~4.3k, ~1.2M; '?' if never analyzed."""
    if n is None or n < 0:
        return "?"
    n = int(n)
    if n < 1000:
        return f"~{n}"
    for size, suffix in ((1_000_000_000, "B"), (1_000_000, "M"), (1000, "k")):
        if n >= size:
            value = n / size
            text = f"{value:.1f}".rstrip("0").rstrip(".") if value < 10 else f"{value:.0f}"
            return f"~{text}{suffix}"
    return f"~{n}"  # unreachable


def dlt_parent(table_name: str, names: set[str]) -> Optional[str]:
    """The root table a dlt child table (``parent__child``) belongs to, if it exists here."""
    if "__" not in table_name:
        return None
    root = table_name.split("__", 1)[0]
    return root if root and root in names else None


def is_dlt_internal(table_name: str) -> bool:
    return table_name.startswith(DLT_INTERNAL_TABLE_PREFIX)


KIND_LABELS = {"r": "table", "p": "table", "v": "view", "m": "matview", "f": "foreign"}


def split_dlt_tables(tables: list[dict]) -> tuple[list[dict], dict[str, int], int, int]:
    """Split table rows into (shown, child counts by parent, hidden children, hidden _dlt_ tables)."""
    names = {t["table_name"] for t in tables}
    shown: list[dict] = []
    children: dict[str, int] = {}
    hidden_children = 0
    hidden_internal = 0
    for t in tables:
        name = t["table_name"]
        if is_dlt_internal(name):
            hidden_internal += 1
            continue
        parent = dlt_parent(name, names)
        if parent:
            children[parent] = children.get(parent, 0) + 1
            hidden_children += 1
            continue
        shown.append(t)
    return shown, children, hidden_children, hidden_internal


def format_table_line(row: dict, children: int = 0) -> str:
    """One table for list_tables: kind, approximate rows, column count, dlt children, comment."""
    kind = KIND_LABELS.get(row.get("kind"), row.get("kind") or "table")
    parts = [kind]
    if row.get("approx_rows") is not None:
        parts.append(f"{format_count(row['approx_rows'])} rows")
    parts.append(f"{row['column_count']} cols")
    if children:
        parts.append(f"+{children} dlt child table{'s' if children != 1 else ''}")
    line = f"  - {row['table_name']} ({', '.join(parts)})"
    description = short_description(row.get("description"))
    if description:
        line += f": {description}"
    return line


def format_tables_reply(
    schema_name: str,
    rows: list[dict],
    *,
    search: Optional[str],
    include_dlt: bool,
    offset: int,
    limit: int,
    fetch_capped: bool = False,
) -> tuple[str, int]:
    """The list_tables reply and the number of tables it shows.

    ``fetch_capped`` means the database stopped at its row cap, so the schema may
    have more tables (by name) than ``rows`` holds; the reply says so.
    """
    if search:
        low = search.lower()
        rows = [r for r in rows if low in r["table_name"].lower()]
    if include_dlt:
        shown_rows, children, hidden_children, hidden_internal = rows, {}, 0, 0
    else:
        # Among the matches: a child whose parent also matches is counted on it, a
        # child that matches alone is listed.
        shown_rows, children, hidden_children, hidden_internal = split_dlt_tables(rows)
    total = len(shown_rows)
    page = shown_rows[offset:offset + limit]
    where = f" matching search={search!r}" if search else ""

    if total == 0:
        lines = [f"No tables{where} in {schema_name}."]
    elif len(page) < total:
        lines = [f"Tables in {schema_name}{where} ({offset + 1}-{offset + len(page)} of {total}):"]
    else:
        lines = [f"Tables in {schema_name}{where} ({total}):"]
    lines.extend(format_table_line(r, children.get(r["table_name"], 0)) for r in page)

    notes = []
    if offset + len(page) < total:
        notes.append(f"More tables: use offset={offset + len(page)}.")
    if fetch_capped:
        notes.append(
            "The schema has too many tables to read at once: only the first ones by name "
            "were read, so this list and its counts may miss later ones. Use search_catalog(search='...', "
            f"schema_name='{schema_name}') to search the whole schema."
        )
    hidden = []
    if hidden_internal:
        hidden.append(f"{hidden_internal} _dlt_* bookkeeping table{'s' if hidden_internal != 1 else ''}")
    if hidden_children:
        hidden.append(
            f"{hidden_children} dlt child table{'s' if hidden_children != 1 else ''} "
            "(parent__child, counted on the parent)"
        )
    if hidden:
        notes.append(f"Hidden: {' and '.join(hidden)}. Pass include_dlt=true to list them.")
    if total:
        notes.append(
            "Row counts are estimates from table statistics (? = never analyzed); "
            "a marts_* view shows its derived_* table's. "
            f"Columns: list_columns(schema_name='{schema_name}', table_name='...', search='...'); "
            "sample rows: describe_schema."
        )
    if notes:
        lines.append("")
        lines.extend(notes)
    return "\n".join(lines), len(page)


# How a search_catalog row matched, best first (the ``quality`` column db.py returns).
# 0-2 are the name matches search_catalog has always made; 3 and 4 let an ordinary
# phrase find a table ("coding hours", "approved projects"). Every name match ranks
# ahead of every description match.
MATCH_EXACT = 0        # the name is the search (spaces read as underscores)
MATCH_WORD_START = 1   # a word of the name starts with it
MATCH_CONTAINS = 2     # the name contains it
MATCH_ALL_WORDS = 3    # a phrase search: the name contains each word, in any order or case
MATCH_DESCRIPTION = 4  # a word of the table or column comment starts with each word; the name does not match

# Words a phrase search ignores when matching words one by one ("hours per day").
SEARCH_STOPWORDS = frozenset({
    "a", "an", "and", "at", "by", "for", "from", "in", "is", "of", "on", "or", "per", "the", "to", "with",
})
# Endings cut off a search word so "projects" finds "project" and "hours" finds "hour".
# Words are matched as substrings, so the stem still finds the full word.
_STEM_SUFFIXES = ("ies", "ing", "es", "ed", "s")
_STEM_MIN_CHARS = 4


@dataclass(frozen=True)
class SearchTerms:
    """A search_catalog search, read as a name and as words.

    ``name``: the search lowercased, each run of spaces an underscore; matched as a
    substring of table and column names, the way search_catalog always has.
    ``words``: its words, stemmed, stopwords left out (unless that leaves none);
    when ``describe``, a word of a comment must start with each for a description
    match, and, when ``phrase``, a name must contain each for an all-words match.
    ``phrase``: the search has spaces, so it was typed as words, not an identifier.
    An identifier such as 'first_name' keeps its literal meaning and never matches
    'firstxname' word by word.
    ``describe``: the search has no underscore, and each word a letter or digit,
    so comments are searched too. A
    search with one ('_dlt', 'first_name') names an identifier and matches names
    alone, as search_catalog always has.
    """

    name: str
    words: tuple[str, ...]
    phrase: bool
    describe: bool


def stem_word(word: str) -> str:
    """``word`` less a plural or verb ending, if at least four letters remain."""
    for suffix in _STEM_SUFFIXES:
        if word.endswith(suffix) and len(word) - len(suffix) >= _STEM_MIN_CHARS:
            return word[: -len(suffix)]
    return word


def search_terms(search: str) -> SearchTerms:
    """Read ``search`` as a name and as words (see SearchTerms).

    Comments are not searched for a word with no letter or digit ('('), which
    would match almost every comment.
    """
    low = search.strip().lower()
    words = _search_words(low)
    kept = [w for w in words if w not in SEARCH_STOPWORDS] or words
    stems = tuple(dict.fromkeys(stem_word(w) for w in kept))
    return SearchTerms(
        name=re.sub(r"\s+", "_", low),
        words=stems,
        phrase=bool(re.search(r"\s", low)),
        describe="_" not in low and all(re.search(r"[0-9a-z]", w) for w in stems),
    )


def word_start_regex(word: str) -> str:
    """A PostgreSQL regular expression for ``word`` at the start of a word of a comment.

    Anything but a letter or digit begins a word, so 'hours' matches 'hackatime_hours'
    and 'Coding hours', but 'dlt' does not match inside an Airtable id such as
    'airtable_field_id=fldTestDlt0000000'.
    """
    return "(^|[^[:alnum:]])" + re.sub(r"([^0-9A-Za-z])", r"\\\1", word)


def orphan_warning(schema_name: str, orphan: Any) -> str:
    """The line the catalog and query tools add when a reply involves an orphaned Orchard copy."""
    if orphan.superseded:
        return (
            f"Warning: {schema_name} is a superseded copy of an Orchard database. No sync "
            f"updates it since the database moved to {orphan.replacement}, so its data is "
            f"frozen and will be dropped. Use {orphan.replacement}."
        )
    return (
        f"Warning: no sync updates {schema_name} (an orphaned Orchard copy, kept for "
        f"review: {'; '.join(orphan.reasons)})."
    )


def _catalog_entry(row: dict, orphans: Optional[dict]) -> SchemaEntry:
    return SchemaEntry(
        row["schema_name"],
        row.get("schema_description"),
        orphan=(orphans or {}).get(row["schema_name"]),
    )


def schema_name_matches(schema_name: str, search: Optional[str]) -> bool:
    """True if ``search`` is ``schema_name`` less its layer prefix ('timeline', marts_timeline)."""
    if not search:
        return False
    return strip_layer_prefix(schema_name) == search_terms(search).name


def _rank_catalog_rows(
    rows: list[dict],
    orphans: Optional[dict] = None,
    search: Optional[str] = None,
    tables: bool = False,
) -> list[dict]:
    """Best first: name matches before description matches, then by schema tier, then
    how well the name matches, root tables before dlt child tables, then schema and table.

    For ``tables``, a ``search`` that is the schema's name (schema_name_matches)
    counts as a word match on each of its tables' names.
    """
    if tables and search:
        rows = [
            dict(row, quality=MATCH_WORD_START)
            if schema_name_matches(row["schema_name"], search)
            and row.get("quality", MATCH_CONTAINS) > MATCH_WORD_START
            else row
            for row in rows
        ]

    def key(item):
        index, row = item
        tier, _ = classify_schema(_catalog_entry(row, orphans))
        quality = row.get("quality", MATCH_CONTAINS)
        # A dlt child table (parent__child) after the root tables.
        is_child = "__" in row["table_name"]
        return (
            quality >= MATCH_DESCRIPTION, tier, quality, is_child,
            row["schema_name"].lower(), row["table_name"].lower(), index,
        )

    return [row for _, row in sorted(enumerate(rows), key=key)]


def _schema_tag(row: dict, orphans: Optional[dict] = None) -> str:
    _, label = classify_schema(_catalog_entry(row, orphans))
    return f" [{label}]"


def _comment_snippet(row: dict) -> str:
    """': <start of the table or column comment>', or '' without one.

    The comments carry the business rules (which column to sum, what double
    counts), so a search shows where they are instead of bare names.
    """
    description = short_description(row.get("description"))
    return f": {description}" if description else ""


def format_search_reply(
    search: str,
    result: dict,
    *,
    limit: int,
    scope: str,
    include_dlt: bool,
    orphans: Optional[dict] = None,
    superseded_left_out: int = 0,
) -> tuple[str, int]:
    """The search_catalog reply and the number of rows it shows.

    ``orphans`` (schema -> superseded.OrphanSchema) labels orphaned Orchard copies;
    ``superseded_left_out`` is how many superseded schemas the search skipped.
    """
    tables = _rank_catalog_rows(result["tables"], orphans, search=search, tables=True)[:limit]
    columns = _rank_catalog_rows(result["columns"], orphans)[:limit]
    table_total = result["table_total"]
    column_total = result["column_total"]
    where = f" in {scope}" if scope else ""

    def header(kind: str, shown: int, total: int) -> str:
        if total == 0:
            return f"No {kind}{where} matching {search!r} by name or description."
        if shown < total:
            return f"{kind.capitalize()}{where} matching {search!r} (showing {shown} of {total}, best first):"
        return f"{kind.capitalize()}{where} matching {search!r} ({total}):"

    def matched_by(row: dict) -> str:
        """The start of the table or column comment (tagged if matched by description)."""
        if row.get("quality", MATCH_CONTAINS) >= MATCH_DESCRIPTION:
            return f" (description): {short_description(row.get('description'), SEARCH_DESCRIPTION_CHARS)}"
        return _comment_snippet(row)

    lines = [header("tables", len(tables), table_total)]
    for row in tables:
        parts = [KIND_LABELS.get(row.get("kind"), row.get("kind") or "table")]
        if row.get("approx_rows") is not None:
            parts.append(f"{format_count(row['approx_rows'])} rows")
        parts.append(f"{row['column_count']} cols")
        lines.append(
            f"  - {row['schema_name']}.{row['table_name']} ({', '.join(parts)}){_schema_tag(row, orphans)}{matched_by(row)}"
        )
    lines.append("")
    lines.append(header("columns", len(columns), column_total))
    for row in columns:
        lines.append(
            f"  - {row['schema_name']}.{row['table_name']}.{row['column_name']} "
            f"{row['data_type']}{_schema_tag(row, orphans)}{matched_by(row)}"
        )

    notes = []
    if any(row.get("description") for row in tables + columns):
        notes.append(
            "Comments are cut to their first words: list_columns(schema_name, table_name) "
            "shows them in full, with the table's own comment."
        )
    if len(tables) < table_total or len(columns) < column_total:
        narrow = "a longer search" if scope else "schema_name='...' or prefix='...', or a longer search"
        notes.append(f"Narrow with {narrow}, or raise limit (max {SEARCH_MAX_LIMIT}).")
    if not include_dlt:
        notes.append("dlt bookkeeping tables (_dlt_*) and columns (_dlt_id, _dlt_load_id, ...) are left out; pass include_dlt=true.")
    if superseded_left_out:
        notes.append(
            f"Left out: {superseded_left_out} superseded Orchard cop"
            f"{'ies' if superseded_left_out != 1 else 'y'} (frozen; each database now syncs "
            "into another schema). Pass include_superseded=true to search them."
        )
    notes.append(
        "Ranked: name matches (exact names first; a search for a schema's name matches its "
        "tables), then (description) matches on the table or column "
        "comment; within each, [mart], then [canonical source] and [core source], then "
        "per-base/per-program syncs, then [secondary] copies."
    )
    lines.append("")
    lines.extend(notes)
    return "\n".join(lines), len(tables) + len(columns)


SEARCH_DEFAULT_LIMIT = 30
SEARCH_DESCRIPTION_CHARS = 80
SEARCH_MAX_LIMIT = 200


if __name__ == "__main__":  # pragma: no cover - maintenance helper
    import json
    from pathlib import Path

    catalog_path = Path(__file__).resolve().parents[1] / "warehouse_catalog.json"
    names = build_catalog_schemas(json.loads(catalog_path.read_text(encoding="utf-8")))
    print("CATALOG_SCHEMAS: frozenset[str] = frozenset({")
    for name in sorted(names):
        print(f'    "{name}",')
    print("})")
