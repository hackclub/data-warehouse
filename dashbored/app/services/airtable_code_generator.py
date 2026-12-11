"""Generate the warehouse changes for an Airtable-backed program.

The native Airtable sync (orpheus_engine/defs/airtable_sync) already loads every
base its token can read, so an Airtable program needs no loader code: the PR pins
the base to base_airtable_<program> in warehouse_catalog.json (the sync renames
the base's schema to that name), declares the dbt source, and wires the DAU model.
Table and column names follow the sync's naming (airtable_native_names.py).
"""

from __future__ import annotations
import json

from .airtable_native_names import LIST_FIELD_TYPES, RECORD_ID_COLUMN, column_names, slugify_identifier, table_names
from .dau_sql import (
    DauSource,
    Flow,
    GeneratorError,
    Quoted,
    custom_hourly,
    dump_source,
    ht_claims,
    opt,
    program_window,
)


class AirtableCodeGenerator:
    def __init__(self, wizard_state: dict):
        self.state = wizard_state
        self.program = wizard_state.get("program_name", "")
        self.base_id = wizard_state.get("airtable_base_id", "")
        self.schema_name = f"base_airtable_{self.program}"
        schema = wizard_state.get("schema") or []
        # The sync names tables against every table of the base, and columns against
        # every field of their table, so collisions resolve the way the sync's do.
        self._native_tables = table_names(
            (t.get("table_id") or t["name"], t["name"]) for t in schema
        )
        self._native_columns = {
            (t.get("table_id") or t["name"]): column_names(
                (c.get("field_id") or c["name"], c["name"]) for c in t.get("columns") or []
            )
            for t in schema
        }

    def generate(self) -> dict:
        tables = self._selected_tables()
        self._reject_sensitive(tables)
        src = self._dau_source()
        dau = self.state.get("dau_config") or {}

        custom_sql = (opt(dau, "custom_sql") or "").strip() if dau.get("use_custom_sql") else ""

        pieces = {
            "source_type": "airtable",
            "schema_name": self.schema_name,
            "sources_yml": self._sources_yml(tables),
            "catalog_pin": self._catalog_pin(),
            "catalog_entry_json": json.dumps(self._catalog_pin(), indent=2),
            "table_names": [self._table_name(key) for key in tables],
            "airtable_schema": [
                info for key in tables if (info := self._table_info(key))
            ],
            "dau_program_window": program_window(dau, src),
            # Custom SQL replaces these CTEs outright, so building them would only
            # validate answers the user's SQL makes irrelevant — and reject wizards
            # the DAU step considers complete.
            "dau_ht_claims": None if custom_sql else ht_claims(dau, src),
            "dau_custom_hourly": None if custom_sql else custom_hourly(dau, src),
        }

        if custom_sql:
            pieces["dau_sql"] = "\n\n".join(
                filter(None, [pieces["dau_program_window"], custom_sql])
            ) or None
        else:
            pieces["dau_sql"] = "\n\n".join(
                filter(None, [
                    pieces["dau_program_window"],
                    pieces["dau_ht_claims"],
                    pieces["dau_custom_hourly"],
                ])
            ) or None

        return pieces

    def _dau_source(self) -> DauSource:
        return DauSource(
            program=self.program,
            # dbt source `name:` (matches _sources_yml and orpheus_engine_dbt/models/sources/airtable_*.yml);
            # the Postgres warehouse schema is `base_airtable_<program>` (pinned).
            source_name=f"airtable_{self.program}",
            columns_for=self._columns,
            tables=self._selected_tables(),
            table_name=self._table_name,
            column_name=self._column_name,
            is_list_column=self._is_list_column,
            record_id_column=RECORD_ID_COLUMN,
        )

    def _table_info(self, key: str) -> dict | None:
        """Resolve a "schema.table" or bare "table" key against the introspected base."""
        schema = self.state.get("schema") or []
        exact = next((t for t in schema if t["name"] == key), None)
        if exact or "." not in key:
            return exact
        base, name = key.split(".", 1)
        return next(
            (t for t in schema if t["name"] == name and (t.get("schema") or "airtable") == base),
            None,
        )

    def _source_name(self, key: str) -> str:
        info = self._table_info(key)
        return info["name"] if info else key.split(".", 1)[-1]

    def _ident(self, key: str) -> tuple[str, str]:
        info = self._table_info(key)
        if info:
            return info.get("schema") or "airtable", info["name"]
        if "." in key:
            schema, name = key.split(".", 1)
            return schema, name
        return "airtable", key

    def _table_name(self, key: str) -> str:
        info = self._table_info(key)
        if info:
            return self._native_tables[info.get("table_id") or info["name"]]
        return slugify_identifier(self._source_name(key), digit_prefix="t_")

    def _fields_named(self, column: str) -> list[tuple[dict, dict]]:
        """(table, field) for every selected table that has a field with this name."""
        out = []
        for key in self._selected_tables():
            info = self._table_info(key)
            for c in (info or {}).get("columns") or []:
                if c["name"] == column:
                    out.append((info, c))
        return out

    def _column_name(self, column: str) -> str:
        """The warehouse column of an Airtable field, by field name.

        DAU settings name fields without their table. A name the sync gives
        different columns in different selected tables cannot be resolved here.
        """
        found = {
            self._native_columns[t.get("table_id") or t["name"]][c.get("field_id") or c["name"]]
            for t, c in self._fields_named(column)
        }
        if len(found) > 1:
            raise GeneratorError(
                f'The field "{column}" gets different warehouse names in different tables '
                f'({", ".join(sorted(found))}); rename it in Airtable or pick a field with a unique name.',
                step="wizard.dau",
            )
        if found:
            return found.pop()
        return slugify_identifier(column, digit_prefix="c_")

    def _is_list_column(self, column: str) -> bool:
        return any((c.get("udt") or "") in LIST_FIELD_TYPES for _, c in self._fields_named(column))

    def _columns(self, key: str) -> list[dict]:
        info = self._table_info(key)
        return info.get("columns", []) if info else []

    def _for_key(self, mapping: dict, key: str):
        """Look a table key up in a per-table map that may be keyed either way."""
        if key in mapping:
            return mapping[key]
        info = self._table_info(key)
        if not info:
            return None
        qualified = f'{info.get("schema") or "airtable"}.{info["name"]}'
        for alt in (qualified, info["name"]):
            if alt in mapping:
                return mapping[alt]
        return None

    def _selected_tables(self) -> list[str]:
        keys: list[str] = []
        claimed: dict[str, str] = {}
        for key in self.state.get("selected_tables") or []:
            if key in keys:
                continue
            name = self._table_name(key)
            if name in claimed:
                raise GeneratorError(
                    f'"{claimed[name]}" and "{key}" both sanitize to '
                    f'"{name}"; rename one in Airtable or select only one of them.',
                    step="wizard.tables",
                )
            claimed[name] = key
            keys.append(key)
        return keys

    def _reject_sensitive(self, tables: list[str]) -> None:
        """Refuse a program whose tables carry fields the user excluded.

        The native Airtable sync loads every table and field of every base it can
        read, leaving out only fields named for credentials. Excluding any other
        field takes an approval in ops.airtable_sync_approvals (applied by an
        operator), which a PR cannot do, so refusing is the honest answer.
        """
        sensitive = self.state.get("sensitive_columns") or {}
        leaked = {
            self._source_name(key): list(fields)
            for key in tables
            if (fields := self._for_key(sensitive, key))
        }
        if not leaked:
            return

        detail = "; ".join(
            f'{table}: {", ".join(fields)}' for table, fields in sorted(leaked.items())
        )
        raise GeneratorError(
            "The warehouse's Airtable sync loads every field of the base (only "
            "credential-named fields are left out), so these fields cannot be excluded "
            f"the way the table picker says they are: {detail}. Delete the fields from "
            "the base, ask the warehouse operators for an exclusion approval, or click "
            "each field in the table picker to include it deliberately.",
            step="wizard.tables",
        )

    def _sources_yml(self, tables: list[str]) -> str:
        source_name = f"airtable_{self.program}"
        title = " ".join(w.capitalize() for w in self.program.split("_"))
        source = {
            "name": source_name,
            # The native Airtable sync writes the base to the pinned schema.
            "schema": self.schema_name,
            "tables": [
                {
                    "name": self._table_name(key),
                    "description": Quoted(f"{title} {self._table_name(key)} table."),
                }
                for key in tables
            ],
        }
        return dump_source(source)

    def _catalog_pin(self) -> dict:
        """The warehouse_catalog.json dynamic_schemas pin for this base."""
        return {
            "source_id": self.base_id,
            "schema": self.schema_name,
            "comment": (
                f"Airtable base of the {self.program} program, added through dashbored."
            ),
        }
