"""Compile a reviewed Macondo event map into one atomic PostgreSQL transaction."""

import argparse
import hashlib
import json
import re
from pathlib import Path
from string import Template

HERE = Path(__file__).resolve().parent
SCHEMA = "marts_one_off_timeline_experiment"
ADAPTERS = {
    "base_orchard_ari.Submission": "ari_submissions",
    "base_orchard_ari.Review": "ari_reviews",
    "base_airtable_unified_ysws_projects_db.approved_projects": "ysws_approvals",
    "base_orchard_theseus.letters": "order_letters",
}
ENTITIES = {
    "user_id": {"id", "user_id"},
    "project_id": {"id", "project_id"},
    "ship_id": {"id", "ship_id", "linked_ship"},
    "order_id": {"id", "order_id"},
}
TEXT = ("text", "character varying")
NUMBER = ("integer", "bigint", "numeric", "smallint")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique_keys(pairs):
    result = dict(pairs)
    require(len(pairs) == len(result), "duplicate JSON key")
    return result


def fields(obj, required, optional=()):
    require(isinstance(obj, dict) and set(required) <= obj.keys() <= set(required) | set(optional),
            f"expected {required}, optional {optional}")


def identifier(name):
    require(isinstance(name, str) and re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]{0,62}", name),
            "expected a single column or table name")
    return f'"{name}"'


def compile_map(doc):
    fields(doc, {"program", "version", "sources"})
    require(type(doc["version"]) is int and doc["version"] == 1 and doc["program"] == "macondo",
            "expected Macondo v1")
    sources = doc["sources"]
    require(isinstance(sources, dict) and sources, "missing sources")
    kinds, checks, branches = set(), {}, []
    for source, mapping in sorted(sources.items()):
        fields(mapping, {"entities", "events"}, {"adapter"})
        schema, _, table = source.partition(".")
        qualified = f"{schema}.{identifier(table)}"
        if source in ADAPTERS:
            require(mapping.get("adapter") == ADAPTERS[source], "incorrect or missing adapter")
            relation = ADAPTERS[source]
        else:
            require(schema == "base_orchard_macondo" and "adapter" not in mapping,
                    "direct tables must be Macondo mirrors")
            relation = qualified
        label = source if table.islower() else qualified
        key = "record_id" if relation == "ysws_approvals" else "id"

        def column(name, types):
            col = identifier(name)
            # A zero-row scalar subquery checks even empty mirrors and adapter outputs.
            allowed = ", ".join(f"'{t}'" for t in types)
            expr = f"pg_typeof((SELECT r.{col} FROM {relation} r LIMIT 0))::text"
            checks[expr, allowed] = f"{expr} NOT IN ({allowed})"
            return f"r.{col}"

        pk = column(key, TEXT + ("integer", "bigint", "uuid"))
        entities = mapping["entities"]
        fields(entities, (), ENTITIES)
        ids = []
        for name, choices in ENTITIES.items():
            typ = "text" if name == "user_id" else "integer"
            if name in entities:
                value = entities[name]
                require(isinstance(value, str) and value in choices, "invalid entity column")
                ids.append(column(value, TEXT if typ == "text" else (typ,)))
            else:
                ids.append("NULL::" + typ)
        events = mapping["events"]
        require(isinstance(events, dict) and events, "missing events")
        for kind, event in sorted(events.items()):
            require(re.fullmatch("[a-z][a-z0-9_]{0,62}", kind) and kind not in kinds,
                    "invalid or duplicate kind")
            kinds.add(kind)
            fields(event, (), {"at", "day", "when", "actor", "seconds", "outcome"})
            require(("at" in event) != ("day" in event), "choose one clock")
            at, day = "NULL::timestamp", "NULL::date"
            if "at" in event:
                at = column(event["at"], ("timestamp without time zone",))
            elif relation == "ysws_approvals":
                day = column(event["day"], ("date",))
            else:
                value = column(event["day"], TEXT)
                day = (f"CASE WHEN {value} ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' "
                       f"AND pg_input_is_valid({value}, 'date') THEN {value}::date END")
            actor = "NULL::text"
            if "actor" in event:
                require(event["actor"] in ("user_id", "sent_by_user_id", "cancelled_by_user_id"),
                        "invalid actor")
                actor = column(event["actor"], TEXT)
            where, detail = "", "NULL::text"
            if "when" in event:
                fields(event["when"], {"positive"})
                where = "WHERE " + column(event["when"]["positive"], NUMBER) + " > 0"
            if "seconds" in event:
                require(event["seconds"] == "hackatime_seconds" and "outcome" not in event,
                        "unexpected detail")
                detail = column(event["seconds"], NUMBER) + "::text || ' seconds'"
            if "outcome" in event:
                fields(event["outcome"], {"decision"})
                values = event["outcome"]["decision"]
                require(relation == "ari_reviews" and isinstance(values, list) and values
                        and all(v in ("approved", "changes", "rejected") for v in values),
                        "invalid outcome")
                allowed = ", ".join(f"'{v}'" for v in values)
                decision = column("decision", TEXT)
                detail = f"CASE WHEN {decision} IN ({allowed}) THEN {decision} END"
            branches.append(f"""SELECT '{kind}'::text, '{label}'::text, '{key}'::text, {pk}::text,
       {at}, {day}, {', '.join(ids)}, {actor}, {detail}
FROM {relation} r {where}""".rstrip())
    adapters = (HERE / "adapters.sql").read_text() if sources.keys() & ADAPTERS.keys() else ""
    return adapters, "\n    OR ".join(checks.values()), "\nUNION ALL\n".join(branches)


def render(doc, mode, expected=None, apply=False):
    adapters, checks, branches = compile_map(doc)
    canonical = json.dumps(doc, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    require(mode in ("install", "upgrade", "replace"), "unknown mode")
    require((mode == "replace") == (expected is not None), "only replace requires --expected")
    setup = parity = retire = ""
    if mode == "install":
        setup = f"""CREATE SCHEMA {SCHEMA};
COMMENT ON SCHEMA {SCHEMA} IS 'Removable one-off Macondo timeline experiment over live mirrors.';
"""
    if mode == "replace":
        require(re.fullmatch("[a-f0-9]{64}", expected), "expected the active SHA-256")
        setup = f"""DO $guard$ BEGIN
    PERFORM 1 FROM {SCHEMA}.active_mapping WHERE sha256 = '{expected}' FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Active mapping changed'; END IF;
END $guard$;"""
    else:
        setup += (HERE / "metadata.sql").read_text()
    if mode == "upgrade":
        parity = (HERE / "parity.sql").read_text()
        retire = f"DROP FUNCTION {SCHEMA}.source_events() RESTRICT;"
    return Template((HERE / "activate.sql").read_text()).substitute(
        setup=setup, adapters=adapters, checks=checks, branches=branches, parity=parity,
        retire=retire, comments=(HERE / "comments.sql").read_text(), digest=digest,
        mapping=canonical, finish="COMMIT" if apply else "ROLLBACK",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["validate", "install", "upgrade", "replace"])
    parser.add_argument("mapping", type=Path)
    parser.add_argument("--expected", help="current SHA-256 for replace")
    parser.add_argument("--apply", action="store_true", help="end with COMMIT instead of ROLLBACK")
    args = parser.parse_args()
    try:
        doc = json.loads(args.mapping.read_text(), object_pairs_hook=unique_keys)
        if args.mode == "validate":
            require(not args.apply and not args.expected, "validate takes no flags")
            compile_map(doc)
        else:
            print(render(doc, args.mode, args.expected, args.apply))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
