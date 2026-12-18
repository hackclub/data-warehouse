"""Value guards of the limited permission scopes: what a scope shows of free text.

Location columns show only allowlisted (ISO) countries and states, so a postal
code or a street address typed into a state or country field is NULL. Names,
descriptions, links and GitHub usernames are NULL when they hold an email, a
street address, or the person's own address, postal code or city.
``leak_scan_sql`` counts such values over what a view returns; every relation
but the heartbeat view must have none.

Every person, address and email here is made up.
"""

from __future__ import annotations

import dataclasses
import re

import psycopg2
import pytest

from orpheus_engine.defs.warehouse_access import geo_allowlists as geo
from orpheus_engine.defs.warehouse_access import limited_scopes as ls
from orpheus_engine.defs.warehouse_access.reconcile import OWNER_ROLE
from orpheus_engine_tests import limited_scope_sources as sources
from orpheus_engine_tests.test_warehouse_access import _setup, pg  # noqa: F401 (fixtures)
from orpheus_engine_tests.test_warehouse_limited_scopes import ROLE, SCHEMA, SCOPE, Scoped

PROJECTS = "base_airtable_unified_ysws_projects_db.approved_projects"
RELATIONS = {r.name: r for r in SCOPE.relations}

# Columns a project row sets unless a case overrides them.
PROJECT_DEFAULTS = {
    "first_name": "Sam", "last_name": "Sample", "email": None, "address_line_1": "7 Sample Avenue",
    "address_line_2": None, "city": "Builtville", "zip_postal_code": "05401", "state_province": "VT",
    "state": "vt", "country": "United States", "geocoded_country_code": None, "geocoded_country": None,
    "description": "A game about robots.", "playable_url": "https://demo.example/play",
    "code_url": "https://code.example/sam/robots", "github_username": "sam-sample",
    "how_did_you_hear_about_this": "a friend at 7 Sample Avenue",
    "what_are_we_doing_well": "fast reviews, write me at sam@mail.example",
    "how_can_we_improve": "ship to 05401 faster",
}

# record_id -> overrides. Each case is one guard.
PROJECT_CASES: dict[str, dict] = {
    "recClean": {},
    # M1: the postal code or the street address typed into a location field.
    "recZipInState": {"state_province": "05401", "state": "05401"},
    "recZipInCountry": {"country": "05401", "state_province": "Vermont"},
    "recAddressInState": {"state_province": "7 Sample Avenue", "state": "7 sample avenue"},
    "recAddressInCountry": {"country": "7 Sample Avenue Builtville", "state_province": "Vermont"},
    "recCityInState": {"state_province": "Builtville", "state": "builtville"},
    "recUnknownCountry": {"country": "Atlantis", "state_province": "Vermont"},
    # Canonical names from codes and spellings.
    "recStateCode": {"state_province": "CA", "state": "ca", "country": "usa"},
    "recCanada": {"state_province": "on", "state": "on", "country": "Canada", "zip_postal_code": "K1A 0B1",
                  "city": "Kanata"},
    "recIndia": {"state_province": "KA", "state": "ka", "country": "India", "zip_postal_code": "560001",
                 "city": "Bengaluru"},
    "recGeocoded": {"country": "U.S.A.", "geocoded_country_code": "DE", "state_province": "Bayern",
                    "state": "bayern", "city": "Musterstadt"},
    "recCityIsTheState": {"city": "New York", "state_province": "NY", "state": "ny"},
    # M2: emails.
    "recEmailInDescription": {"description": "Contact me: sam.sample@mail.example for the demo"},
    # L1: a contact handle with no local part (Bluesky, Mastodon), after a space or a quote.
    "recHandleInDescription": {"description": "Follow me @samsample.social for updates"},
    "recBskyHandleInDescription": {"description": 'A robot game (DMs: "@samsample.bsky.social")'},
    # Not withheld: an "@" with no dotted name after it.
    "recAtWithoutDomainInDescription": {"description": "Ping @sam on Slack, built with @types/node"},
    "recEmailInGithub": {"github_username": "sam@mail.example"},
    "recEmailInFirstName": {"first_name": "sam@mail.example"},
    "recEmailInLastName": {"last_name": "Sample sam@mail.example"},
    "recEmailInPlayableUrl": {"playable_url": "https://demo.example/?u=sam@mail.example"},
    "recEmailInCodeUrl": {"code_url": "mailto:sam@mail.example"},
    # M2: street addresses, the row's own address, postal code and city.
    "recStreetInDescription": {"description": "Built at 42 Example Lane after school"},
    "recOwnAddressInDescription": {"description": "my house (7 Sample Avenue) has a robot"},
    "recOwnAddressGluedInDescription": {"description": "ship it to7 Sample Avenue,please"},
    "recOwnZipInDescription": {"description": "Weather app for 05401 only"},
    "recOwnCityInDescription": {"description": "A bus tracker for BUILTVILLE students"},
    "recOwnAddressInPlayableUrl": {"playable_url": "https://demo.example/7-sample-avenue"},
    "recOwnZipInCodeUrl": {"code_url": "https://code.example/sam/05401-weather"},
    "recOwnCityInCodeUrl": {"code_url": "https://builtville.code.example/robots"},
    "recPoBoxInDescription": {"description": "Send stickers to P.O. Box 12 please"},
    "recStreetInLastName": {"last_name": "42 Example Lane"},
    "recOwnZipInGithub": {"github_username": "sam-05401"},
    # Not withheld: a GitHub profile link reduced to the username, a non-link.
    "recGithubUrl": {"github_username": "https://github.com/sam-sample/"},
    "recGithubAt": {"github_username": "@sam-sample"},
    "recNotALink": {"playable_url": "see readme"},
}

LEAK_STRINGS = ("mail.example", "samsample.", "sample avenue", "sample-avenue", "05401", "builtville", "example lane",
                "box 12", "atlantis", "kanata", "bengaluru", "musterstadt", "k1a", "560001")


def _insert(wh, table: str, rows: list[dict]) -> None:
    conn = wh.connect(OWNER_ROLE)
    try:
        with conn.cursor() as cur:
            for row in rows:
                cols = ", ".join(row)
                marks = ", ".join(["%s"] * len(row))
                cur.execute(f"INSERT INTO {table} ({cols}) VALUES ({marks})", list(row.values()))
        conn.commit()
    finally:
        conn.close()


@pytest.fixture
def guarded(pg):  # noqa: F811
    wh = _setup(pg)
    wh.run(sources.create_sources_sql(), user=OWNER_ROLE)
    _insert(wh, PROJECTS, [
        {**PROJECT_DEFAULTS, **case, "record_id": record_id,
         "email": f"{record_id.lower()}@people.example"}
        for record_id, case in PROJECT_CASES.items()
    ])
    _insert(wh, "derived_unified.hack_clubbers", [
        {"email": "zip.country@people.example", "first_name": "Zed", "last_name": "Zip",
         "country": "05401", "country_code": None},
        {"email": "street.country@people.example", "first_name": "Sam", "last_name": "Street",
         "country": "7 Sample Avenue", "country_code": None},
        {"email": "spelled.country@people.example", "first_name": "Uma", "last_name": "Usa",
         "country": "United States of America", "country_code": None},
        {"email": "bad.code@people.example", "first_name": "Bo", "last_name": "Code",
         "country": "Canada", "country_code": "ZZ"},
        {"email": "email.name@people.example", "first_name": "x@mail.example", "last_name": "42 Example Lane",
         "country": "Canada", "country_code": "ca"},
    ])
    _insert(wh, "base_hackatime.users", [
        {"id": 8, "country_code": "ZZ", "timezone": "Etc/UTC"},
        {"id": 9, "country_code": "05401", "timezone": "write me at x@mail.example"},
        {"id": 10, "country_code": "ca", "timezone": "America/Toronto"},
    ])
    s = Scoped(wh)
    assert [r.status for r in s.apply()] == ["ready"]
    return s


def _projects(scoped, columns: str) -> dict[str, tuple]:
    rows = scoped.as_role(f"SELECT record_id, {columns} FROM {SCHEMA}.ysws_approved_projects")
    return {r[0]: r[1:] for r in rows}


# --- Pure ----------------------------------------------------------------------------------


def test_allowlists_hold_only_place_names():
    for value in (*geo.COUNTRIES.values(), *geo.SUBDIVISIONS.values()):
        assert not re.search(r"[0-9@]", value), value
    assert all(re.fullmatch(r"[A-Z]{2}", code) for code in geo.COUNTRIES)
    assert set(geo.COUNTRY_NAMES.values()) <= set(geo.COUNTRIES)
    for key in (*geo.COUNTRY_NAMES, *(k.split(":", 1)[1] for k in geo.SUBDIVISIONS)):
        assert key == re.sub(r"[\W_]+", " ", key.lower()).strip(), key
    assert {k.split(":")[0] for k in geo.SUBDIVISIONS} == set(geo.SUBDIVISION_COUNTRIES)


def test_every_text_column_people_type_is_guarded():
    unguarded_text = {
        (r.name, c.name) for r in SCOPE.relations if r.kind == "function"
        for c in r.columns if c.type == "text" and not c.guard
    }
    # IDs and hashes only.
    assert unguarded_text == {
        ("hackatime_user_person_keys", "person_key"),
        ("hack_clubbers", "person_key"),
        ("ysws_approved_projects", "record_id"),
        ("ysws_approved_projects", "person_key"),
        ("ysws_programs", "record_id"),
    }
    projects = RELATIONS["ysws_approved_projects"]
    guards = {c.name: c.guard for c in projects.columns if c.guard}
    assert guards["state"] == guards["country"] == guards["country_code"] == "location"
    assert guards["first_name"] == guards["last_name"] == "name"
    assert guards["playable_url"] == guards["code_url"] == "url"
    assert guards["github_username"] == "handle" and guards["description"] == "prose"
    assert projects.own is not None and projects.lookups
    beats = RELATIONS["hackatime_heartbeats"]
    assert {c.name for c in beats.columns if c.guard} == {"project", "dependencies", "ai_session"}
    assert beats.kind == "view" and beats.own is None and not beats.lookups


def test_guards_need_text_and_known_kinds():
    with pytest.raises(ValueError):
        ls.Column("n", "integer", "src.n", "c", "text")
    with pytest.raises(ValueError):
        ls.Column("n", "text", "src.n", "c", "nonsense")
    with pytest.raises(ValueError):
        ls.Relation("r", "function", "s.t", (ls.Column("_own_x", "text", "src.x", "c"),), "c")


def test_guard_sql_has_no_placeholder_characters():
    # The bodies are run with and without psycopg2 parameters.
    for relation in SCOPE.relations:
        assert "%" not in relation.select_sql()
        assert "%" not in ls.leak_scan_sql(relation)[0]


def test_the_leak_scan_checks_contact_handles_where_the_guard_withholds_them():
    def handle_labels(name):
        return {label for label in ls.leak_scan_sql(RELATIONS[name])[1] if label.endswith(":contact_handle")}
    assert handle_labels("ysws_approved_projects") == {"description:contact_handle"}
    # Package names in heartbeats ("@scope.name/pkg") are not contact handles.
    assert handle_labels("hackatime_heartbeats") == set()


# --- Real Postgres: M1, location -------------------------------------------------------------


def test_location_fields_show_only_allowlisted_states_and_countries(guarded):
    got = _projects(guarded, "state, country, country_code")
    assert got["recClean"] == ("Vermont", "United States", "US")
    assert got["recZipInState"] == (None, "United States", "US")
    assert got["recZipInCountry"] == (None, None, None)
    assert got["recAddressInState"] == (None, "United States", "US")
    assert got["recAddressInCountry"] == (None, None, None)
    assert got["recCityInState"] == (None, "United States", "US")
    assert got["recUnknownCountry"] == (None, None, None)
    assert got["recStateCode"] == ("California", "United States", "US")
    assert got["recCanada"] == ("Ontario", "Canada", "CA")
    assert got["recIndia"] == ("Karnataka", "India", "IN")
    # The geocoded code wins over the typed country; no German states in v1.
    assert got["recGeocoded"] == (None, "Germany", "DE")
    # A city named like its state is not withheld from the state.
    assert got["recCityIsTheState"] == ("New York", "United States", "US")
    for values in got.values():
        for value in values:
            assert value is None or not re.search(r"[0-9@]", value)


def test_hack_clubber_and_hackatime_countries_are_canonical(guarded):
    rows = guarded.as_role(f"SELECT first_name, last_name, country, country_code FROM {SCHEMA}.hack_clubbers")
    by_last = {r[1]: r for r in rows}
    assert by_last["Zip"][2:] == (None, None)
    assert by_last["Street"][2:] == (None, None)
    assert by_last["Usa"][2:] == ("United States", "US")
    # An invalid code falls back to the country name.
    assert by_last["Code"][2:] == ("Canada", "CA")
    assert by_last["Person"][2:] == ("United States", "US")
    [email_name] = [r for r in rows if r[2] == "Canada" and r[1] != "Code"]
    assert email_name[:2] == (None, None)
    users = dict(guarded.as_role(f"SELECT user_id, country_code FROM {SCHEMA}.hackatime_users"))
    assert users == {7: "US", 8: None, 9: None, 10: "CA"}
    zones = dict(guarded.as_role(f"SELECT user_id, timezone FROM {SCHEMA}.hackatime_users"))
    assert zones[9] is None and zones[10] == "America/Toronto"


# --- Real Postgres: M2, free text ------------------------------------------------------------


def test_feedback_is_not_in_the_scope(guarded):
    for column in ("how_did_you_hear_about_this", "what_are_we_doing_well", "how_can_we_improve",
                   "state_province", "geocoded_country"):
        with pytest.raises(psycopg2.errors.UndefinedColumn):
            guarded.as_role(f"SELECT {column} FROM {SCHEMA}.ysws_approved_projects")


@pytest.mark.parametrize("record_id, column", [
    ("recEmailInDescription", "description"),
    ("recHandleInDescription", "description"),
    ("recBskyHandleInDescription", "description"),
    ("recEmailInGithub", "github_username"),
    ("recEmailInFirstName", "first_name"),
    ("recEmailInLastName", "last_name"),
    ("recEmailInPlayableUrl", "playable_url"),
    ("recEmailInCodeUrl", "code_url"),
    ("recStreetInDescription", "description"),
    ("recOwnAddressInDescription", "description"),
    ("recOwnAddressGluedInDescription", "description"),
    ("recOwnZipInDescription", "description"),
    ("recOwnCityInDescription", "description"),
    ("recOwnAddressInPlayableUrl", "playable_url"),
    ("recOwnZipInCodeUrl", "code_url"),
    ("recOwnCityInCodeUrl", "code_url"),
    ("recPoBoxInDescription", "description"),
    ("recStreetInLastName", "last_name"),
    ("recOwnZipInGithub", "github_username"),
    ("recNotALink", "playable_url"),
])
def test_each_guard_withholds_its_value_and_only_that_value(guarded, record_id, column):
    names = [c.name for c in RELATIONS["ysws_approved_projects"].columns]
    [row] = guarded.as_role(
        f"SELECT * FROM {SCHEMA}.ysws_approved_projects WHERE record_id = %s", (record_id,)
    )
    values = dict(zip(names, row))
    assert values[column] is None
    # The rest of the row is still there.
    clean = PROJECT_DEFAULTS
    for other in ("description", "playable_url", "code_url", "first_name", "last_name"):
        if other != column and other not in PROJECT_CASES[record_id]:
            assert values[other] == clean[other], (record_id, other)


def test_clean_values_and_github_links_are_kept(guarded):
    got = _projects(guarded, "first_name, last_name, description, playable_url, code_url, github_username")
    assert got["recClean"] == ("Sam", "Sample", "A game about robots.", "https://demo.example/play",
                               "https://code.example/sam/robots", "sam-sample")
    assert got["recGithubUrl"][-1] == "sam-sample"
    assert got["recGithubAt"][-1] == "sam-sample"
    assert got["recAtWithoutDomainInDescription"][2] == "Ping @sam on Slack, built with @types/node"


def test_no_contact_handle_in_a_description(guarded):
    # Post-activation check L1: the exact query, over the view, finds nothing, while the
    # source holds three handles (one inside an email).
    pattern = "'@[[:alnum:]-]+[.][[:alpha:]]{2,}'"
    [(shown,)] = guarded.as_role(
        f"SELECT count(*) FROM {SCHEMA}.ysws_approved_projects WHERE description ~ {pattern}"
    )
    [(source,)] = guarded.wh.query(f"SELECT count(*) FROM {PROJECTS} WHERE description ~ {pattern}",
                                   user=OWNER_ROLE)
    assert (shown, source) == (0, 3)


def test_nothing_private_comes_back_from_any_view(guarded):
    for relation in SCOPE.relations:
        rows = guarded.as_role(f"SELECT * FROM {SCHEMA}.{relation.name}")
        text = repr(rows).lower()
        for leak in LEAK_STRINGS:
            assert leak not in text, (relation.name, leak)


# --- Real Postgres: M3, the leak scan --------------------------------------------------------


def _scan(wh, relation: ls.Relation) -> dict[str, int]:
    query, labels = ls.leak_scan_sql(relation)
    [row] = wh.query(query, user=OWNER_ROLE)
    return {"rows": row[0], **{k: v for k, v in zip(labels, row[1:]) if v}}


def test_leak_scan_finds_nothing_in_any_guarded_relation(guarded):
    for relation in SCOPE.relations:
        counts = _scan(guarded.wh, relation)
        assert counts.pop("rows") > 0, relation.name
        assert counts == {}, relation.name


def test_leak_scan_finds_what_unguarded_columns_would_show(guarded):
    projects = RELATIONS["ysws_approved_projects"]
    raw = dataclasses.replace(projects, columns=tuple(
        dataclasses.replace(c, guard="",
                            expression=f"src.{c.name}" if c.name in ("description", "playable_url", "code_url",
                                                                     "first_name", "last_name", "github_username")
                            else c.expression)
        for c in projects.columns
    ) + (
        ls.Column("state_province", "text", "src.state_province", "raw"),
        ls.Column("country_raw", "text", "src.country", "raw"),
    ))
    counts = _scan(guarded.wh, raw)
    assert counts["description:email"] == 1
    assert counts["description:street"] >= 3  # own address (twice), 42 Example Lane, PO box
    assert counts["description:postal_code"] == 1
    assert counts["description:city"] == 1
    assert counts["description:address_1_raw"] == 2
    assert counts["github_username:email"] == 1
    assert counts["first_name:email"] == 1 and counts["last_name:email"] == 1
    assert counts["playable_url:email"] == 1 and counts["code_url:email"] == 1
    assert counts["playable_url:address_1"] == 1
    assert counts["code_url:postal_code"] == 1 and counts["code_url:city"] == 1
    assert counts["state_province:digit"] == 2  # the postal code, the street address
    assert counts["country_raw:digit"] == 2


def test_check_script_leak_scan_passes_and_fails(guarded):
    from scripts import warehouse_limited_scopes_check as check_script

    conn = guarded.wh.connect(OWNER_ROLE)
    try:
        result = check_script.check(conn, leaks=True)
        [scope] = result["scopes"]
        assert result["ok"]
        for relation in scope["relations"]:
            assert relation["leaks"]["offending"] == {}, relation["name"]
            assert relation["leaks"]["strict"] == (relation["kind"] == "function")
        # A heartbeat project named like an email is withheld, so the scan stays clean.
        # An email in an unguarded heartbeat column (an editor name) is reported, not fatal.
        guarded.wh.run(
            "INSERT INTO base_hackatime.heartbeats (id, user_id, time, project, editor) "
            "VALUES (102, 7, extract(epoch FROM now()), 'x@mail.example', 'y@mail.example')", user=OWNER_ROLE,
        )
        result = check_script.check(conn, leaks=True)
        beats = [r for r in result["scopes"][0]["relations"] if r["name"] == "hackatime_heartbeats"][0]
        assert beats["leaks"]["offending"] == {"editor:email": 1}
        assert beats["leaks"]["failing"] == {}
        assert result["ok"]
    finally:
        conn.close()


def test_leaks_in_guarded_heartbeat_columns_would_fail_the_check():
    beats = RELATIONS["hackatime_heartbeats"]
    for label in ("project:email", "project:street", "dependencies:email", "ai_session:email"):
        assert ls.must_be_clean(beats, label), label
    for label in ("editor:email", "language:street", "ai_model:email"):
        assert not ls.must_be_clean(beats, label), label
    projects = RELATIONS["ysws_approved_projects"]
    assert ls.must_be_clean(projects, "record_id:email")


# --- Heartbeat labels ------------------------------------------------------------------------

HEARTBEAT_COLUMNS = (
    "id, user_id, time, created_at, category, language, project, dependencies, ai_session, ai_model, "
    "ai_input_tokens, ai_output_tokens, ai_line_changes, human_line_changes, line_additions, lines, is_write"
)
# id -> (project, dependencies, ai_session); every other field is the same on each row.
HEARTBEAT_LABELS = {
    200: ("sam.sample@mail.example", "react,lodash", "sess-1"),
    201: ("Project for sam@mail.example", "react", "sess-2"),
    202: ("42 Example Lane robot", "react", "sess-3"),
    203: ("my-cool-app", "x@mail.example", "sam@mail.example"),
    # Ordinary names, kept exactly as sent.
    204: ("my-cool-app", "react,lodash", "sess-4"),
    205: ("foo_bar", "@org/pkg,@types/node", "sess-5"),
    206: ("@scope/pkg", "numpy", "sess-6"),
    207: ("hackclub/site", "django", "sess-7"),
    208: ("v2.0 rewrite", "left-pad@1.3.0", "a1b2c3"),
    209: ("2048 game", "three@0.160.0", "sess-9"),
    210: ("me@home", "react", "sess-10"),
}


def _insert_heartbeats(wh) -> None:
    _insert(wh, "base_hackatime.heartbeats", [
        {"id": hid, "user_id": 7, "time": 1735700000 + hid, "created_at": "2025-01-01",
         "category": "ai coding", "language": "Python", "project": project, "dependencies": deps,
         "ai_session": session, "ai_model": "model-x", "ai_input_tokens": 120, "ai_output_tokens": 45,
         "ai_line_changes": 7, "human_line_changes": 2, "line_additions": 9, "lines": 300, "is_write": True,
         "entity": "workspace/fake_secret_dir/app.py", "machine": "fake-laptop"}
        for hid, (project, deps, session) in HEARTBEAT_LABELS.items()
    ])


def test_contact_like_heartbeat_labels_are_null_and_the_heartbeat_is_kept(guarded):
    _insert_heartbeats(guarded.wh)
    rows = guarded.as_role(
        f"SELECT {HEARTBEAT_COLUMNS} FROM {SCHEMA}.hackatime_heartbeats WHERE id >= 200 ORDER BY id"
    )
    assert [r[0] for r in rows] == sorted(HEARTBEAT_LABELS)  # every heartbeat is still there
    by_id = {r[0]: r for r in rows}
    for hid, row in by_id.items():
        # Time, user, AI fields and metrics are untouched.
        assert row[1] == 7 and row[2] == 1735700000 + hid
        assert row[4:6] == ("ai coding", "Python")
        assert row[9:] == ("model-x", 120, 45, 7, 2, 9, 300, True)
    labels = {hid: by_id[hid][6:9] for hid in by_id}
    assert labels[200] == (None, "react,lodash", "sess-1")
    assert labels[201] == (None, "react", "sess-2")
    assert labels[202] == (None, "react", "sess-3")
    assert labels[203] == ("my-cool-app", None, None)
    for hid in range(204, 211):
        assert labels[hid] == HEARTBEAT_LABELS[hid], hid
    assert "mail.example" not in repr(rows) and "example lane" not in repr(rows).lower()


def test_heartbeat_filters_on_time_and_user_reach_the_table(guarded):
    _insert_heartbeats(guarded.wh)
    guarded.wh.run(
        "CREATE INDEX heartbeats_user_time ON base_hackatime.heartbeats (user_id, time);"
        "ANALYZE base_hackatime.heartbeats;", user=OWNER_ROLE,
    )
    beats = RELATIONS["hackatime_heartbeats"]
    # One flat SELECT over the table: no subquery the planner would have to scan first.
    assert "OFFSET" not in beats.select_sql() and beats.select_sql().count("FROM") == 1
    query = (f"SELECT count(*), sum(ai_line_changes) FROM {SCHEMA}.hackatime_heartbeats "
             "WHERE user_id = 7 AND time >= 1735700200 AND time < 1735700206")
    plan = "\n".join(r[0] for r in guarded.as_role("SET LOCAL enable_seqscan = off; EXPLAIN " + query))
    assert "heartbeats_user_time" in plan, plan
    assert "Index Cond" in plan and "user_id = 7" in plan and "time" in plan.split("Index Cond", 1)[1]
    assert guarded.as_role(query) == [(6, 42)]
    with pytest.raises(ValueError):
        dataclasses.replace(beats, lookups=True)


def test_the_role_cannot_read_the_own_values(guarded):
    for name in ("_own_address_1", "_own_postal_code", "_own_city"):
        with pytest.raises(psycopg2.errors.UndefinedColumn):
            guarded.as_role(f"SELECT {name} FROM {SCHEMA}.ysws_approved_projects")
    assert ROLE.startswith("wh_s_")
