from urllib.parse import unquote, urlsplit

import pytest

from orpheus_engine.defs.sling.reader_grant_drift import _discover_reader_programs
from orpheus_engine.defs.sling.reader_grants import READER_ROLE
from scripts import provision_orchard_reader as por

OWNER_URL = (
    "postgresql://u_owner:ownerpw@ysws-demo-pg-demo.a.db.example.com:31000/ysws_demo"
    "?sslmode=verify-full&sslrootcert=system"
)


def test_reader_url_keeps_public_endpoint_and_quotes_password():
    url = por.reader_url(OWNER_URL, "p@ss/w:rd?#")
    parts = urlsplit(url)
    assert parts.username == por.READER
    assert unquote(parts.password) == "p@ss/w:rd?#"
    assert (parts.hostname, parts.port, parts.path) == ("ysws-demo-pg-demo.a.db.example.com", 31000, "/ysws_demo")
    assert parts.query == "sslmode=verify-full&sslrootcert=system"
    assert "ownerpw" not in url and "u_owner" not in url


def test_reader_is_not_the_column_grant_reader():
    # The §9 drift check expects column grants, which this login does not use.
    assert por.READER != READER_ROLE


def test_drift_check_skips_orchard_reader(monkeypatch):
    monkeypatch.setenv("STARDANCE_COOLIFY_URL", por.reader_url(OWNER_URL, "x"))
    import os

    _, skipped = _discover_reader_programs(os.environ)
    assert skipped["stardance"] == f"does not log in as {READER_ROLE}"


def test_set_env_line_replaces_existing_value():
    lines = ["A=1", "B=2", "C=3"]
    assert por.set_env_line(lines, "B", "9") == ["A=1", "C=3", "B=9"]
    assert por.set_env_line(lines, "D", "4") == ["A=1", "B=2", "C=3", "D=4"]


def test_main_rejects_malformed_target(tmp_path):
    with pytest.raises(SystemExit):
        por.main(["--env-file", str(tmp_path / "staged.env"), "NO_DATABASE_ID"])


def test_provision_fails_before_creating_user_when_public_endpoint_disabled(monkeypatch):
    calls: list[str] = []

    def fake_orchard(tool: str, data: dict):
        calls.append(tool)
        if tool == "get_database_connection":
            return {"connectionString": "postgresql://u:p@internal:5432/db", "publicConnectionString": None}
        raise AssertionError(f"unexpected call: {tool}")

    monkeypatch.setattr(por, "_orchard", fake_orchard)
    with pytest.raises(RuntimeError, match="--enable-public"):
        por.provision("DEMO_K8S_URL", "00000000-0000-0000-0000-000000000001")
    assert calls == ["get_database_connection"]


def test_provision_enables_public_endpoint_when_requested(monkeypatch):
    calls: list[str] = []
    asserted: list[str] = []

    def fake_orchard(tool: str, data: dict):
        calls.append(tool)
        if tool == "get_database_connection":
            return {"publicConnectionString": None}
        if tool == "enable_database_public":
            return {"publicConnectionString": OWNER_URL}
        if tool == "list_database_users":
            return []
        if tool == "create_database_user":
            assert data["access"] == "read"
            assert data["name"] == por.READER
            return {"password": "pw123"}
        raise AssertionError(f"unexpected call: {tool}")

    monkeypatch.setattr(por, "_orchard", fake_orchard)
    monkeypatch.setattr(por, "_assert_read_only", lambda url: asserted.append(url))

    url = por.provision("DEMO_K8S_URL", "00000000-0000-0000-0000-000000000001", enable_public=True)
    assert calls == [
        "get_database_connection",
        "enable_database_public",
        "list_database_users",
        "create_database_user",
    ]
    assert asserted == [url]
    assert urlsplit(url).username == por.READER


def test_assert_read_only_sets_and_verifies_default_transaction_read_only(tmp_path):
    import psycopg2
    from orpheus_engine_tests import local_postgres

    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries not available")

    with local_postgres.start(tmp_path / "pg") as pg:
        with psycopg2.connect(pg.dsn()) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    f"CREATE ROLE {por.READER} LOGIN PASSWORD 'testpw' "
                    "NOSUPERUSER NOCREATEDB NOCREATEROLE"
                )
                cur.execute(f"GRANT pg_read_all_data TO {por.READER}")
                cur.execute("CREATE TABLE public.sample (id int)")

        reader_dsn = pg.dsn(user=por.READER, password="testpw")
        # First call sets default_transaction_read_only = on and verifies it.
        por._assert_read_only(reader_dsn)
        # Second call is idempotent when default_transaction_read_only is already on.
        por._assert_read_only(reader_dsn)

        with psycopg2.connect(reader_dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("SHOW default_transaction_read_only")
                assert cur.fetchone()[0] == "on"
                cur.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")
                assert cur.fetchone()[0] is False

        # A writable role must be rejected.
        with psycopg2.connect(pg.dsn()) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(f"GRANT INSERT ON TABLE public.sample TO {por.READER}")
        with pytest.raises(RuntimeError, match="not a locked-down read-only role"):
            por._assert_read_only(reader_dsn)
