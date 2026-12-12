"""Schema grants from parallel dbt models must not collide.

GRANT ... ON SCHEMA rewrites the schema's pg_namespace row even when the role
already has the privilege. publish_mart_view() used to grant USAGE on
derived_<domain> in every model's post-hook, inside the model's transaction,
so two models of one domain building in parallel failed with "tuple
concurrently updated" (every materialize_frequent_job run on
derived_finance_2026 from 2026-12-12). macros/mart_views.sql now grants only
what is missing, under one transaction-scope advisory lock.

Against a throwaway local Postgres (skipped without dbt or initdb/pg_ctl):

- the plain GRANT from two open transactions reproduces the error;
- the rendered copy_schema_usage() and grant_schema_usage() SQL writes nothing
  and never waits when the grants are present, and serializes on the advisory
  lock (no error, grants present) when they are missing;
- dbt itself, with six models of one domain whose transactions overlap: the
  old per-model GRANT fails the run, the real post-hooks pass on a first build
  and on a rebuild, and every reader keeps its access.
"""

from __future__ import annotations

import json
import re
import shutil
import threading
import time
from contextlib import closing
from pathlib import Path

import psycopg2
import pytest

from orpheus_engine_tests.test_dbt_security_invoker_views import (
    _dbt,
    _profiles,
    _run_dbt,
)
from orpheus_engine_tests.test_dlt_lock_safe_replace import (  # noqa: F401 - pytest fixture
    SYNC_ROLE,
    _connect,
    _rows,
    pg_url,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MACROS = REPO_ROOT / "orpheus_engine_dbt" / "macros"
MACRO_FILES = ("generate_schema_name.sql", "mart_views.sql", "security_invoker_views.sql", "warehouse_docs.sql")
READERS = ("gc_reader", "gc_other")
SCHEMAS = ("marts_shop", "derived_shop", "dbt_gc")
MODEL_COUNT = 6
# Long enough that every model's transaction is still open when the others
# reach their post-hooks.
OVERLAP_SECONDS = 3

PROJECT_YML = """name: 'grant_concurrency_test'
version: '1.0.0'
config-version: 2
profile: 'grant_concurrency_test'
model-paths: ["models"]
macro-paths: ["macros"]
on-run-end:
  - "{{{{ grant_schema_usage(['marts_shop', 'derived_shop'], ['gc_other']) }}}}"
models:
  grant_concurrency_test:
    +materialized: table
    +post-hook:
      - "{{{{ publish_mart_view() }}}}"
      - "{{{{ persist_model_docs() }}}}"
{extra_hooks}      - "select pg_sleep({overlap})"
"""

# The statement publish_mart_view() ran in every model before the fix.
OLD_GRANT_HOOK = '      - "GRANT USAGE ON SCHEMA derived_shop TO gc_reader"\n'


@pytest.fixture(scope="module")
def admin_url(pg_url):
    return pg_url.replace(f"://{SYNC_ROLE}:unused@", "://postgres@")


def _reset(admin_url: str) -> None:
    with closing(_connect(admin_url)) as conn, conn.cursor() as cur:
        for schema in SCHEMAS:
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        for role in READERS:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
            if cur.fetchone():
                cur.execute(f"DROP OWNED BY {role}")
                cur.execute(f"DROP ROLE {role}")
            cur.execute(f"CREATE ROLE {role} LOGIN")


def _write_project(project: Path, extra_hooks: str = "") -> None:
    (project / "models").mkdir(parents=True, exist_ok=True)
    (project / "macros").mkdir(exist_ok=True)
    for name in MACRO_FILES:
        shutil.copy(MACROS / name, project / "macros" / name)
    (project / "dbt_project.yml").write_text(
        PROJECT_YML.format(extra_hooks=extra_hooks, overlap=OVERLAP_SECONDS)
    )
    for i in range(MODEL_COUNT):
        (project / "models" / f"part_{i}.sql").write_text(
            f"{{{{ config(schema='shop_analytics') }}}}\nselect {i} as id\n"
        )


@pytest.fixture(scope="module")
def rendered(tmp_path_factory, pg_url):
    """The SQL of copy_schema_usage() and grant_schema_usage(), rendered by dbt."""
    _dbt()
    root = tmp_path_factory.mktemp("render")
    project = root / "project"
    _write_project(project)
    profiles = _profiles(root, pg_url, "grant_concurrency_test", schema="dbt_gc")
    out = {}
    for key, call in (
        ("copy", "copy_schema_usage('marts_shop', 'derived_shop')"),
        ("grant", "grant_schema_usage(['marts_shop', 'derived_shop'], ['gc_reader'])"),
    ):
        result = _run_dbt(
            ["compile", "--inline", f"{{{{ {call} }}}}", "--output", "json", "--log-format", "json"],
            project, profiles,
        )
        match = re.search(r'"compiled":\s*"((?:[^"\\]|\\.)*)"', result.stdout)
        assert match, result.stdout
        out[key] = json.loads(f'"{match.group(1)}"')
        assert out[key].lstrip().startswith("DO $"), out[key]
    return out


def _xmin(cur, schema: str) -> str:
    return _rows(cur, f"SELECT xmin::text FROM pg_namespace WHERE nspname = '{schema}'")[0][0]


def _setup_schemas(pg_url: str, admin_url: str, derived_grant: bool) -> None:
    _reset(admin_url)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA marts_shop")
        cur.execute("CREATE SCHEMA derived_shop")
        cur.execute("GRANT USAGE ON SCHEMA marts_shop TO gc_reader, gc_other")
        if derived_grant:
            cur.execute("GRANT USAGE ON SCHEMA derived_shop TO gc_reader, gc_other")


def _begin(url: str):
    conn = psycopg2.connect(url)
    conn.autocommit = False
    return conn


class _InThread:
    """Run one statement on its own connection's open transaction in a thread."""

    def __init__(self, conn, sql: str):
        self.conn, self.error = conn, None
        self.thread = threading.Thread(target=self._run, args=(sql,), daemon=True)
        self.thread.start()

    def _run(self, sql: str) -> None:
        try:
            with self.conn.cursor() as cur:
                cur.execute(sql)
        except Exception as exc:  # noqa: BLE001 - reported to the test
            self.error = exc

    def done_within(self, seconds: float) -> bool:
        self.thread.join(seconds)
        return not self.thread.is_alive()


def _waiting_on(admin_url: str, pid: int) -> tuple | None:
    with closing(_connect(admin_url)) as conn, conn.cursor() as cur:
        for _ in range(100):
            rows = _rows(cur, f"SELECT wait_event_type, wait_event FROM pg_stat_activity WHERE pid = {pid}")
            if rows and rows[0][0] == "Lock":
                return rows[0]
            time.sleep(0.05)
    return None


def test_plain_grant_usage_collides_across_open_transactions(pg_url, admin_url):
    """The production failure: a GRANT the role already has still rewrites the row."""
    _setup_schemas(pg_url, admin_url, derived_grant=True)
    first, second = _begin(pg_url), _begin(pg_url)
    with closing(first), closing(second):
        with first.cursor() as cur:
            cur.execute("GRANT USAGE ON SCHEMA derived_shop TO gc_reader")
        blocked = _InThread(second, "GRANT USAGE ON SCHEMA derived_shop TO gc_reader")
        assert not blocked.done_within(0.5)
        first.commit()
        assert blocked.done_within(10)
        assert blocked.error is not None
        assert "tuple concurrently updated" in str(blocked.error)
        second.rollback()


@pytest.mark.parametrize("macro", ["copy", "grant"])
def test_present_grants_write_nothing_and_never_wait(pg_url, admin_url, rendered, macro):
    _setup_schemas(pg_url, admin_url, derived_grant=True)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        before = (_xmin(cur, "marts_shop"), _xmin(cur, "derived_shop"))
    first, second = _begin(pg_url), _begin(pg_url)
    with closing(first), closing(second):
        with first.cursor() as cur:
            cur.execute(rendered[macro])
        # The other transaction is still open: the second neither waits nor fails.
        concurrent = _InThread(second, rendered[macro])
        assert concurrent.done_within(5) and concurrent.error is None
        second.commit()
        first.commit()
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert (_xmin(cur, "marts_shop"), _xmin(cur, "derived_shop")) == before


@pytest.mark.parametrize(
    "first_macro,second_macro",
    [("copy", "copy"), ("grant", "copy"), ("copy", "grant"), ("grant", "grant")],
)
def test_missing_grants_serialize_on_the_advisory_lock(pg_url, admin_url, rendered, first_macro, second_macro):
    """A first build, or a model and another dbt process's on-run-end hook."""
    _setup_schemas(pg_url, admin_url, derived_grant=False)
    first, second = _begin(pg_url), _begin(pg_url)
    with closing(first), closing(second):
        with first.cursor() as cur:
            cur.execute(rendered[first_macro])
        blocked = _InThread(second, rendered[second_macro])
        # It waits on the advisory lock, not on the pg_namespace row.
        assert _waiting_on(admin_url, second.get_backend_pid()) == ("Lock", "advisory")
        first.commit()
        assert blocked.done_within(10)
        assert blocked.error is None, blocked.error
        second.commit()
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT has_schema_privilege('gc_reader', 'derived_shop', 'USAGE')") == [(True,)]
        if "copy" in (first_macro, second_macro):
            assert _rows(cur, "SELECT has_schema_privilege('gc_other', 'derived_shop', 'USAGE')") == [(True,)]


def test_grant_schema_usage_still_grants_public_and_skips_missing_schemas(pg_url, admin_url, rendered):
    _reset(admin_url)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA marts_shop")
        cur.execute(rendered["grant"])  # derived_shop does not exist yet
        assert _rows(cur, "SELECT has_schema_privilege('gc_reader', 'marts_shop', 'USAGE')") == [(True,)]
        cur.execute("CREATE SCHEMA derived_shop")
        cur.execute("GRANT USAGE ON SCHEMA marts_shop TO PUBLIC")
        cur.execute(rendered["copy"])
        assert _rows(
            cur,
            "SELECT count(*) FROM pg_namespace n, aclexplode(n.nspacl) a "
            "WHERE n.nspname = 'derived_shop' AND a.grantee = 0 AND a.privilege_type = 'USAGE'",
        ) == [(1,)]


def _dbt_project(tmp_path: Path, pg_url: str, extra_hooks: str = ""):
    project = tmp_path / "project"
    _write_project(project, extra_hooks)
    profiles = _profiles(tmp_path, pg_url, "grant_concurrency_test", schema="dbt_gc")
    return project, profiles


def _run(project: Path, profiles: Path, check: bool = True):
    return _run_dbt(["run", "--threads", str(MODEL_COUNT)], project, profiles, check=check)


def _overlapped(project: Path) -> bool:
    """Whether every model's run overlapped every other one (so the test tested something)."""
    results = json.loads((project / "target" / "run_results.json").read_text())["results"]
    spans = []
    for result in results:
        if not result["unique_id"].startswith("model."):
            continue
        execute = next(t for t in result["timing"] if t["name"] == "execute")
        spans.append((execute["started_at"], execute["completed_at"]))
    assert len(spans) == MODEL_COUNT
    return max(s for s, _ in spans) < min(e for _, e in spans)


@pytest.mark.spread_across_workers  # a cold dbt run
def test_old_per_model_grant_fails_parallel_models(tmp_path, pg_url, admin_url):
    """The run that failed in production, reproduced with the old statement."""
    _setup_schemas(pg_url, admin_url, derived_grant=True)
    project, profiles = _dbt_project(tmp_path, pg_url, extra_hooks=OLD_GRANT_HOOK)
    result = _run(project, profiles, check=False)
    assert result.returncode != 0
    assert "tuple concurrently updated" in result.stdout


@pytest.mark.spread_across_workers  # a cold dbt run
def test_parallel_models_of_one_domain_build_and_keep_their_readers(tmp_path, pg_url, admin_url):
    _reset(admin_url)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        # Readers of marts_shop before the first build; derived_shop does not exist yet.
        cur.execute("CREATE SCHEMA marts_shop")
        cur.execute("GRANT USAGE ON SCHEMA marts_shop TO gc_reader")
    project, profiles = _dbt_project(tmp_path, pg_url)

    # A first build: the grants are missing, so the models take the advisory
    # lock in turn (each waits for the one before to commit).
    _run(project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        derived_xmin = _xmin(cur, "derived_shop")
        cur.execute(" ".join(f"GRANT SELECT ON marts_shop.part_{i} TO gc_reader;" for i in range(MODEL_COUNT)))
    # Steady state: the rebuilds write no schema row and run fully in parallel.
    for _ in range(2):
        _run(project, profiles)
        assert _overlapped(project)

    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _xmin(cur, "derived_shop") == derived_xmin
        for role in READERS:
            assert _rows(
                cur,
                f"SELECT has_schema_privilege('{role}', 'marts_shop', 'USAGE'), "
                f"has_schema_privilege('{role}', 'derived_shop', 'USAGE')",
            ) == [(True, True)], role
    reader = psycopg2.connect(pg_url.replace(f"://{SYNC_ROLE}:unused@", "://gc_reader@"))
    reader.autocommit = True
    with closing(reader), reader.cursor() as cur:
        for i in range(MODEL_COUNT):
            assert _rows(cur, f"SELECT id FROM marts_shop.part_{i}") == [(i,)]
    other = psycopg2.connect(pg_url.replace(f"://{SYNC_ROLE}:unused@", "://gc_other@"))
    other.autocommit = True
    with closing(other), other.cursor() as cur:
        # USAGE only: a view nobody granted it stays closed.
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            cur.execute("SELECT id FROM marts_shop.part_0")
