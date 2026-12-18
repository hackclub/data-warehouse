"""The strict SQL guard for scoped callers (db.validate_scoped_sql), without a database."""

import json
import re
from pathlib import Path

import pytest

pytest.importorskip("psycopg_pool")

from db import (  # noqa: E402
    SCOPED_CATALOG_UNPREFIXED_SCHEMAS,
    SQLValidationError,
    validate_scoped_sql,
)
from scoped import SCOPED_NOT_FOUND, ScopedNotPermitted, redact_schema_names  # noqa: E402

ALLOWED = frozenset({
    "base_orchard_alpha", "base_airtable_unified_ysws_projects_db", "marts_timeline",
})


def check(sql: str) -> None:
    validate_scoped_sql(sql, ALLOWED)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM base_orchard_alpha.projects LIMIT 5",
    'SELECT p."createdAt" FROM base_orchard_alpha."Projects" p WHERE p.id > 3',
    'SELECT count(*) FROM "base_airtable_unified_ysws_projects_db".approved_projects',
    "SELECT * FROM marts_timeline.events_for('orchard', 'u1', now() - interval '7 days')",
    "WITH x AS (SELECT id FROM base_orchard_alpha.projects) SELECT x.id FROM x",
    "TABLE base_orchard_alpha.projects",
    "VALUES (1), (2)",
    "SELECT 1;",
    "SELECT 'pg_class; SET ROLE x' AS text_is_fine",
    "SELECT 1 -- information_schema in a comment\n",
    "/* warehouse-mcp Example Member */ SELECT 1",
    "SELECT * FROM base_orchard_alpha.projects ORDER BY id FETCH FIRST 3 ROWS ONLY",
    "SELECT s.n FROM (SELECT 1 AS n) s",
    "SELECT COALESCE(a, 0), NULLIF(b, ''), GREATEST(1, 2), LEAST(1, 2), EXTRACT(EPOCH FROM now()), CAST(1 AS numeric(10, 2)) FROM base_orchard_alpha.projects",
    "SELECT lower(trim(id::varchar(20))), count(*) FILTER (WHERE id > 0) OVER (PARTITION BY id) FROM base_orchard_alpha.projects",
    "WITH cte(a, b) AS (SELECT 1, 2), cte2(c) AS (SELECT 3) SELECT a, b, c FROM cte, cte2",
    "SELECT u.val FROM unnest(ARRAY[1, 2]) AS u(val)",
    "SELECT s.n FROM (SELECT 1) s(n)",
    "SELECT * FROM base_orchard_alpha.projects WHERE id IN (1, 2) AND EXISTS (SELECT 1)",
    "SELECT date(now()), int4('1'), text(123)",
    "SELECT json_extract_path_text('{\"a\": 1}'::json, 'a'), jsonb_extract_path('{\"a\": 1}'::jsonb, 'a'), jsonb_extract_path_text('{\"a\": 1}'::jsonb, 'a')",
    "SELECT * FROM base_orchard_alpha.projects TABLESAMPLE SYSTEM (10)",
    "SELECT * FROM base_orchard_alpha.projects TABLESAMPLE BERNOULLI (10)",
    "SELECT * FROM base_orchard_alpha.projects TABLESAMPLE SYSTEM (10) REPEATABLE (42)",
    "SELECT * FROM base_orchard_alpha.projects p(id, created_at)",
    "SELECT * FROM (SELECT 1) s(n) JOIN (SELECT 1) t(m) ON s.n = t.m",
    "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT n FROM t",
    "WITH c(a) AS MATERIALIZED (SELECT id FROM base_orchard_alpha.projects) SELECT a FROM c",
    "WITH c(a) AS NOT MATERIALIZED (SELECT id FROM base_orchard_alpha.projects) SELECT a FROM c",
    "SELECT * FROM ROWS FROM (unnest(ARRAY[1, 2]), generate_series(1, 2)) WITH ORDINALITY AS t(a, b, ord)",
    # Ordinary column names that collide with 0-arg excluded functions must still pass.
    "SELECT p.version FROM base_orchard_alpha.projects p",
    "SELECT version, p.current_user FROM base_orchard_alpha.projects p",
    "SELECT base_orchard_alpha.projects.version FROM base_orchard_alpha.projects",
    # Legitimate composite field selection via A_Indirection must still pass.
    "SELECT (p).id FROM base_orchard_alpha.projects p",
    "SELECT ((p)).id FROM base_orchard_alpha.projects p",
    "SELECT (jsonb_each(p.data)).key FROM base_orchard_alpha.projects p",
    "SELECT (jsonb_populate_record(NULL::base_orchard_alpha.projects, '{}')).id",
    "SELECT (ROW(1,2)).f1",
    "SELECT (p.addr).city FROM base_orchard_alpha.projects p",
])
def test_plain_reads_of_allowed_schemas_pass(sql):
    check(sql)


@pytest.mark.parametrize("sql", [
    "RESET ROLE",
    "SET ROLE hc_warehouse_mcp_scoped",
    "SET LOCAL ROLE wh_u_0123456789abcdef",
    "SET search_path TO base_hcb",
    "SELECT set_config('role', 'postgres', true)",
    "SELECT pg_catalog.set_config('role', 'x', false)",
    'SELECT "set_config"(\'role\', \'x\', true)',
    "SHOW search_path",
    "SHOW ALL",
    "DO $$ BEGIN PERFORM 1; END $$",
    "COPY base_orchard_alpha.projects TO STDOUT",
    "SELECT query_to_xml('select * from base_hcb.t', true, true, '')",
    "SELECT * FROM ts_stat('select v from base_hcb.t')",
    "SELECT 1; SELECT 2",
    "SELECT 1; RESET ROLE",
    "SELECT 1;;",
    "EXPLAIN SELECT * FROM marts_timeline.events",
    "EXPLAIN ANALYZE SELECT 1",
    "SELECT * FROM pg_namespace",
    "SELECT * FROM pg_catalog.pg_namespace",
    "SELECT rolname FROM pg_roles",
    'SELECT * FROM "pg_class"',
    "SELECT * FROM information_schema.schemata",
    'SELECT * FROM "information_schema".tables',
    "SELECT to_regclass('base_hcb.transactions')",
    "SELECT to_regnamespace('base_hcb')",
    "SELECT pg_catalog.to_regrole('postgres')",
    "SELECT has_schema_privilege('base_hcb', 'USAGE')",
    "SELECT has_table_privilege('base_hcb.t', 'SELECT')",
    "SELECT pg_has_role('postgres', 'MEMBER')",
    "SELECT 'base_hcb.t'::regclass",
    "SELECT 'base_hcb'::regnamespace",
    "SELECT CAST('base_hcb.t' AS regclass)",
    "SELECT 'x'::text::\"regclass\"",
    "SELECT 16384::oid::regclass",
    "SELECT 'postgres'::regrole",
    "SELECT obj_description(2200, 'pg_namespace')",
    "SELECT format_type(16400, NULL)",
    "SELECT nextval('base_hcb.seq')",
    "SELECT pg_relation_size('base_hcb.t')",
    "SELECT row_security_active('base_hcb.t')",
    "SELECT util_schema_markdown('base_hcb')",
    "SELECT util_introspect_schema('base_hcb', 5)",
    'SELECT "util_schema_markdown"(\'base_hcb\')',
    "SELECT custom_public_helper('base_hcb')",
    "SELECT * FROM custom_table_fn('base_hcb')",
    "SELECT (ARRAY[1, 2])[1:custom_public_helper('base_hcb')]",
    "SELECT overlay('' PLACING util_schema_markdown(s) FROM 1) FROM (SELECT 'x' s) q",
    "SELECT 'a' BETWEEN SYMMETRIC util_schema_markdown(s) AND 'z' FROM (SELECT 'x' s) q",
    "SELECT 'x' SIMILAR TO util_schema_markdown(s) FROM (SELECT 'x' s) q",
    "SELECT trim(BOTH util_schema_markdown(s) FROM 'x') FROM (SELECT 'x' s) q",
    "SELECT trim(LEADING util_schema_markdown(s) FROM 'x') FROM (SELECT 'x' s) q",
    "SELECT trim(TRAILING util_schema_markdown(s) FROM 'x') FROM (SELECT 'x' s) q",
    "SELECT * FROM base_orchard_alpha.projects FETCH FIRST util_schema_markdown(s) ROWS ONLY",
    "SELECT (1) util_x(1)",
    "SELECT * FROM leak_rows('base_hcb') AS (t text)",
    "SELECT * FROM base_orchard_alpha.projects JOIN base_orchard_alpha.t ON util_schema_markdown(s) = 'x'",
    "SELECT * FROM base_orchard_alpha.projects TABLESAMPLE custom_sample(10)",
    # Extension functions in public (pgcrypto, xxhash, rowhash) are intentionally
    # refused for scoped callers (only pg_catalog + allowed_schemas are permitted).
    "SELECT digest('abc', 'sha256')",
    "SELECT xxh64('abc')",
    # IS [NOT] DISTINCT FROM must not open a FROM clause or treat CASE/NOT as a table.
    "SELECT CASE WHEN 1 IS DISTINCT FROM CASE util_schema_markdown(s) WHEN 'x' THEN 1 END THEN 0 ELSE 1 END FROM (SELECT 'x' s) q",
    "SELECT 1 IS NOT DISTINCT FROM CASE util_schema_markdown(s) WHEN 'x' THEN 1 END FROM (SELECT 'x' s) q",
    "SELECT true IS DISTINCT FROM NOT util_schema_markdown(s)::bool FROM (SELECT 'x' s) q",
    "SELECT true IS NOT DISTINCT FROM NOT util_schema_markdown(s)::bool FROM (SELECT 'x' s) q",
    "SELECT 1 FROM base_orchard_alpha.projects WHERE 1 IS DISTINCT FROM CASE util_schema_markdown(s) WHEN 'x' THEN 1 END",
    "SELECT 1 FROM base_orchard_alpha.projects ORDER BY 1 IS DISTINCT FROM NOT util_schema_markdown(s)::bool",
    "SELECT (SELECT 1 IS DISTINCT FROM CASE util_schema_markdown(s) WHEN 'x' THEN 1 END) FROM (SELECT 'x' s) q",
    # Excluded pg_catalog functions (loread, system_user).
    "SELECT loread(0, 1)",
    "SELECT system_user()",
    # left()/right() inside JOIN ON must not be misread as LEFT/RIGHT JOIN.
    "SELECT 'x' FROM (SELECT 'a' s) q JOIN (SELECT 'y' t) r ON left(s, 0) || util_schema_markdown(s) = 'x'",
    "SELECT 'x' FROM (SELECT 'a' s) q JOIN (SELECT 'y' t) r ON right(s, 0) || util_schema_markdown(s) = 'x'",
    "SELECT 'x' FROM (SELECT 'a' s) q JOIN (SELECT 'y' t) r ON q.s = r.t || left(s, 1) || util_schema_markdown(s)",
    # Additional AST forms: typed literals, array casts, coldeflist types, ROWS FROM, LATERAL, XMLTABLE.
    "SELECT regclass 'base_hcb.t'",
    "SELECT ARRAY['base_hcb.t']::regclass[]",
    "SELECT CAST(ARRAY['base_hcb.t'] AS regclass[])",
    "SELECT * FROM json_to_record('{\"a\": 1}') AS t(a regclass)",
    "SELECT * FROM ROWS FROM (util_schema_markdown('base_hcb') AS (t text))",
    "SELECT * FROM LATERAL (SELECT util_schema_markdown('base_hcb')) sub",
    "SELECT * FROM XMLTABLE('/a' PASSING (util_schema_markdown('base_hcb')::xml) COLUMNS x text PATH '.')",
    "SELECT * FROM JSON_TABLE(util_schema_markdown('base_hcb'), '$' COLUMNS (a int PATH '$.a'))",
    "SELECT XMLSERIALIZE(CONTENT x AS regclass) FROM base_orchard_alpha.projects",
    "SELECT JSON_VALUE(util_schema_markdown('x'), '$' RETURNING regclass)",
    "SELECT CURRENT_CATALOG",
    "SELECT CURRENT_SCHEMA",
    "SELECT pg_catalog.version()",
    "SELECT * FROM base_orchard_alpha.projects TABLESAMPLE SYSTEM (10) REPEATABLE (util_schema_markdown('base_hcb'))",
    # Attribute notation (expr).fn invokes fn(expr) in Postgres without parsing as FuncCall.
    "SELECT ('search_path').current_setting",
    "SELECT ('server_version').current_setting",
    "SELECT ('default').ts_token_type",
    "SELECT ('1'::xid).mxid_age",
    'SELECT (\'x\')."current_setting"',
    "SELECT ('base_hcb').util_schema_markdown",
    "SELECT (q.s).util_schema_markdown FROM (SELECT 'base_hcb' s) q",
    "SELECT p.current_setting FROM base_orchard_alpha.projects p",
    # Unparseable / malformed SQL must be refused rather than slipping through.
    "SELECT FROM",
    "SELECT (1",
    "SELECT 1 +",
])
def test_session_catalog_and_text_execution_escapes_are_refused(sql):
    with pytest.raises(SQLValidationError):
        check(sql)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM base_hcb.transactions",
    "SELECT * FROM base_slack.messages",
    "SELECT * FROM ops.warehouse_access_person_schemas",
    "SELECT * FROM private.secrets",
    "SELECT * FROM base_orchard_beta.projects",
    "SELECT * FROM base_airtable_one.records",
    "SELECT * FROM marts_finance.revenue",
    "SELECT * FROM derived_finance.revenue",
    "SELECT * FROM public.anything",
    'SELECT * FROM "base_hcb"."transactions"',
    "SELECT * FROM base_orchard_alpha.projects JOIN base_hcb.t ON true",
    "SELECT * FROM warehouse.base_hcb.transactions",
    "SELECT x FROM base_orchard_alpha.projects WHERE id IN (SELECT id FROM base_nonexistent.t)",
    "SELECT NULL::base_hcb.t",
    "SELECT base_hcb.f()",
    "SELECT public.util_schema_markdown('base_hcb')",
    "SELECT some_other_schema.f('base_hcb')",
    # Catalog schemas without a base_/marts_/derived_ prefix, such as the finance
    # compatibility views, are refused by the guard, not left to PostgreSQL.
    "SELECT * FROM finance_2026.major_gifts",
    'SELECT * FROM "finance_2026"."major_gifts"',
    "SELECT * FROM FINANCE_2026.major_gifts",
    "SELECT * FROM base_orchard_alpha.projects JOIN finance_2026.major_gifts ON true",
    "SELECT * FROM warehouse.finance_2026.major_gifts",
    "SELECT finance_2026.f()",
    "SELECT * FROM review.t",
    "SELECT * FROM loops_staging.t",
    "SELECT * FROM ops_metabase_uploads.t",
    # Arbitrary non-schema-shaped schema names in RangeVar / TypeName / OPERATOR must also be refused.
    "SELECT * FROM other_schema.secret_table",
    "SELECT * FROM base_orchard_alpha.projects JOIN analytics.secret_table ON true",
    "TABLE analytics.secret_table",
    "SELECT NULL::analytics.custom_type",
    "SELECT 1 OPERATOR(public.+) 2",
    "SELECT 1 OPERATOR(public.=) ANY(ARRAY[1])",
    "SELECT id FROM base_orchard_alpha.projects ORDER BY id USING OPERATOR(public.<)",
    "SELECT 'a' COLLATE public.\"C\"",
])
def test_schemas_outside_the_scope_read_as_not_found(sql):
    with pytest.raises(ScopedNotPermitted) as caught:
        check(sql)
    assert str(caught.value) == SCOPED_NOT_FOUND


OID_ARRAY_TYPES = (
    "_regclass", "_regnamespace", "_regrole", "_regproc", "_regprocedure", "_regoper",
    "_regoperator", "_regtype", "_regconfig", "_regdictionary", "_regcollation",
)


@pytest.mark.parametrize("name", OID_ARRAY_TYPES)
@pytest.mark.parametrize("template", [
    "SELECT '{{base_hcb}}'::{name}",
    "SELECT '{{16384}}'::{name}",
    "SELECT ARRAY[16384]::oid[]::{name}",
    "SELECT CAST('{{base_hcb}}' AS {name})",
    "SELECT '{{base_hcb}}'::\"{name}\"",
    "SELECT ARRAY[16384]::oid[]::\"{name}\"",
    "SELECT '{{base_hcb}}'::{upper}",
])
def test_object_identifier_array_types_are_refused(template, name):
    # The array of an object-identifier type looks names up like the type itself.
    with pytest.raises(SQLValidationError):
        check(template.format(name=name, upper=name.upper()))


@pytest.mark.parametrize("sql", [
    "SELECT _region FROM base_orchard_alpha.projects",
    'SELECT "_region" FROM base_orchard_alpha.projects',
    "SELECT _registered_at FROM base_orchard_alpha.projects",
    'SELECT "_registered_at" FROM base_orchard_alpha.projects',
    "SELECT p._region, p._registered_at FROM base_orchard_alpha.projects p",
    "SELECT region, registered_at, regular FROM base_orchard_alpha.projects",
])
def test_columns_that_start_like_an_object_identifier_type_are_allowed(sql):
    check(sql)


def test_a_real_and_a_made_up_unpermitted_schema_fail_identically():
    errors = []
    for sql in ("SELECT * FROM base_hcb.transactions", "SELECT * FROM base_no_such_thing.transactions"):
        with pytest.raises(ScopedNotPermitted) as caught:
            check(sql)
        errors.append(str(caught.value))
    assert errors[0] == errors[1] == SCOPED_NOT_FOUND


def test_closed_and_missing_unprefixed_schemas_fail_identically():
    errors = []
    for sql in ("SELECT * FROM finance_2026.major_gifts", "SELECT * FROM base_no_such_thing.t"):
        with pytest.raises(ScopedNotPermitted) as caught:
            check(sql)
        errors.append(str(caught.value))
    assert errors[0] == errors[1] == SCOPED_NOT_FOUND


CATALOG = Path(__file__).resolve().parents[1] / "warehouse_catalog.json"
PREFIXED = re.compile(r"^(base|marts|derived)_")


def test_unprefixed_schemas_match_warehouse_catalog():
    # The Docker image is built from warehouse-mcp/ alone, so the names are copied.
    if not CATALOG.exists():
        pytest.skip("warehouse_catalog.json is outside this checkout")
    schemas = json.loads(CATALOG.read_text())["schemas"]
    expected = {s["name"] for s in schemas if not PREFIXED.match(s["name"])}
    assert SCOPED_CATALOG_UNPREFIXED_SCHEMAS == expected


def test_every_unprefixed_catalog_schema_is_refused():
    for schema in sorted(SCOPED_CATALOG_UNPREFIXED_SCHEMAS):
        with pytest.raises(ScopedNotPermitted):
            check(f"SELECT * FROM {schema}.t")


def test_the_guard_does_not_depend_on_what_exists():
    # An alias that looks like a schema is refused whether or not such a schema
    # exists, so the guard can never answer "does base_x exist?".
    with pytest.raises(ScopedNotPermitted):
        check("SELECT base_x.n FROM (SELECT 1 AS n) base_x")


def test_redaction_keeps_visible_names_and_hides_the_rest():
    visible = ALLOWED.__contains__
    text = "Superseded: use base_orchard_beta; base_orchard_alpha moved; see ops.foo and marts_timeline."
    assert redact_schema_names(text, visible) == (
        "Superseded: use [another schema]; base_orchard_alpha moved; see [another schema].foo "
        "and marts_timeline."
    )


def test_scoped_url_comes_from_either_name_and_is_never_the_full_login(monkeypatch):
    import db

    for name in ("WAREHOUSE_SCOPED_URL", "WAREHOUSE_MCP_SCOPED_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgresql://full@127.0.0.1/wh")
    assert db.get_scoped_connection_url() is None
    monkeypatch.setenv("WAREHOUSE_SCOPED_URL", "  ")
    assert db.get_scoped_connection_url() is None
    monkeypatch.setenv("WAREHOUSE_MCP_SCOPED_URL", "postgresql://scoped@127.0.0.1/wh")
    assert db.get_scoped_connection_url() == "postgresql://scoped@127.0.0.1/wh"
    monkeypatch.setenv("WAREHOUSE_SCOPED_URL", "postgresql://scoped2@127.0.0.1/wh")
    assert db.get_scoped_connection_url() == "postgresql://scoped2@127.0.0.1/wh"
