"""validate_sql: keywords used as column names and aliases pass; writes still do not.

The guard checks statements by position (what a statement starts with, what a WITH
query's body is, what follows a WITH list) rather than refusing a keyword anywhere
in the text. These are unit tests; test_db.py runs queries on a real Postgres.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pytest.importorskip("psycopg_pool")

sys.path.insert(0, str(Path(__file__).resolve().parent))

import db as warehouse_db  # noqa: E402


@pytest.mark.parametrize(
    "sql",
    [
        # Real columns that used to be refused (base_hackatime.repositories, deals).
        "SELECT owner, name FROM base_hackatime.repositories WHERE owner = 'hackclub'",
        "SELECT id, comment FROM deals ORDER BY comment",
        "SELECT lock, load, set, delete, update FROM t",
        "SELECT r.owner AS owner, d.comment AS comment FROM deals d JOIN r ON r.id = d.id",
        "SELECT x AS update, y AS delete, z AS set, w AS lock, v AS load FROM t",
        "SELECT drop, alter, copy, merge, replace, refresh, security, execute, call FROM t",
        "SELECT * FROM t WHERE set = 'x' AND load > 1 ORDER BY update DESC",
        "SELECT count(*) delete FROM t",
        "SELECT (delete) FROM t",
        "SELECT (update + 1) AS n FROM t",
        "SELECT substring(comment FROM 1 FOR 5) FROM t",
        "SELECT owner, count(*) FROM t GROUP BY owner HAVING count(*) > 1",
        'SELECT "Owner", "commentText" FROM base_orchard_x."Projects"',
        # Statement keywords inside strings, comments and quoted identifiers.
        "SELECT 'DELETE FROM t; SET x = 1' AS text_only",
        "SELECT 1 -- INSERT INTO t\n",
        'SELECT "INTO", "FOR" FROM t',
        # CTEs, set operations and other read-only shapes.
        "WITH owner AS (SELECT 1 AS lock) SELECT lock FROM owner",
        "WITH x AS (SELECT 1) SELECT count(*) delete FROM x",
        "WITH a AS (SELECT 1), b AS MATERIALIZED (SELECT 2) SELECT * FROM a, b",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) "
        "SEARCH DEPTH FIRST BY n SET ord SELECT * FROM r",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) "
        "CYCLE n SET is_cycle USING path SELECT * FROM r",
        "SELECT * FROM (WITH a AS (SELECT 1 AS update) SELECT update FROM a) s",
        "SELECT * FROM t WINDOW w AS (PARTITION BY lock ORDER BY load)",
        "(SELECT 1) UNION (SELECT 2)",
        "SELECT ts::timestamp with time zone FROM t",
        "SELECT * FROM unnest(ARRAY[1, 2]) WITH ORDINALITY",
        "SELECT * FROM t ORDER BY a FETCH FIRST 5 ROWS WITH TIES",
        "TABLE t",
        "VALUES (1), (2)",
        "SHOW statement_timeout",
        "EXPLAIN SELECT 1",
        "EXPLAIN ANALYZE VERBOSE SELECT owner FROM t",
        "EXPLAIN (ANALYZE, BUFFERS) WITH a AS (SELECT 1) SELECT * FROM a",
        "select round(avg(x)::numeric, 2) from t;",
        "",
    ],
)
def test_reads_with_keyword_names_are_allowed(sql):
    warehouse_db.validate_sql(sql)


@pytest.mark.parametrize(
    "sql, needle",
    [
        # Data-modifying statements, where they start and inside WITH.
        ("DELETE FROM t", "DELETE"),
        ("delete from t where owner = 'x'", "DELETE"),
        ("INSERT INTO t VALUES (1)", "INSERT"),
        ("UPDATE t SET lock = true", "UPDATE"),
        ("MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE", "MERGE"),
        ("WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d", "DELETE"),
        ("WITH d AS (INSERT INTO t VALUES (1) RETURNING *) SELECT 1", "INSERT"),
        ("WITH d AS (UPDATE t SET a = 1 RETURNING *) SELECT 1", "UPDATE"),
        ("WITH d AS MATERIALIZED (UPDATE t SET a = 1 RETURNING *) SELECT 1", "UPDATE"),
        ("WITH d AS NOT MATERIALIZED (MERGE INTO t USING s ON true "
         "WHEN MATCHED THEN DELETE) SELECT 1", "MERGE"),
        ("WITH a AS (SELECT 1), d AS (DELETE FROM t RETURNING *) SELECT 1", "DELETE"),
        ("WITH a AS (SELECT 1) DELETE FROM t", "DELETE"),
        ("WITH a AS (SELECT 1), b AS (SELECT 2) UPDATE t SET x = 1", "UPDATE"),
        ("WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a", "INSERT"),
        ("WITH RECURSIVE r(n) AS (SELECT 1) CYCLE n SET c USING p DELETE FROM t", "DELETE"),
        ("WITH RECURSIVE r(n) AS (SELECT 1) SEARCH BREADTH FIRST BY n SET o "
         "UPDATE t SET x = 1", "UPDATE"),
        ("SELECT * FROM (WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d) s", "DELETE"),
        ("(WITH d AS (DELETE FROM t RETURNING *) SELECT 1)", "DELETE"),
        ("WITH a AS (WITH b AS (SELECT 1) DELETE FROM t RETURNING *) SELECT 1", "DELETE"),
        ("(DELETE FROM t)", "DELETE"),
        ("WITH d AS (/* x */ DELETE FROM t RETURNING *) SELECT 1", "DELETE"),
        # SELECT INTO creates a table; row locks.
        ("SELECT 1 INTO new_table", "INTO"),
        ("SELECT * INTO TEMP x FROM t", "INTO"),
        ("SELECT * INTO UNLOGGED TABLE x FROM t", "INTO"),
        ("SELECT * FROM t FOR UPDATE", "FOR UPDATE"),
        ("SELECT * FROM t FOR NO KEY UPDATE", "FOR UPDATE"),
        ("SELECT * FROM t FOR SHARE NOWAIT", "FOR SHARE"),
        ("SELECT * FROM t FOR KEY SHARE", "FOR SHARE"),
        # EXPLAIN only wraps reads (EXPLAIN ANALYZE runs its statement).
        ("EXPLAIN ANALYZE DELETE FROM t", "DELETE"),
        ("EXPLAIN (ANALYZE) INSERT INTO t VALUES (1)", "INSERT"),
        ("EXPLAIN CREATE TABLE x AS SELECT 1", "CREATE"),
        # Every other statement, refused where it starts.
        ("COMMENT ON TABLE t IS 'x'", "COMMENT"),
        ("LOCK TABLE t", "LOCK"),
        ("LOAD 'auto_explain'", "LOAD"),
        ("SET statement_timeout = 0", "SET"),
        ("set role postgres", "SET"),
        ("RESET ALL", "RESET"),
        ("ALTER TABLE t OWNER TO someone", "ALTER"),
        ("CREATE TABLE t (a int)", "CREATE"),
        ("DROP TABLE t", "DROP"),
        ("TRUNCATE t", "TRUNCATE"),
        ("GRANT SELECT ON t TO PUBLIC", "GRANT"),
        ("REVOKE SELECT ON t FROM PUBLIC", "REVOKE"),
        ("COPY t TO STDOUT", "COPY"),
        ("CALL p()", "CALL"),
        ("EXECUTE stmt", "EXECUTE"),
        ("PREPARE p AS SELECT 1", "PREPARE"),
        ("REFRESH MATERIALIZED VIEW v", "REFRESH"),
        ("VACUUM t", "VACUUM"),
        ("LISTEN chan", "LISTEN"),
        ("NOTIFY chan", "NOTIFY"),
        ("DISCARD ALL", "DISCARD"),
        ("IMPORT FOREIGN SCHEMA s FROM SERVER x INTO y", "IMPORT"),
        ("DECLARE c CURSOR FOR SELECT 1", "DECLARE"),
        ("(SET x = 1)", "SET"),
        ("  /* comment */ -- another\n LOCK t", "LOCK"),
        ('"select" FROM t', "must start with"),
        # Homoglyph and full-width spellings of a statement keyword.
        ("ＤＥＬＥＴＥ FROM t", "DELETE"),
        ("SЕT x = 1", "SET"),
        # One statement only, transaction control, DO.
        ("SELECT 1; DELETE FROM t", "one SQL statement"),
        ("SELECT owner FROM t; SELECT 2", "one SQL statement"),
        ("COMMIT", "COMMIT"),
        ("DO $$ BEGIN NULL; END $$", "DO blocks"),
        # Forbidden functions still apply to SELECTs.
        ("SELECT pg_read_file('postgresql.conf')", "pg_read_file"),
        ("SELECT * FROM dblink('x', 'SELECT 1') AS t(a int)", "dblink"),
        ("SELECT lo_import('/etc/passwd')", "lo_import"),
        ("SELECT owner, pg_sleep(1) FROM t", "pg_sleep"),
    ],
)
def test_writes_ddl_and_admin_statements_are_refused(sql, needle):
    with pytest.raises(warehouse_db.SQLValidationError) as raised:
        warehouse_db.validate_sql(sql)
    assert needle in str(raised.value)
