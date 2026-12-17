"""Explicit schema-level read grants for hc_warehouse_mcp, hc_warehouse_agent, and hc_warehouse_ops_query.

Replaces ``pg_read_all_data`` on the warehouse's full-read logins so none of
them can read ``pg_catalog.pg_authid`` (SCRAM verifiers),
``pg_catalog.pg_statistic`` (ANALYZE samples from RLS-hidden ``private.*``
tables), or ``private`` / ``ops_metabase_uploads`` / ``internal``.

Instead, each login holds:
- ``USAGE`` on every non-hidden data schema (``base_*``, ``derived_*``,
  ``marts_*``, ``finance_2026``, etc.), ``SELECT`` on every table/view/matview
  in those schemas, ``EXECUTE`` on routines in ``marts_timeline``, and
  ``ALTER DEFAULT PRIVILEGES`` for the table creators (``hc_warehouse_dagster``,
  ``postgres``, ``fivetran``) so newly created tables stay readable
  automatically;
- ``USAGE`` on ``ops`` plus ``SELECT`` on the exact allow-listed ``ops`` tables
  ``warehouse-mcp`` and ``marts_ops`` views read (for ``hc_warehouse_mcp``), or
  all ``ops`` tables for operational triage and ops queries (for
  ``hc_warehouse_agent`` and ``hc_warehouse_ops_query``);
- NO ``USAGE`` or ``SELECT`` on ``private``, ``ops_metabase_uploads``, or
  ``internal``, and NO ``pg_read_all_data`` membership.

``reconcile_full_reader_grants`` runs inside ``warehouse_access_reconcile_job``
(every 15 minutes, isolated so its errors never block the per-person scoped
reconcile), keeping newly created ``base_*``, ``derived_*``, and ``marts_*``
schemas readable without ``pg_read_all_data``.
"""

from __future__ import annotations

from typing import Any, Callable, Sequence

from psycopg2 import sql

from orpheus_engine.warehouse_catalog import HIDDEN_SCHEMAS

AGENT_ROLE = "hc_warehouse_agent"
MCP_ROLE = "hc_warehouse_mcp"
OPS_QUERY_ROLE = "hc_warehouse_ops_query"
FULL_READER_ROLES: tuple[str, ...] = (MCP_ROLE, AGENT_ROLE, OPS_QUERY_ROLE)

# Only the sync login may hold pg_read_all_data; every reader login uses explicit grants.
PG_READ_ALL_DATA_ALLOWLIST: frozenset[str] = frozenset({"hc_warehouse_dagster"})

# Logins that create tables in data schemas (syncs/dbt as hc_warehouse_dagster,
# admin fixes as postgres, legacy snapshots as fivetran).
TABLE_CREATORS: tuple[str, ...] = ("hc_warehouse_dagster", "postgres", "fivetran")
OPS_TABLE_CREATORS: tuple[str, ...] = ("hc_warehouse_dagster", "hc_warehouse_ops", "postgres")

# Hidden schemas that neither full-reader login may use or read at all.
# ``ops`` is handled separately (allow-listed for MCP, read-only for agent).
DENIED_SCHEMAS: tuple[str, ...] = tuple(s for s in HIDDEN_SCHEMAS if s != "ops")
NON_DATA_SCHEMAS: tuple[str, ...] = (
    "pg_catalog",
    "information_schema",
    "public",
    *HIDDEN_SCHEMAS,
)

# Exact tables in ``ops`` that warehouse-mcp (and the security_invoker views in
# ``marts_ops``) query. Anything else in ``ops`` is denied to hc_warehouse_mcp.
MCP_OPS_TABLES: tuple[str, ...] = (
    "airtable_sync_state",
    "airtable_sync_table_status",
    "asset_sync_status",
    "orchard_catalog_databases",
    "orchard_catalog_history",
    "orchard_sync_state",
    "orchard_sync_table_status",
    "timeline_mappings",
    "warehouse_access_person_schemas",
    "warehouse_access_reconcile_runs",
)

FORBIDDEN_CATALOG_TABLES: tuple[str, ...] = (
    "pg_catalog.pg_authid",
    "pg_catalog.pg_statistic",
)

TABLE_RELKINDS: tuple[str, ...] = ("r", "p", "v", "m", "f")
WRITE_PRIVILEGES: tuple[str, ...] = (
    "INSERT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "REFERENCES",
    "TRIGGER",
)
GRANT_CHUNK_SIZE = 500


def _quote_ident(name: str) -> str:
    if not isinstance(name, str) or not name or "\x00" in name:
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    if not isinstance(value, str) or "\x00" in value:
        raise ValueError("Invalid SQL literal")
    escaped = value.replace("'", "''")
    if "\\" in escaped:
        return "E'" + escaped.replace("\\", "\\\\") + "'"
    return "'" + escaped + "'"


def is_data_schema(schema_name: str) -> bool:
    """True for a warehouse data schema readable by full-reader logins."""
    if not schema_name:
        return False
    if schema_name.startswith("pg_") or schema_name in NON_DATA_SCHEMAS:
        return False
    return True


def render_explicit_grants_sql(role_name: str, *, include_all_ops: bool) -> list[str]:
    """Render SQL statements that replace pg_read_all_data with explicit schema grants.

    Intended to run inside a single transaction as a superuser (via
    ``bin/warehouse-admin-psql`` or ``provision_warehouse_agent_login.py``).
    """
    role = _quote_ident(role_name)
    non_data = ", ".join(_quote_literal(s) for s in NON_DATA_SCHEMAS)
    denied = ", ".join(_quote_literal(s) for s in DENIED_SCHEMAS)
    creators = ", ".join(_quote_literal(c) for c in TABLE_CREATORS)
    ops_creators = ", ".join(_quote_literal(c) for c in OPS_TABLE_CREATORS)
    mcp_ops = ", ".join(_quote_literal(t) for t in MCP_OPS_TABLES)

    lines = [
        f"REVOKE pg_read_all_data FROM {role};",
        # Strip every privilege and default privilege on denied hidden schemas.
        "DO $$ DECLARE s text; c text; BEGIN",
        f"  FOREACH s IN ARRAY ARRAY[{denied}] LOOP",
        "    IF EXISTS (SELECT FROM pg_namespace WHERE nspname = s) THEN",
        f"      EXECUTE format('REVOKE ALL ON SCHEMA %I FROM {role}', s);",
        f"      EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM {role}', s);",
        f"      EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM {role}', s);",
        f"      EXECUTE format('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA %I FROM {role}', s);",
        f"      FOREACH c IN ARRAY ARRAY[{ops_creators}] LOOP",
        "        IF EXISTS (SELECT FROM pg_roles WHERE rolname = c) THEN",
        f"          EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON TABLES FROM {role}', c, s);",
        "        END IF;",
        "      END LOOP;",
        "    END IF;",
        "  END LOOP;",
        "END $$;",
        # Grant USAGE, SELECT, and default privileges on every existing data schema.
        "DO $$ DECLARE s text; c text; BEGIN",
        "  FOR s IN",
        "    SELECT nspname FROM pg_namespace",
        f"    WHERE nspname NOT IN ({non_data})",
        r"      AND nspname NOT LIKE 'pg\_%'",
        "    ORDER BY nspname",
        "  LOOP",
        f"    EXECUTE format('GRANT USAGE ON SCHEMA %I TO {role}', s);",
        f"    EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO {role}', s);",
        "    IF s = 'marts_timeline' THEN",
        f"      EXECUTE format('GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA %I TO {role}', s);",
        "    END IF;",
        f"    FOREACH c IN ARRAY ARRAY[{creators}] LOOP",
        "      IF EXISTS (SELECT FROM pg_roles WHERE rolname = c) THEN",
        f"        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO {role}', c, s);",
        "      END IF;",
        "    END LOOP;",
        "  END LOOP;",
        "END $$;",
    ]

    # Configure ops schema grants (all ops tables for agent; allow-listed tables for MCP).
    if include_all_ops:
        lines += [
            "DO $$ DECLARE c text; BEGIN",
            "  IF EXISTS (SELECT FROM pg_namespace WHERE nspname = 'ops') THEN",
            f"    REVOKE ALL ON SCHEMA ops FROM {role};",
            f"    REVOKE ALL ON ALL TABLES IN SCHEMA ops FROM {role};",
            f"    REVOKE ALL ON ALL SEQUENCES IN SCHEMA ops FROM {role};",
            f"    GRANT USAGE ON SCHEMA ops TO {role};",
            f"    GRANT SELECT ON ALL TABLES IN SCHEMA ops TO {role};",
            f"    FOREACH c IN ARRAY ARRAY[{ops_creators}] LOOP",
            "      IF EXISTS (SELECT FROM pg_roles WHERE rolname = c) THEN",
            f"        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA ops GRANT SELECT ON TABLES TO {role}', c);",
            "      END IF;",
            "    END LOOP;",
            "  END IF;",
            "END $$;",
        ]
    else:
        lines += [
            "DO $$ DECLARE t text; c text; BEGIN",
            "  IF EXISTS (SELECT FROM pg_namespace WHERE nspname = 'ops') THEN",
            f"    REVOKE ALL ON SCHEMA ops FROM {role};",
            f"    REVOKE ALL ON ALL TABLES IN SCHEMA ops FROM {role};",
            f"    REVOKE ALL ON ALL SEQUENCES IN SCHEMA ops FROM {role};",
            f"    FOREACH c IN ARRAY ARRAY[{ops_creators}] LOOP",
            "      IF EXISTS (SELECT FROM pg_roles WHERE rolname = c) THEN",
            f"        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA ops REVOKE ALL ON TABLES FROM {role}', c);",
            "      END IF;",
            "    END LOOP;",
            f"    GRANT USAGE ON SCHEMA ops TO {role};",
            f"    FOREACH t IN ARRAY ARRAY[{mcp_ops}] LOOP",
            "      IF EXISTS (",
            "        SELECT FROM pg_class cl JOIN pg_namespace ns ON ns.oid = cl.relnamespace",
            "        WHERE ns.nspname = 'ops' AND cl.relname = t AND cl.relkind IN ('r', 'p', 'v', 'm', 'f')",
            "      ) THEN",
            f"        EXECUTE format('GRANT SELECT ON TABLE ops.%I TO {role}', t);",
            "      END IF;",
            "    END LOOP;",
            "  END IF;",
            "END $$;",
        ]
    return lines


def grant_schema_to_full_readers(
    cur: Any,
    schema_name: str,
    roles: Sequence[str] = FULL_READER_ROLES,
) -> None:
    """Opt-in helper to grant USAGE, SELECT, and default table SELECT on a newly created data schema.

    Skips hidden or system schemas, skips roles that do not exist (e.g., in
    throwaway test DBs), and skips grants that are already present. Automated
    coverage for newly created schemas is provided by
    ``reconcile_full_reader_grants`` inside ``warehouse_access_reconcile_job``.
    """
    if not is_data_schema(schema_name):
        return
    cur.execute(
        "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s) ORDER BY rolname",
        (list(roles),),
    )
    present_roles = [r[0] for r in cur.fetchall()]
    if not present_roles:
        return
    schema_id = sql.Identifier(schema_name)
    for role in present_roles:
        role_id = sql.Identifier(role)
        cur.execute(
            """
            SELECT EXISTS (
                SELECT 1 FROM pg_namespace n, aclexplode(n.nspacl) a
                WHERE n.nspname = %s AND a.grantee = %s::regrole AND a.privilege_type = 'USAGE'
            )
            """,
            (schema_name, role),
        )
        if not cur.fetchone()[0]:
            cur.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema_id, role_id))
        cur.execute(
            sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(schema_id, role_id)
        )
        cur.execute(
            sql.SQL(
                "ALTER DEFAULT PRIVILEGES IN SCHEMA {} GRANT SELECT ON TABLES TO {}"
            ).format(schema_id, role_id)
        )


def reconcile_full_reader_grants(
    conn: Any,
    roles: Sequence[str] = FULL_READER_ROLES,
    *,
    log: Callable[[str], None] | None = None,
) -> dict[str, int]:
    """Grant any missing data-schema and allow-listed ``ops`` privileges to full readers.

    Runs as the sync/owner login (``hc_warehouse_dagster``) or a superuser.
    Idempotent: executes zero DDL statements when all grants are already present.
    """
    stats = {
        "schemas_granted": 0,
        "tables_granted": 0,
        "defaults_granted": 0,
        "ops_tables_granted": 0,
    }
    with conn.cursor() as cur:
        cur.execute("SELECT current_user")
        actor = cur.fetchone()[0]
        cur.execute(
            "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s) ORDER BY rolname",
            (list(roles),),
        )
        present_roles = [r[0] for r in cur.fetchall()]
        if not present_roles:
            return stats

        # 1. Data schemas where actor can grant (owns or inherits the schema owner).
        cur.execute(
            """
            SELECT n.nspname
            FROM pg_namespace n
            WHERE n.nspname <> ALL(%(non_data)s)
              AND n.nspname NOT LIKE 'pg\\_%%'
              AND pg_has_role(%(actor)s::regrole, n.nspowner, 'USAGE')
            ORDER BY 1
            """,
            {"non_data": list(NON_DATA_SCHEMAS), "actor": actor},
        )
        owned_schemas = [r[0] for r in cur.fetchall()]

        if owned_schemas:
            # Missing schema USAGE.
            cur.execute(
                """
                SELECT n.nspname, r.rolname
                FROM pg_namespace n
                CROSS JOIN unnest(%(roles)s::text[]) AS r(rolname)
                WHERE n.nspname = ANY(%(schemas)s)
                  AND NOT EXISTS (
                    SELECT 1 FROM aclexplode(n.nspacl) a
                    WHERE a.grantee = r.rolname::regrole AND a.privilege_type = 'USAGE'
                  )
                ORDER BY 1, 2
                """,
                {"schemas": owned_schemas, "roles": present_roles},
            )
            for schema_name, role in cur.fetchall():
                cur.execute(
                    sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                        sql.Identifier(schema_name), sql.Identifier(role)
                    )
                )
                stats["schemas_granted"] += 1

            # Missing default privileges for actor on owned data schemas.
            cur.execute(
                """
                SELECT n.nspname, pg_get_userbyid(a.grantee)
                FROM pg_default_acl d
                JOIN pg_namespace n ON n.oid = d.defaclnamespace,
                     aclexplode(d.defaclacl) a
                WHERE d.defaclrole = %(actor)s::regrole
                  AND d.defaclobjtype = 'r'
                  AND n.nspname = ANY(%(schemas)s)
                  AND a.privilege_type = 'SELECT'
                  AND pg_get_userbyid(a.grantee) = ANY(%(roles)s)
                """,
                {"actor": actor, "schemas": owned_schemas, "roles": present_roles},
            )
            have_defaults = {(r[0], r[1]) for r in cur.fetchall()}
            for schema_name in owned_schemas:
                for role in present_roles:
                    if (schema_name, role) not in have_defaults:
                        cur.execute(
                            sql.SQL(
                                "ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA {} "
                                "GRANT SELECT ON TABLES TO {}"
                            ).format(
                                sql.Identifier(actor),
                                sql.Identifier(schema_name),
                                sql.Identifier(role),
                            )
                        )
                        stats["defaults_granted"] += 1

        # 2. Missing table SELECT on any data-schema relation actor can grant.
        cur.execute(
            """
            SELECT n.nspname, c.relname, r.rolname
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            CROSS JOIN unnest(%(roles)s::text[]) AS r(rolname)
            WHERE n.nspname <> ALL(%(non_data)s)
              AND n.nspname NOT LIKE 'pg\\_%%'
              AND c.relkind = ANY(%(kinds)s)
              AND pg_has_role(%(actor)s::regrole, c.relowner, 'USAGE')
              AND NOT has_table_privilege(r.rolname, c.oid, 'SELECT')
            ORDER BY 3, 1, 2
            """,
            {
                "non_data": list(NON_DATA_SCHEMAS),
                "kinds": list(TABLE_RELKINDS),
                "actor": actor,
                "roles": present_roles,
            },
        )
        missing_by_role: dict[str, list[tuple[str, str]]] = {}
        for schema_name, relname, role in cur.fetchall():
            missing_by_role.setdefault(role, []).append((schema_name, relname))
        for role, relations in sorted(missing_by_role.items()):
            role_id = sql.Identifier(role)
            for i in range(0, len(relations), GRANT_CHUNK_SIZE):
                chunk = relations[i : i + GRANT_CHUNK_SIZE]
                cur.execute(
                    sql.SQL("GRANT SELECT ON TABLE {} TO {}").format(
                        sql.SQL(", ").join(
                            sql.SQL("{}.{}").format(sql.Identifier(s), sql.Identifier(t))
                            for s, t in chunk
                        ),
                        role_id,
                    )
                )
                stats["tables_granted"] += len(chunk)

        # 3. Allow-listed ops tables (and all ops tables for agent) owned by actor.
        cur.execute(
            "SELECT pg_has_role(%s::regrole, nspowner, 'USAGE') FROM pg_namespace WHERE nspname = 'ops'",
            (actor,),
        )
        ops_row = cur.fetchone()
        if ops_row is not None:
            can_grant_ops_schema = bool(ops_row[0])
            if can_grant_ops_schema:
                for role in present_roles:
                    cur.execute(
                        """
                        SELECT EXISTS (
                            SELECT 1 FROM pg_namespace n, aclexplode(n.nspacl) a
                            WHERE n.nspname = 'ops' AND a.grantee = %s::regrole AND a.privilege_type = 'USAGE'
                        )
                        """,
                        (role,),
                    )
                    if not cur.fetchone()[0]:
                        cur.execute(
                            sql.SQL("GRANT USAGE ON SCHEMA ops TO {}").format(sql.Identifier(role))
                        )
                        stats["schemas_granted"] += 1
            for role in present_roles:
                if role == MCP_ROLE:
                    cur.execute(
                        """
                        SELECT c.relname
                        FROM pg_class c
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = 'ops'
                          AND c.relname = ANY(%(tables)s)
                          AND c.relkind = ANY(%(kinds)s)
                          AND pg_has_role(%(actor)s::regrole, c.relowner, 'USAGE')
                          AND NOT has_table_privilege(%(role)s, c.oid, 'SELECT')
                        ORDER BY 1
                        """,
                        {
                            "tables": list(MCP_OPS_TABLES),
                            "kinds": list(TABLE_RELKINDS),
                            "actor": actor,
                            "role": role,
                        },
                    )
                else:
                    cur.execute(
                        """
                        SELECT c.relname
                        FROM pg_class c
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = 'ops'
                          AND c.relkind = ANY(%(kinds)s)
                          AND pg_has_role(%(actor)s::regrole, c.relowner, 'USAGE')
                          AND NOT has_table_privilege(%(role)s, c.oid, 'SELECT')
                        ORDER BY 1
                        """,
                        {
                            "kinds": list(TABLE_RELKINDS),
                            "actor": actor,
                            "role": role,
                        },
                    )
                ops_missing = [r[0] for r in cur.fetchall()]
                if ops_missing:
                    cur.execute(
                        sql.SQL("GRANT SELECT ON TABLE {} TO {}").format(
                            sql.SQL(", ").join(
                                sql.SQL("ops.{}").format(sql.Identifier(t)) for t in ops_missing
                            ),
                            sql.Identifier(role),
                        )
                    )
                    stats["ops_tables_granted"] += len(ops_missing)
    conn.commit()
    if log and any(stats.values()):
        log(f"Reconciled full-reader grants: {stats}")
    return stats


def check_full_reader_grants(
    cur: Any,
    roles: Sequence[str] = FULL_READER_ROLES,
    *,
    check_defaults_for: Sequence[str] = ("hc_warehouse_dagster",),
    pg_read_all_data_allowlist: frozenset[str] = PG_READ_ALL_DATA_ALLOWLIST,
) -> list[str]:
    """Read-only catalog audit of full-reader grants, pg_read_all_data membership,
    and catalog isolation.

    Returns a list of human-readable failure strings (empty means clean).
    """
    failures: list[str] = []

    # Strictly bound pg_read_all_data membership to the allow-list (only the sync login).
    cur.execute(
        """
        SELECT u.rolname
        FROM pg_auth_members m
        JOIN pg_roles r ON r.oid = m.roleid
        JOIN pg_roles u ON u.oid = m.member
        WHERE r.rolname = 'pg_read_all_data'
        ORDER BY 1
        """
    )
    unexpected_read_all = [r[0] for r in cur.fetchall() if r[0] not in pg_read_all_data_allowlist]
    for member in unexpected_read_all:
        failures.append(
            f"{member}: unexpected member of pg_read_all_data "
            f"(allowed: {sorted(pg_read_all_data_allowlist)})"
        )

    # Every private table must have row-level security enabled as defense-in-depth.
    cur.execute(
        """
        SELECT format('%I.%I', n.nspname, c.relname)
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'private' AND c.relkind IN ('r', 'p') AND NOT c.relrowsecurity
        ORDER BY 1
        """
    )
    failures += [f"{row[0]} has no row-level security" for row in cur.fetchall()]

    cur.execute(
        "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s) ORDER BY 1",
        (list(check_defaults_for),),
    )
    present_creators = [r[0] for r in cur.fetchall()]

    for role in roles:
        cur.execute(
            """
            SELECT rolsuper, rolcreaterole, rolcreatedb, rolreplication, rolbypassrls
            FROM pg_roles WHERE rolname = %s
            """,
            (role,),
        )
        row = cur.fetchone()
        if row is None:
            failures.append(f"{role}: role does not exist")
            continue
        if any(row):
            failures.append(f"{role}: has a power attribute such as SUPERUSER or BYPASSRLS")

        cur.execute("SELECT pg_has_role(%s, 'pg_read_all_data', 'MEMBER')", (role,))
        if cur.fetchone()[0]:
            failures.append(f"{role}: is a member of pg_read_all_data")

        for catalog_table in FORBIDDEN_CATALOG_TABLES:
            cur.execute("SELECT has_table_privilege(%s, %s, 'SELECT')", (role, catalog_table))
            if cur.fetchone()[0]:
                failures.append(f"{role}: can SELECT {catalog_table}")

        # Denied hidden schemas: no USAGE and no SELECT on any relation.
        cur.execute(
            """
            SELECT n.nspname
            FROM pg_namespace n
            WHERE n.nspname = ANY(%(denied)s)
              AND has_schema_privilege(%(role)s, n.oid, 'USAGE')
            ORDER BY 1
            """,
            {"denied": list(DENIED_SCHEMAS), "role": role},
        )
        for (schema_name,) in cur.fetchall():
            failures.append(f"{role}: has USAGE on denied schema {schema_name}")

        cur.execute(
            """
            SELECT format('%%I.%%I', n.nspname, c.relname)
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = ANY(%(denied)s)
              AND c.relkind = ANY(%(kinds)s)
              AND has_table_privilege(%(role)s, c.oid, 'SELECT')
            ORDER BY 1
            """,
            {"denied": list(DENIED_SCHEMAS), "kinds": list(TABLE_RELKINDS), "role": role},
        )
        for (rel,) in cur.fetchall():
            failures.append(f"{role}: can SELECT denied relation {rel}")

        # Data schemas: USAGE on every data schema, CREATE on none.
        cur.execute(
            """
            SELECT n.nspname,
                   has_schema_privilege(%(role)s, n.oid, 'USAGE'),
                   has_schema_privilege(%(role)s, n.oid, 'CREATE')
            FROM pg_namespace n
            WHERE n.nspname <> ALL(%(non_data)s)
              AND n.nspname NOT LIKE 'pg\\_%%'
            ORDER BY 1
            """,
            {"non_data": list(NON_DATA_SCHEMAS), "role": role},
        )
        data_schemas = cur.fetchall()
        missing_usage = [s for s, usage, _ in data_schemas if not usage]
        unexpected_create = [s for s, _, create in data_schemas if create]
        if missing_usage:
            sample = ", ".join(missing_usage[:10])
            extra = f" (+{len(missing_usage) - 10} more)" if len(missing_usage) > 10 else ""
            failures.append(f"{role}: missing USAGE on {len(missing_usage)} data schema(s): {sample}{extra}")
        if unexpected_create:
            failures.append(f"{role}: has CREATE on schema(s): {', '.join(unexpected_create[:10])}")

        # Data relations: SELECT on every relation, no write privilege on any.
        write_expr = " OR ".join(
            f"has_table_privilege(%(role)s, c.oid, '{p}')" for p in WRITE_PRIVILEGES
        )
        cur.execute(
            f"""
            SELECT format('%%I.%%I', n.nspname, c.relname),
                   has_table_privilege(%(role)s, c.oid, 'SELECT'),
                   ({write_expr})
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname <> ALL(%(non_data)s)
              AND n.nspname NOT LIKE 'pg\\_%%'
              AND c.relkind = ANY(%(kinds)s)
            ORDER BY 1
            """,
            {"non_data": list(NON_DATA_SCHEMAS), "kinds": list(TABLE_RELKINDS), "role": role},
        )
        missing_select = []
        unexpected_write = []
        for rel, can_select, can_write in cur.fetchall():
            if not can_select:
                missing_select.append(rel)
            if can_write:
                unexpected_write.append(rel)
        if missing_select:
            sample = ", ".join(missing_select[:10])
            extra = f" (+{len(missing_select) - 10} more)" if len(missing_select) > 10 else ""
            failures.append(f"{role}: missing SELECT on {len(missing_select)} data table(s): {sample}{extra}")
        if unexpected_write:
            sample = ", ".join(unexpected_write[:10])
            failures.append(f"{role}: has write privilege on {sample}")

        # ops schema checks (only if ops exists).
        cur.execute("SELECT to_regnamespace('ops') IS NOT NULL")
        if cur.fetchone()[0]:
            cur.execute("SELECT has_schema_privilege(%s, 'ops', 'USAGE')", (role,))
            if not cur.fetchone()[0]:
                failures.append(f"{role}: missing USAGE on schema ops")
            cur.execute(
                """
                SELECT c.relname, has_table_privilege(%(role)s, c.oid, 'SELECT')
                FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'ops' AND c.relkind = ANY(%(kinds)s)
                ORDER BY 1
                """,
                {"role": role, "kinds": list(TABLE_RELKINDS)},
            )
            ops_rows = cur.fetchall()
            if role == MCP_ROLE:
                allowed = set(MCP_OPS_TABLES)
                missing_ops = [t for t, sel in ops_rows if t in allowed and not sel]
                extra_ops = [t for t, sel in ops_rows if t not in allowed and sel]
                if missing_ops:
                    failures.append(f"{role}: missing SELECT on allow-listed ops table(s): {', '.join(missing_ops)}")
                if extra_ops:
                    sample = ", ".join(extra_ops[:10])
                    extra = f" (+{len(extra_ops) - 10} more)" if len(extra_ops) > 10 else ""
                    failures.append(f"{role}: unexpected SELECT on ops table(s): {sample}{extra}")
            else:
                missing_ops = [t for t, sel in ops_rows if not sel]
                if missing_ops:
                    sample = ", ".join(missing_ops[:10])
                    failures.append(f"{role}: missing SELECT on ops table(s): {sample}")

        # Default privileges for present creators on data schemas they own.
        for creator in present_creators:
            cur.execute(
                """
                SELECT n.nspname
                FROM pg_namespace n
                WHERE n.nspname <> ALL(%(non_data)s)
                  AND n.nspname NOT LIKE 'pg\\_%%'
                  AND n.nspowner = %(creator)s::regrole
                  AND NOT EXISTS (
                    SELECT 1
                    FROM pg_default_acl d, aclexplode(d.defaclacl) a
                    WHERE d.defaclrole = %(creator)s::regrole
                      AND d.defaclnamespace = n.oid
                      AND d.defaclobjtype = 'r'
                      AND a.grantee = %(role)s::regrole
                      AND a.privilege_type = 'SELECT'
                  )
                ORDER BY 1
                """,
                {"non_data": list(NON_DATA_SCHEMAS), "creator": creator, "role": role},
            )
            missing_def = [r[0] for r in cur.fetchall()]
            if missing_def:
                sample = ", ".join(missing_def[:10])
                extra = f" (+{len(missing_def) - 10} more)" if len(missing_def) > 10 else ""
                failures.append(
                    f"{role}: missing default SELECT for creator {creator} on {len(missing_def)} schema(s): {sample}{extra}"
                )

    return failures
