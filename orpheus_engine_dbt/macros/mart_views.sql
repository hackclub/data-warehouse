{#-
  The three layers (the same as the personal data warehouse and HCB CRM):

    base_<source>     faithful source data (Sling, dlt, Dagster syncs)
    derived_<domain>  the dbt models' materialized tables (this project)
    marts_<domain>    stable SQL views that consumers read

  publish_mart_view() runs as a post-hook on every model (dbt_project.yml). For
  a model built in derived_<domain> it creates or updates the view
  marts_<domain>.<model> as SELECT * FROM derived_<domain>.<model>, so
  dashboards, apps and readers keep the marts_* names they used when the
  models were tables there. The planner inlines the view, so a query on it
  uses the derived table's indexes and costs the same as on the table.

  It runs inside the model's transaction, after dbt has renamed the new table
  into place and before dbt drops the old one (with CASCADE). Repointing the
  view first means the drop no longer reaches it, and a reader sees the old
  rows or the new ones, never a missing relation.

  In one DO block it:
  - replaces a marts_* TABLE of the same name (the layout before the derived
    layer) with the view. No CASCADE: a view someone made on that table stops
    the run instead of being dropped silently;
  - updates an existing view with CREATE OR REPLACE VIEW, which keeps its grants;
    when the model dropped, renamed, reordered or retyped a column, Postgres
    refuses that (42P16, 42804), and the view is dropped and created again;
  - gives the view the SELECT grants the replaced table or view had, and the
    model's configured `grants`;
  - since the view is security_invoker (macros/security_invoker_views.sql),
    gives every role that may SELECT the view SELECT on the derived table, and
    every role with USAGE on marts_<domain> USAGE on derived_<domain>
    (copy_schema_usage(), a second statement). Whoever could read a marts_*
    table before can read its view after.

  Schema-level changes (creating marts_<domain>, granting USAGE) are shared by
  every model of the domain, which dbt builds in parallel: they write only what
  is missing, under one advisory lock (see "Schema grants and parallel builds"
  below).

  The view's table and column comments come from the model's YAML: the
  persist_model_docs() post-hook that runs next (macros/warehouse_docs.sql).

  A model opts out with config(meta={'mart_view': false}) (an intermediate
  table no consumer should read); say why in the model. Models without a
  custom schema, and every non-model node, get no view.
-#}
{% macro mart_schema_for(derived_schema) -%}
  marts_{{ derived_schema[('derived_' | length):] }}
{%- endmacro %}


{% macro _mart_sql_literal(value) -%}
  '{{ value | replace("'", "''") }}'
{%- endmacro %}


{% macro publish_mart_view() -%}
  {%- if not execute or model is not defined or model.resource_type != 'model' -%}
    {{ return('') }}
  {%- endif -%}
  {%- set meta = config.get('meta', {}) or {} -%}
  {%- if meta.get('mart_view', true) is false -%}
    {{ return('') }}
  {%- endif -%}
  {%- if config.get('materialized') == 'ephemeral' -%}
    {{ return('') }}
  {%- endif -%}
  {%- set derived_schema = this.schema -%}
  {%- if not derived_schema.startswith('derived_') -%}
    {{ return('') }}
  {%- endif -%}
  {%- set mart_schema = mart_schema_for(derived_schema) | trim -%}
  {%- set relation_name = this.identifier -%}
  {%- set grants = config.get('grants', {}) or {} -%}
  {%- set select_grantees = grants.get('select', []) or [] -%}
DO $publish_mart_view$
DECLARE
  derived_schema text := {{ _mart_sql_literal(derived_schema) }};
  mart_schema text := {{ _mart_sql_literal(mart_schema) }};
  relation_name text := {{ _mart_sql_literal(relation_name) }};
  source_table text := format('%I.%I', derived_schema, relation_name);
  mart_view text := format('%I.%I', mart_schema, relation_name);
  view_body text := format('SELECT * FROM %I.%I', derived_schema, relation_name);
  old_kind "char";
  old_acl aclitem[];
  view_owner oid;
  grantee record;
BEGIN
  IF to_regnamespace(quote_ident(mart_schema)) IS NULL THEN
    -- A first build: models of one domain running in parallel would race to
    -- create the schema (a unique violation in pg_namespace).
    PERFORM pg_advisory_xact_lock({{ schema_acl_lock_key() }});
    EXECUTE format('CREATE SCHEMA IF NOT EXISTS %I', mart_schema);
  END IF;

  SELECT c.relkind, c.relacl INTO old_kind, old_acl
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = mart_schema AND c.relname = relation_name;

  IF old_kind IS NULL THEN
    EXECUTE format('CREATE VIEW %s WITH (security_invoker = true) AS %s', mart_view, view_body);
  ELSIF old_kind IN ('r', 'p') THEN
    -- The marts_* table from before the derived layer; its rows are rebuilt in derived_*.
    EXECUTE format('DROP TABLE %s', mart_view);
    EXECUTE format('CREATE VIEW %s WITH (security_invoker = true) AS %s', mart_view, view_body);
  ELSIF old_kind = 'v' THEN
    BEGIN
      EXECUTE format('CREATE OR REPLACE VIEW %s WITH (security_invoker = true) AS %s', mart_view, view_body);
    EXCEPTION WHEN invalid_table_definition OR datatype_mismatch THEN
      -- A dropped, renamed, reordered or retyped column: replace the view.
      EXECUTE format('DROP VIEW %s', mart_view);
      EXECUTE format('CREATE VIEW %s WITH (security_invoker = true) AS %s', mart_view, view_body);
    END;
  ELSE
    RAISE EXCEPTION '% is a relation of kind %, not a table or view: move it out of the way first',
      mart_view, old_kind;
  END IF;

  SELECT c.relowner INTO view_owner FROM pg_class c WHERE c.oid = mart_view::regclass;

  -- Readers of the replaced table or view keep reading.
  FOR grantee IN
    SELECT DISTINCT a.grantee FROM aclexplode(old_acl) a
    WHERE a.privilege_type = 'SELECT' AND a.grantee <> view_owner
  LOOP
    EXECUTE format('GRANT SELECT ON %s TO %s', mart_view,
      CASE WHEN grantee.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(grantee.grantee)) END);
  END LOOP;

  -- security_invoker: whoever may read the view needs the table under it too.
  FOR grantee IN
    SELECT DISTINCT a.grantee FROM pg_class c, aclexplode(c.relacl) a
    WHERE c.oid = mart_view::regclass AND a.privilege_type = 'SELECT' AND a.grantee <> c.relowner
  LOOP
    EXECUTE format('GRANT SELECT ON %s TO %s', source_table,
      CASE WHEN grantee.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(grantee.grantee)) END);
  END LOOP;
END
$publish_mart_view$;
{{ copy_schema_usage(mart_schema, derived_schema) }};
{%- for grantee in select_grantees %}
GRANT SELECT ON {{ adapter.quote(mart_schema) }}.{{ adapter.quote(relation_name) }} TO {{ grantee }};
{%- endfor %}
{%- endmacro %}


{#-
  Schema grants and parallel builds.

  GRANT ... ON SCHEMA rewrites the schema's pg_namespace row even when the
  role already has the privilege, and takes no lock first. Two transactions
  that both do it on one schema collide: the second waits for the first to
  commit, then fails with "tuple concurrently updated". dbt builds the models
  of one domain in parallel threads, and each model's post-hook runs in that
  model's transaction, so before this check every model in derived_<domain>
  rewrote the row and the run failed whenever two of them overlapped (from
  2026-12-12, every materialize_frequent_job run on derived_finance_2026).

  So the macros below grant only what is missing, read from the schema's ACL:
  - in steady state every reader already has USAGE, nothing is written and
    nothing waits;
  - when a grant is missing, the transaction first takes one transaction-scope
    advisory lock (schema_acl_lock_key), reads the ACL again and grants what is
    still missing. The lock is held until the transaction commits, so the next
    writer reads the committed row and does not collide with it. One key for
    every schema means a transaction never waits on two of these locks, so
    they cannot deadlock with each other. After taking the lock the
    transaction changes only schema ACLs and objects its own model owns, so it
    never waits on another model holding the lock. Postgres's deadlock
    detector covers advisory locks too, so a cycle would end in an error, not a
    hang.
  An existing USAGE entry from any grantor counts as present: access is the
  same, and the ACL is left alone.
-#}
{% macro schema_acl_lock_key() -%}
  hashtextextended('orpheus_engine_dbt.schema_acl', 0)
{%- endmacro %}


{#-
  The roles (aclitem grantee oids; 0 is PUBLIC) with USAGE on mart_schema,
  other than its owner, that have no USAGE entry on derived_schema and do not
  own it. SQL text; the schema names are PL/pgSQL expressions.
-#}
{% macro _missing_derived_usage_sql(mart_schema_expr, derived_schema_expr) -%}
SELECT DISTINCT ma.grantee
    FROM pg_namespace m, aclexplode(m.nspacl) ma, pg_namespace d
    WHERE m.nspname = {{ mart_schema_expr }} AND d.nspname = {{ derived_schema_expr }}
      AND ma.privilege_type = 'USAGE' AND ma.grantee <> m.nspowner AND ma.grantee <> d.nspowner
      AND NOT EXISTS (
        SELECT 1 FROM aclexplode(d.nspacl) da
        WHERE da.grantee = ma.grantee AND da.privilege_type = 'USAGE'
      )
{%- endmacro %}


{#-
  Every role with USAGE on mart_schema gets USAGE on derived_schema, which a
  security_invoker view in mart_schema needs. Grants only what is missing (see
  "Schema grants and parallel builds" above). A DO statement, run by
  publish_mart_view() in the model's transaction.
-#}
{% macro copy_schema_usage(mart_schema, derived_schema) -%}
DO $copy_schema_usage$
DECLARE
  mart_schema text := {{ _mart_sql_literal(mart_schema) }};
  derived_schema text := {{ _mart_sql_literal(derived_schema) }};
  grantee record;
BEGIN
  IF NOT EXISTS ({{ _missing_derived_usage_sql('mart_schema', 'derived_schema') }}) THEN
    RETURN;
  END IF;
  PERFORM pg_advisory_xact_lock({{ schema_acl_lock_key() }});
  -- A new statement, so a new snapshot: it sees what the lock's last holder committed.
  FOR grantee IN {{ _missing_derived_usage_sql('mart_schema', 'derived_schema') }}
  LOOP
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %s', derived_schema,
      CASE WHEN grantee.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(grantee.grantee)) END);
  END LOOP;
END
$copy_schema_usage$
{%- endmacro %}


{#-
  GRANT USAGE on each schema that exists to each role (plain names; quoted
  here). A schema that does not exist yet is skipped, so an on-run-end hook
  does not fail a subset run that has not built it. Grants only what is
  missing (see "Schema grants and parallel builds" above): another dbt
  process's models or hooks may be granting on the same schemas.
-#}
{% macro grant_schema_usage(schemas, roles) -%}
DO $grant_schema_usage$
DECLARE
  schema_name text;
  role_name text;
  locked boolean := false;
BEGIN
  FOREACH schema_name IN ARRAY ARRAY[{% for s in schemas %}{{ _mart_sql_literal(s) }}{{ ', ' if not loop.last }}{% endfor %}]::text[] LOOP
    IF to_regnamespace(quote_ident(schema_name)) IS NOT NULL THEN
      FOREACH role_name IN ARRAY ARRAY[{% for r in roles %}{{ _mart_sql_literal(r) }}{{ ', ' if not loop.last }}{% endfor %}]::text[] LOOP
        FOR pass IN 1..2 LOOP
          -- The regrole cast fails on a missing role, as the GRANT did.
          EXIT WHEN EXISTS (
            SELECT 1 FROM pg_namespace n
            WHERE n.nspname = schema_name AND (
              n.nspowner = quote_ident(role_name)::regrole
              OR EXISTS (
                SELECT 1 FROM aclexplode(n.nspacl) a
                WHERE a.grantee = quote_ident(role_name)::regrole AND a.privilege_type = 'USAGE'
              )
            )
          );
          IF locked THEN
            EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', schema_name, role_name);
            EXIT;
          END IF;
          -- Missing: take the lock, then check again with a new snapshot.
          PERFORM pg_advisory_xact_lock({{ schema_acl_lock_key() }});
          locked := true;
        END LOOP;
      END LOOP;
    END IF;
  END LOOP;
END
$grant_schema_usage$
{%- endmacro %}
