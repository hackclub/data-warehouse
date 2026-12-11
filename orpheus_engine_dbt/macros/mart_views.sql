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
    every role with USAGE on marts_<domain> USAGE on derived_<domain>. Whoever
    could read a marts_* table before can read its view after.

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
  {%- set comment = 'Stable interface over ' ~ derived_schema ~ '.' ~ relation_name
      ~ ' (dbt model ' ~ model.config.get('schema', '') ~ '/' ~ model.name ~ '). Query this view; the table is rebuilt in place.' -%}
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
  EXECUTE format('CREATE SCHEMA IF NOT EXISTS %I', mart_schema);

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
  FOR grantee IN
    SELECT DISTINCT a.grantee FROM pg_namespace n, aclexplode(n.nspacl) a
    WHERE n.nspname = mart_schema AND a.privilege_type = 'USAGE' AND a.grantee <> n.nspowner
  LOOP
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %s', derived_schema,
      CASE WHEN grantee.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(grantee.grantee)) END);
  END LOOP;

  EXECUTE format('COMMENT ON VIEW %s IS %L', mart_view, {{ _mart_sql_literal(comment) }});
END
$publish_mart_view$;
{%- for grantee in select_grantees %}
GRANT SELECT ON {{ adapter.quote(mart_schema) }}.{{ adapter.quote(relation_name) }} TO {{ grantee }};
{%- endfor %}
{%- endmacro %}


{#-
  GRANT USAGE on each schema that exists to each role (plain names; quoted
  here). A schema that does not exist yet is skipped, so an on-run-end hook
  does not fail a subset run that has not built it.
-#}
{% macro grant_schema_usage(schemas, roles) -%}
DO $grant_schema_usage$
DECLARE
  schema_name text;
  role_name text;
BEGIN
  FOREACH schema_name IN ARRAY ARRAY[{% for s in schemas %}{{ _mart_sql_literal(s) }}{{ ', ' if not loop.last }}{% endfor %}]::text[] LOOP
    IF to_regnamespace(quote_ident(schema_name)) IS NOT NULL THEN
      FOREACH role_name IN ARRAY ARRAY[{% for r in roles %}{{ _mart_sql_literal(r) }}{{ ', ' if not loop.last }}{% endfor %}]::text[] LOOP
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', schema_name, role_name);
      END LOOP;
    END IF;
  END LOOP;
END
$grant_schema_usage$
{%- endmacro %}
