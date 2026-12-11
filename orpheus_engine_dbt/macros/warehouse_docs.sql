{#-
  Postgres table and column comments from the dbt YAML descriptions.

  Readers see a relation's documentation through obj_description() and
  col_description(): psql's \d+, warehouse-mcp's describe_schema and
  list_columns, Metabase. The descriptions are written once, in the
  models/**/schema.yml and models/sources/*.yml files, and persisted here:

  - persist_model_docs(), a post-hook after publish_mart_view(), comments the
    model's derived_<domain> table and its marts_<domain> view in the model's
    own transaction, so a rebuilt table or a re-created view is never left
    without its comments.
  - persist_warehouse_docs(), an on-run-end hook, writes the comments of every
    model (whether or not this run built it) and of every source table that
    opts in with meta: {warehouse_docs: true} (on the source or the table).
    Any dbt run, even a one-model subset run, therefore backfills all of them,
    and puts back a base_* comment that a full reload dropped with its table.

  Both write only what differs (a steady-state run executes no COMMENT
  statement), skip a relation or column that does not exist, and never clear
  an existing comment for an undocumented relation or column: base_orchard_*
  provenance comments from orchard_sync and Airtable field comments stay.

  The view comment is the model's description followed by the line naming the
  derived table (mart_view_comment); a model with no description gets only
  that line. scripts/check_warehouse_docs.py compares the live comments with
  the same rules and lists any documented relation or column that is missing.
-#}

{% macro warehouse_docs_text(description) -%}
  {{- return((description or '') | trim) -}}
{%- endmacro %}


{% macro mart_view_comment(model_node, derived_schema, relation_name) -%}
  {%- set description = warehouse_docs_text(model_node.description) -%}
  {%- set suffix = 'Stable interface over ' ~ derived_schema ~ '.' ~ relation_name
      ~ ' (dbt model ' ~ (model_node.config.get('schema') or '') ~ '/' ~ model_node.name
      ~ '). Query this view; the table is rebuilt in place.' -%}
  {%- if description -%}
    {{- return(description ~ '\n\n' ~ suffix) -}}
  {%- else -%}
    {{- return(suffix) -}}
  {%- endif -%}
{%- endmacro %}


{#- {column name: comment} for every column with a description. -#}
{% macro _warehouse_docs_columns(node) -%}
  {%- set columns = {} -%}
  {%- for name, column in (node.columns or {}).items() -%}
    {%- set text = warehouse_docs_text(column.get('description')) -%}
    {%- if text -%}
      {%- do columns.update({column.get('name') or name: text}) -%}
    {%- endif -%}
  {%- endfor -%}
  {{- return(columns) -}}
{%- endmacro %}


{#-
  The entries for one model: its own relation and, when publish_mart_view()
  gives it one, its marts_* view. Each entry is
  {schema, relation, comment (may be empty: leave the comment alone), columns}.
-#}
{% macro warehouse_docs_model_entries(model_node) -%}
  {%- set entries = [] -%}
  {%- set materialized = model_node.config.get('materialized') -%}
  {%- if model_node.resource_type != 'model' or materialized == 'ephemeral' -%}
    {{- return(entries) -}}
  {%- endif -%}
  {%- set schema = model_node.schema -%}
  {%- set relation_name = model_node.alias or model_node.name -%}
  {%- set columns = _warehouse_docs_columns(model_node) -%}
  {%- do entries.append({
      'schema': schema,
      'relation': relation_name,
      'comment': warehouse_docs_text(model_node.description),
      'columns': columns,
  }) -%}
  {%- set meta = model_node.config.get('meta', {}) or {} -%}
  {%- if schema.startswith('derived_') and meta.get('mart_view', true) is not false -%}
    {%- do entries.append({
        'schema': mart_schema_for(schema) | trim,
        'relation': relation_name,
        'comment': mart_view_comment(model_node, schema, relation_name),
        'columns': columns,
    }) -%}
  {%- endif -%}
  {{- return(entries) -}}
{%- endmacro %}


{% macro warehouse_docs_source_entries(source_node) -%}
  {%- set source_meta = source_node.source_meta or {} -%}
  {%- set table_meta = source_node.meta or {} -%}
  {%- set enabled = table_meta.get('warehouse_docs', source_meta.get('warehouse_docs', false)) -%}
  {%- if enabled is not true -%}
    {{- return([]) -}}
  {%- endif -%}
  {{- return([{
      'schema': source_node.schema,
      'relation': source_node.identifier or source_node.name,
      'comment': warehouse_docs_text(source_node.description),
      'columns': _warehouse_docs_columns(source_node),
  }]) -}}
{%- endmacro %}


{#-
  One DO block that applies the entries. lock_timeout_ms > 0 makes a COMMENT
  that would wait on a lock (a table mid-reload) give up after that long and
  skip that relation with a NOTICE, as does a deadlock with a sync that holds
  one relation and wants another this block already commented (the block's
  locks on other relations are held until the hook commits). The hook's own
  setting is restored after.
  Inside a model's transaction (lock_timeout_ms = 0) it waits as usual, since
  that transaction already holds the locks it needs.
-#}
{% macro warehouse_docs_sql(entries, lock_timeout_ms=0) -%}
  {%- if not entries -%}
    {{ return('') }}
  {%- endif -%}
DO $warehouse_docs$
DECLARE
  docs jsonb := {{ _mart_sql_literal(tojson(entries)) }}::jsonb;
  doc jsonb;
  col record;
  rel_oid oid;
  rel_kind "char";
  rel_name text;
  col_num smallint;
  wanted text;
  old_lock_timeout text := current_setting('lock_timeout');
BEGIN
  {%- if lock_timeout_ms > 0 %}
  PERFORM set_config('lock_timeout', '{{ lock_timeout_ms | int }}ms', true);
  {%- endif %}
  FOR doc IN SELECT value FROM jsonb_array_elements(docs) LOOP
    rel_name := format('%I.%I', doc->>'schema', doc->>'relation');
    SELECT c.oid, c.relkind INTO rel_oid, rel_kind
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = doc->>'schema' AND c.relname = doc->>'relation';
    CONTINUE WHEN rel_oid IS NULL;
    BEGIN
      wanted := nullif(doc->>'comment', '');
      IF wanted IS NOT NULL AND obj_description(rel_oid, 'pg_class') IS DISTINCT FROM wanted THEN
        EXECUTE format('COMMENT ON %s %s IS %L',
          CASE rel_kind WHEN 'v' THEN 'VIEW' WHEN 'm' THEN 'MATERIALIZED VIEW'
                        WHEN 'f' THEN 'FOREIGN TABLE' ELSE 'TABLE' END,
          rel_name, wanted);
      END IF;
      FOR col IN SELECT key, value FROM jsonb_each_text(coalesce(doc->'columns', '{}'::jsonb)) LOOP
        SELECT a.attnum INTO col_num FROM pg_attribute a
        WHERE a.attrelid = rel_oid AND a.attname = col.key AND a.attnum > 0 AND NOT a.attisdropped;
        CONTINUE WHEN col_num IS NULL;
        IF col_description(rel_oid, col_num) IS DISTINCT FROM col.value THEN
          EXECUTE format('COMMENT ON COLUMN %s.%I IS %L', rel_name, col.key, col.value);
        END IF;
      END LOOP;
    EXCEPTION
      WHEN lock_not_available OR deadlock_detected THEN
        RAISE NOTICE 'warehouse docs: % is locked; its comments are left for the next run', rel_name;
      WHEN insufficient_privilege THEN
        RAISE NOTICE 'warehouse docs: this login may not comment on %; skipped', rel_name;
      WHEN undefined_table OR undefined_column THEN
        RAISE NOTICE 'warehouse docs: % changed while it was being documented; skipped', rel_name;
    END;
  END LOOP;
  {%- if lock_timeout_ms > 0 %}
  PERFORM set_config('lock_timeout', old_lock_timeout, true);
  {%- endif %}
END
$warehouse_docs$;
{%- endmacro %}


{#- Post-hook: this model's table and marts_* view. -#}
{% macro persist_model_docs() -%}
  {%- if not execute or model is not defined or model.resource_type != 'model' -%}
    {{ return('') }}
  {%- endif -%}
  {{ warehouse_docs_sql(warehouse_docs_model_entries(model)) }}
{%- endmacro %}


{#-
  Every documented relation in the project: each model's table and marts_*
  view, and each opted-in source table. scripts/check_warehouse_docs.py reads
  this list (dbt compile --inline) to compare it with the live comments.
-#}
{% macro warehouse_docs_entries() -%}
  {%- set entries = [] -%}
  {%- for node in graph.nodes.values() | sort(attribute='unique_id') -%}
    {%- if node.resource_type == 'model' and node.package_name == project_name -%}
      {%- do entries.extend(warehouse_docs_model_entries(node)) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- for node in graph.sources.values() | sort(attribute='unique_id') -%}
    {%- if node.package_name == project_name -%}
      {%- do entries.extend(warehouse_docs_source_entries(node)) -%}
    {%- endif -%}
  {%- endfor -%}
  {{- return(entries) -}}
{%- endmacro %}


{#- on-run-end: every model and every opted-in source table. -#}
{% macro persist_warehouse_docs(lock_timeout_ms=5000) -%}
  {%- if not execute -%}
    {{ return('') }}
  {%- endif -%}
  {{ warehouse_docs_sql(warehouse_docs_entries(), lock_timeout_ms) }}
{%- endmacro %}
