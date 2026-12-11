{#-
  Every model with a custom schema builds in derived_<schema>, where <schema>
  is its configured schema without the "_analytics" suffix:

    schema='unified_analytics'              -> derived_unified
    schema='hcb_ysws_true_spend_analytics'  -> derived_hcb_ysws_true_spend
    schema='finance_2026_analytics'         -> derived_finance_2026

  derived_<domain> holds the materialized tables. Consumers read
  marts_<domain>.<model>, a view over each table that publish_mart_view()
  (macros/mart_views.sql) keeps in step on every run, so marts_* names do not
  change when a table is rebuilt.

  dbt's default would be <target schema>_<schema> (public_unified_analytics).
  The configured schema still names the model's Dagster asset key
  (unified_analytics/events), so asset keys, jobs and schedules do not change.
  A model without a custom schema builds in the target schema; tests and other
  nodes keep dbt's default naming.
  warehouse_catalog.json declares each derived_* and marts_* schema
  (dbt_schema = <schema>).
-#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}
    {{ target.schema }}
  {%- elif node.resource_type != 'model' -%}
    {{ target.schema }}_{{ custom_schema_name | trim }}
  {%- else -%}
    derived_{{ dbt_schema_domain(custom_schema_name) }}
  {%- endif -%}
{%- endmacro %}


{#- The domain of a configured schema: its name without the "_analytics" suffix. -#}
{% macro dbt_schema_domain(custom_schema_name) -%}
  {%- set name = custom_schema_name | trim -%}
  {%- if name.endswith('_analytics') -%}
    {%- set name = name[:-('_analytics' | length)] -%}
  {%- endif -%}
  {{ name }}
{%- endmacro %}
