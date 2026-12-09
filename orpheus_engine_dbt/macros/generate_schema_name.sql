{#-
  Every model with a custom schema builds in marts_<schema>, where <schema> is
  its configured schema without the "_analytics" suffix:

    schema='unified_analytics'              -> marts_unified
    schema='hcb_ysws_true_spend_analytics'  -> marts_hcb_ysws_true_spend
    schema='finance_2026_analytics'         -> marts_finance_2026

  dbt's default would be <target schema>_<schema> (public_unified_analytics).
  The configured schema still names the model's Dagster asset key
  (unified_analytics/events), so asset keys, jobs and schedules do not change.
  A model without a custom schema builds in the target schema; tests and other
  nodes keep dbt's default naming.
  warehouse_catalog.json declares each marts_* schema (dbt_schema = <schema>).
-#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}
    {{ target.schema }}
  {%- elif node.resource_type != 'model' -%}
    {{ target.schema }}_{{ custom_schema_name | trim }}
  {%- else -%}
    {%- set name = custom_schema_name | trim -%}
    {%- if name.endswith('_analytics') -%}
      {%- set name = name[:-('_analytics' | length)] -%}
    {%- endif -%}
    marts_{{ name }}
  {%- endif -%}
{%- endmacro %}
