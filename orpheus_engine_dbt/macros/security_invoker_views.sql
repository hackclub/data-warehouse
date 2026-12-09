{#-
  Every view dbt creates runs with the privileges of the login that queries it
  (Postgres security_invoker, 15+), not those of the login that built it.

  A default ("security definer") view reads its tables as the view's owner, the
  sync login, so it skips row-level security and table grants on the tables
  underneath. With security_invoker, a view over a table protected by
  row-level security (for example a per-team policy) shows each
  reader only the rows that reader may see, and a login without access to the
  tables underneath cannot read them through the view.

  This overrides dbt-postgres's view DDL (dbt's create_view_as dispatch looks
  in the root project first). Tables, incremental and ephemeral models do not
  create views and are unchanged. A model that must keep owner privileges can
  opt out with config(meta={'security_invoker': false}); say why in the model.
-#}
{% macro postgres__create_view_as(relation, sql) -%}
  {%- set sql_header = config.get('sql_header', none) -%}
  {%- set meta = config.get('meta', {}) or {} -%}
  {%- set security_invoker = meta.get('security_invoker', true) -%}

  {{ sql_header if sql_header is not none }}
  create view {{ relation.render() }}
  {%- if security_invoker %} with (security_invoker = true){% endif %}
    {% set contract_config = config.get('contract') %}
    {% if contract_config.enforced %}
      {{ get_assert_columns_equivalent(sql) }}
    {%- endif %}
  as (
    {{ sql }}
  );
{%- endmacro %}
