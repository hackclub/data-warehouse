{{ config(
    schema='finance_2026_analytics',
    materialized='table'
) }}

{#-
  When Fivetran last delivered each finance_2026 sheet.

  Fivetran's own log schema (_fivetran_log) stopped updating on 2026-07-19, so
  it is no longer read. Fivetran stamps every row it writes with
  _fivetran_synced, and the Google Sheets connector rewrites a whole sheet
  whenever it changes, so MAX(_fivetran_synced) is when that sheet's current
  data arrived. A sheet nobody edits keeps an older stamp even while the
  connector runs.
-#}
{%- set finance_tables = ['hcb_expense_reporting', 'major_gifts', 'monthly_finances'] %}

{% for table_name in finance_tables %}
SELECT
  '{{ table_name }}'::text AS source_table,
  NOW() AS last_materialized_at,
  MAX(_fivetran_synced) AS last_fivetran_synced_at
FROM {{ source('finance_2026', table_name) }}
{% if not loop.last %}UNION ALL{% endif %}
{% endfor %}
