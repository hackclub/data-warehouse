{{ config(
    schema='finance_2026_analytics',
    materialized='table'
) }}

{#-
  When each finance sheet was last read into base_finance_2026.

  The Dagster asset finance_2026_sheets_sync rereads every sheet every 15
  minutes and stamps each row with _synced_at, so MAX(_synced_at) is when the
  table was last confirmed current (whether or not anyone edited the sheet).
  last_fivetran_synced_at is the same value under the name readers used while
  Fivetran loaded these sheets (until 2026-12); the 2026 leadership dashboard
  still reads it.
-#}
{%- set finance_tables = ['hcb_expense_reporting', 'major_gifts', 'monthly_finances'] %}

{% for table_name in finance_tables %}
SELECT
  '{{ table_name }}'::text AS source_table,
  NOW() AS last_materialized_at,
  MAX(_synced_at) AS last_synced_at,
  MAX(_synced_at) AS last_fivetran_synced_at
FROM {{ source('finance_2026', table_name) }}
{% if not loop.last %}UNION ALL{% endif %}
{% endfor %}
