{#
  When the native Airtable sync last polled a whole base: the oldest
  last_synced_at over the base's tables, so every table is at least this fresh.
  A poll counts even when no row changed, unlike max(_synced_at) on a table.
  Replaces _dlt_loads.inserted_at (old per-base dlt loads) and
  _fivetran_synced (old Fivetran snapshots) as a mirror-freshness signal.
#}
{% macro airtable_base_synced_at(base_id) -%}
(SELECT MIN(last_synced_at) FROM {{ source('airtable_sync', 'airtable_sync_state') }} WHERE base_id = '{{ base_id }}')
{%- endmacro %}
