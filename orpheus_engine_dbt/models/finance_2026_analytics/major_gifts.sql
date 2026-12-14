{{ config(
    schema='finance_2026_analytics',
    materialized='table'
) }}

SELECT
  internal_name AS donor,
  -- amount is text in the sheet (it holds "TBD" and the like): strip
  -- $/commas/whitespace and map non-numeric strings to NULL.
  CASE
    WHEN REGEXP_REPLACE(BTRIM(amount::text), '[$,[:space:]]', '', 'g') ~ '^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)$'
      THEN REGEXP_REPLACE(BTRIM(amount::text), '[$,[:space:]]', '', 'g')::numeric
    ELSE NULL::numeric
  END AS amount,
  CASE
    WHEN NULLIF(received_at, '') ~ '^\d{1,2}/\d{1,2}/\d{4}$'
      THEN TO_DATE(received_at, 'MM/DD/YYYY')
    WHEN NULLIF(received_at, '') ~ '^\d{1,2}/\d{1,2}/\d{2}$'
      THEN TO_DATE(received_at, 'MM/DD/YY')
  END AS date,
  CASE
    WHEN NULLIF(received_at, '') IS NOT NULL THEN 'Received'
    ELSE 'Awaiting Receipt'
  END AS status,
  donor_origin AS country,
  _synced_at AS source_synced_at
FROM {{ source('finance_2026', 'major_gifts') }}
-- Keep rows with a donor and a non-blank amount cell (including "TBD", which
-- parses to NULL above); the sync already leaves out all-blank rows.
WHERE NULLIF(BTRIM(internal_name), '') IS NOT NULL
  AND NULLIF(BTRIM(amount::text), '') IS NOT NULL
ORDER BY date DESC
