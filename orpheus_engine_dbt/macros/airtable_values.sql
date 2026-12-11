{#
  Rows of text values in one Airtable cell written by the native airtable_sync
  (orpheus_engine/defs/airtable_sync). Use it as a set-returning FROM item:

      CROSS JOIN LATERAL {{ airtable_values('p.ysws_name') }} AS n(value)

  The sync stores multi-value fields (links, multiple selects, lookups) as a
  JSONB array, and a rollup or formula whose result type is text as TEXT; when
  Airtable returns a list for such a field, that TEXT holds the list as JSON
  ('["Arcade"]'). This macro accepts either column type and yields:
    - each element of a JSON array (JSONB column, or TEXT that is a JSON array),
    - the value itself for any other non-null cell,
    - no rows for NULL.
  It replaces the child tables (<table>__<field>, value) the old per-base dlt
  load made for list fields.
#}
{% macro airtable_values(column) -%}
jsonb_array_elements_text(
    CASE
        WHEN {{ column }} IS NULL THEN '[]'::jsonb
        WHEN jsonb_typeof(to_jsonb({{ column }})) = 'array' THEN to_jsonb({{ column }})
        WHEN jsonb_typeof(to_jsonb({{ column }})) = 'string'
             AND left(ltrim({{ column }}::text), 1) = '['
             AND pg_input_is_valid({{ column }}::text, 'jsonb')
             AND jsonb_typeof(({{ column }}::text)::jsonb) = 'array'
            THEN ({{ column }}::text)::jsonb
        ELSE jsonb_build_array({{ column }})
    END
)
{%- endmacro %}

{#
  The first value of a native Airtable cell (see airtable_values), as text.
  The old dlt load kept single linked records in a plain column; the native
  sync keeps every link field as a JSONB array.
#}
{% macro airtable_first(column) -%}
(SELECT v FROM {{ airtable_values(column) }} WITH ORDINALITY AS x(v, i) ORDER BY i LIMIT 1)
{%- endmacro %}
