# One-off Macondo timeline experiment

Query `marts_one_off_timeline_experiment.events` for one participant, project, submission or order.
For example, to find a request for changes followed by an approval on the same attempt, then
inspect the full project history, use

```sql
WITH history AS MATERIALIZED (
    SELECT * FROM marts_one_off_timeline_experiment.events
), example AS (
    SELECT project_id, ship_id FROM history WHERE kind = 'review_decided'
    GROUP BY project_id, ship_id
    HAVING min(occurred_at) FILTER (WHERE summary = 'review decided changes')
         < max(occurred_at) FILTER (WHERE summary = 'review decided approved')
    ORDER BY project_id, ship_id LIMIT 1
)
SELECT occurred_on, occurred_at, summary, h.ship_id, source_table, source_pk
FROM history h JOIN example e USING (project_id)
ORDER BY occurred_on, occurred_at NULLS LAST, event_id;
```

Each kind maps to one source table and timestamp. IDs are local to Macondo. Check the
source key for evidence. Only coding totals and allowlisted review outcomes enter summaries.
Day-only facts have a null clock. Do not infer order within those days or assume a timezone
for naive timestamps. An Ari decision and a dated Unified YSWS approval are separate events.
Submissions survive missing links. Ambiguous submission or approval paths are omitted.
Contributor links can identify a separate approval. A replacement letter has its own ID.
A shop order alone proves neither dispatch nor delivery.

This is a live read-through view. No event copies, pollers, change cursor or stored history
of edits. Corrections and removals appear when the mirrors change. The caller needs access
to the underlying sources. Check source freshness directly when investigating gaps.
A renamed or missing source column can break this experiment without holding up a mirror swap.

Install once with `install.sql` on PostgreSQL 16+ with the listed mirrors available.
The script refuses a preexisting schema. Use a client that stops on errors. To retire,
run `remove.sql` first. It refuses unexpected dependencies. Delete this directory, its
test module and the catalog entry with its catalog assertion. There is no dbt or Dagster step.
