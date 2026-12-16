# One-off Macondo timeline experiment

Promoted: `marts_timeline` (`orpheus_engine/timeline/`) now serves these events for any
program, permission-aware, with mappings reviewed through the Ops API. Convert this
experiment's document with `python -m orpheus_engine.timeline convert-legacy`, and compare
the two with `orpheus_engine/timeline/parity_macondo.sql`. This schema stays until it is
retired as described below.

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

## Event definitions

The reviewer maintains one versioned JSON document outside this public repository.
For example, a minimal document for a single action looks like this.

```json
{
  "version": 1,
  "program": "macondo",
  "sources": {
    "base_orchard_macondo.projects": {
      "entities": {"user_id": "user_id", "project_id": "id"},
      "events": {"project_created": {"at": "created_at", "actor": "user_id"}}
    }
  }
}
```

Each source declares entity columns and globally unique event kinds. The primary key is
`id`, except for `record_id` on the approval adapter. Each event uses exactly one of
`at` (naive timestamp) or `day` (ISO day string or the approval date). Null or invalid
clocks are omitted. `actor` identifies the person performing the action when known.
`user_id` identifies the participant. An optional `"when": {"positive": "column"}`
requires a positive number. Summary details are restricted to `"seconds": "hackatime_seconds"`
or an Ari review `"outcome": {"decision": ["approved", "changes", "rejected"]}`.

Direct sources must be Macondo tables. Linked sources must name the corresponding
`adapter` in `compile.py`. The reviewed joins in `adapters.sql` scope these rows to
Macondo. Keep SQL out of the JSON. Review the meaning of every mapping before activation.
Type checks cannot distinguish two valid timestamps with different meanings.

## Activation and removal

Run from this directory with Python 3.10+ and PostgreSQL 16+. Validate offline first.
Choose `install` for a fresh schema, `upgrade` only for the handwritten pilot, or
`replace --expected CURRENT_SHA256` for a subsequent review. The digest comes from
`marts_one_off_timeline_experiment.active_mapping`. Check it against the version reviewed.
The following example rehearses the initial upgrade.

```sh
python3 compile.py validate "$mapping"
python3 compile.py upgrade "$mapping" > candidate.sql
psql -X -v ON_ERROR_STOP=1 -f candidate.sql
```

Use an approved administrative connection. Keep generated files outside version control.
Review the counts per kind and digest. Repeat with the same inputs and `--apply` to commit.
The default transaction always rolls back. The compiler checks column types and ID uniqueness
against live mirrors. Upgrade additionally compares every original column in both directions
in one snapshot. A successful transaction installs the validated JSON, generated function
and invoker view together. Queries execute the function directly. Editing the stored JSON
by hand would leave the function unchanged. To undo a replacement, compile the prior reviewed
document with the current digest and the matching compiler.

To retire, run `remove.sql` first. It refuses unexpected dependencies. Delete this directory,
its test module and the catalog entry with its catalog assertion. There is no dbt or Dagster step.
