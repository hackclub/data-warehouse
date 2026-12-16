"""marts_timeline: a permission-aware event timeline over any warehouse table.

Promoted from the Macondo experiment (``experiments/one_off_timeline``). A
reviewed JSON mapping per program (:mod:`.spec`) says which columns of which
``base_*`` or ``derived_*`` tables are events; :mod:`.compiler` turns the
active mappings into ``marts_timeline.events_for`` and the view
``marts_timeline.events``; :mod:`.manage` keeps the mappings in
``ops.timeline_mappings`` and runs the Ops API's pending, status and apply;
:mod:`.install` renders the administrator's install SQL.

Standard library only (plus a DB-API connection passed in), so the
warehouse-ops image copies this package without Dagster.
"""
