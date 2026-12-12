"""Warehouse integrity monitoring: production-health checks and their alerts.

``checks`` holds the four detectors (pure functions over Polars frames),
``collect`` reads their inputs from a Dagster instance and the warehouse,
``alerts`` keeps alert state (dedup and cooldown) and sends notifications, and
``definitions`` schedules it all as ``warehouse_integrity_monitor_job``.
"""
