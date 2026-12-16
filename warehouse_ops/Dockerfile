# warehouse-ops: build from the repository root,
#   docker build -f warehouse_ops/Dockerfile .
# Only the sync libraries the API calls are copied in, not Dagster or dbt.
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PORT=8000

WORKDIR /app

COPY warehouse_ops/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --no-deps -r /tmp/requirements.txt && pip check

# The sync libraries, as bin/warehouse-orchard-sync uploads them: package
# __init__ files stay empty so the Dagster wiring is never imported.
COPY warehouse_catalog.json ./
COPY orpheus_engine/warehouse_catalog.py orpheus_engine/permission_grants.py ./orpheus_engine/
COPY orpheus_engine/timeline ./orpheus_engine/timeline
COPY orpheus_engine/defs/orchard_sync ./orpheus_engine/defs/orchard_sync
COPY orpheus_engine/defs/airtable_sync ./orpheus_engine/defs/airtable_sync
COPY orpheus_engine/defs/secret_columns/inventory.py orpheus_engine/defs/secret_columns/purge.py \
     ./orpheus_engine/defs/secret_columns/
RUN rm -f orpheus_engine/defs/orchard_sync/definitions.py orpheus_engine/defs/airtable_sync/definitions.py \
    && touch orpheus_engine/__init__.py orpheus_engine/defs/__init__.py \
       orpheus_engine/defs/secret_columns/__init__.py

COPY warehouse_ops ./warehouse_ops

ARG SOURCE_COMMIT=""
ENV SOURCE_COMMIT=${SOURCE_COMMIT}

# Fail the build if an import is missing, rather than the first request.
RUN python -c "import warehouse_ops.app, warehouse_ops.admin, warehouse_ops.operations, warehouse_ops.query, orpheus_engine.timeline.manage"

RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=4).status == 200 else 1)"

CMD ["python", "-m", "warehouse_ops.app"]
