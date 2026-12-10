#!/usr/bin/env sh
set -eu

POLL_SLEEP_S="${ORCHARD_SYNC_POLL_SLEEP_S:-10}"
DISCOVERY_INTERVAL_S="${ORCHARD_SYNC_DISCOVERY_INTERVAL_S:-900}"
PERMISSIONS_INTERVAL_S="${ORCHARD_SYNC_PERMISSIONS_INTERVAL_S:-$DISCOVERY_INTERVAL_S}"
CATALOG_INTERVAL_S="${ORCHARD_SYNC_CATALOG_INTERVAL_S:-$DISCOVERY_INTERVAL_S}"
HEARTBEAT_FILE="${ORCHARD_SYNC_HEARTBEAT_FILE:-/tmp/orchard_sync_heartbeat}"

if [ -x /app/.venv/bin/python ]; then
    PYTHON_BIN=/app/.venv/bin/python
else
    PYTHON_BIN=python3
fi

# Exec Python directly as PID 1 so both SIGTERM and SIGINT reach orchard_sync's
# graceful shutdown handler without a wrapper swallowing signals.
set -- "$PYTHON_BIN" /app/scripts/orchard_sync.py --verbose daemon \
    --auto-discover \
    --poll-sleep-s "$POLL_SLEEP_S" \
    --discovery-interval-s "$DISCOVERY_INTERVAL_S" \
    --permissions-interval-s "$PERMISSIONS_INTERVAL_S" \
    --catalog-interval-s "$CATALOG_INTERVAL_S" \
    --heartbeat-file "$HEARTBEAT_FILE"

if [ -n "${ORCHARD_SYNC_ORG_ID:-}" ]; then
    set -- "$@" --org-id "$ORCHARD_SYNC_ORG_ID"
fi

exec "$@"
