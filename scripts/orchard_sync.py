#!/usr/bin/env python3
"""Entrypoint for the Orchard real-time deterministic Postgres sync CLI."""

import sys

from orpheus_engine.defs.orchard_sync.cli import main

if __name__ == "__main__":
    sys.exit(main())
