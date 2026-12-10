#!/usr/bin/env python3
"""Entrypoint for the polling-based near-realtime Airtable sync CLI."""

import sys

from orpheus_engine.defs.airtable_sync.cli import main

if __name__ == "__main__":
    sys.exit(main())
