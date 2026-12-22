#!/usr/bin/env bash
# Package the trace Lambda: handler plus the SQLite file made by pipeline/14_site.py.
set -euo pipefail; cd "$(dirname "$0")/../api"; mkdir -p build; rm -f build/trace.zip
[ -f trace.sqlite ] || { echo "api/trace.sqlite is missing: run pipeline/14_site.py"; exit 1; }
zip -q -X -9 build/trace.zip handler.py trace.sqlite; ls -lh build/trace.zip
