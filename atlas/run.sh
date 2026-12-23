#!/usr/bin/env bash
# Whole pipeline, in order. Haiku steps (05, 09) use the Claude CLI and cache each batch, so reruns only pay for what changed.
# Data goes to $IATI_DATA (default ~/data/iati); about 15 GB of disk at peak.
set -euo pipefail; cd "$(dirname "$0")"; D=${IATI_DATA:-$HOME/data/iati}; mkdir -p "$D"
[ -f "$D/iati_csv.zip" ] || curl -L --fail -o "$D/iati_csv.zip" https://data.tables.iatistandard.org/iati_csv.zip
py() { echo "== $*"; uv run python "pipeline/$@"; }
[ "${1:-}" = "from-orgs" ] || { py 01_stage.py "$D"; py 02_refs.py; py 03_orgs.py; py 04_swarm_input.py; py 05_swarm_orgs.py; }
py 05b_swarm_matches.py; py 03_orgs.py; py 06_trail.py; py 10_graph.py; py 07_features.py; py 08_linkpred.py; py 11_exposure.py; py 12_facts.py
py 09_judge.py test; py 09_judge.py apply; py 13_links.py; py 14_site.py; py 16_dots.py; PYTHONHASHSEED=0 py 17_match.py
