#!/usr/bin/env bash
# Starts Parqly. Creates (or repairs) a local venv on first run.
#   ./run.sh                                     -> http://127.0.0.1:5055 (this machine only)
#   HOST=0.0.0.0 PARQLY_PASSWORD=secret ./run.sh   -> reachable from other machines, with a login
# Optional env: PORT (5055), PARQLY_USER (admin), THREADS (8)
set -e
cd "$(dirname "$0")"
if ! .venv/bin/python -c 'import flask, duckdb, waitress' 2>/dev/null; then
  .venv/bin/python -V >/dev/null 2>&1 || { rm -rf .venv; python3 -m venv .venv; }
  .venv/bin/python -m pip install -q -r requirements.txt
fi
exec .venv/bin/python app.py
