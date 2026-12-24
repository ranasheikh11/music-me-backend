#!/usr/bin/env bash
# Starts the Music Me resolver on http://localhost:8787 (creates .venv on first run).
cd "$(dirname "$0")"
[ -d .venv ] || python3 -m venv .venv
.venv/bin/pip install -q -r requirements.txt
exec .venv/bin/uvicorn main:app --host 0.0.0.0 --port "${PORT:-8787}"
