#!/usr/bin/env bash
# All DB faults are confined to this newly allocated Compose project.
set -euo pipefail
export COMPOSE_PROJECT_NAME="msg-f0-$(openssl rand -hex 8)"
export MESSAGING_PORT=0
compose=(docker compose --env-file .local/dev.env)
trap '"${compose[@]}" down -v --remove-orphans --rmi local' EXIT
"${compose[@]}" up --build -d api
MESSAGING_PORT=$("${compose[@]}" port api 8090 | cut -d: -f2)
python3 scripts/smoke.py
python3 tests/integration.py
