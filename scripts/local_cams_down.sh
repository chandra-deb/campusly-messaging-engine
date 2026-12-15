#!/usr/bin/env bash
# Tear down the isolated Campusly Messaging stack for local CAMS + H5 integration.
set -euo pipefail

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
CDPATH= cd -- "$REPO_ROOT"

COMPOSE_PROJECT=campusly-messaging-cams-local
COMPOSE_FILE=deployments/local-cams/compose.yaml
ENV_FILE=.local/cams-local/dev.env

usage() {
  cat <<'EOF'
Usage: scripts/local_cams_down.sh [--volumes|-v]

Stops and removes the isolated Campusly Messaging Compose stack
(project campusly-messaging-cams-local).

Options:
  --volumes, -v  Also remove the isolated PostgreSQL volume (wipes local DB data).
  -h, --help     Show this help.
EOF
}

volumes=false
while (($# > 0)); do
  case "$1" in
    --volumes|-v)
      volumes=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      printf 'error: unknown option: %s\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

compose=(docker compose -f "$COMPOSE_FILE" -p "$COMPOSE_PROJECT")
if [[ -f "$ENV_FILE" ]]; then
  compose=(docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" -p "$COMPOSE_PROJECT")
else
  # Compose still interpolates required password variables during down; use
  # harmless placeholders when the local env file has already been removed.
  export DB_ADMIN_PASSWORD=down-only \
    MESSAGING_PASSWORD=down-only \
    REDIS_PASSWORD=down-only \
    REDIS_EDGE_PASSWORD=down-only \
    REDIS_MONITOR_PASSWORD=down-only
fi

down_args=(down --remove-orphans)
if [[ "$volumes" == true ]]; then
  down_args+=(--volumes)
fi

# Unset PUBLIC_KEYS_FILE during teardown so an exported relative path from a
# caller's shell cannot make Compose fail with an undefined-volume error.
unset PUBLIC_KEYS_FILE
"${compose[@]}" "${down_args[@]}"
