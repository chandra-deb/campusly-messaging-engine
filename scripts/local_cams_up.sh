#!/usr/bin/env bash
# Start the isolated Campusly Messaging stack for local CAMS + H5 integration.
set -euo pipefail
umask 077

CALLER_PWD="$PWD"
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
CDPATH= cd -- "$REPO_ROOT"

COMPOSE_PROJECT=campusly-messaging-cams-local
COMPOSE_FILE=deployments/local-cams/compose.yaml
ENV_FILE=.local/cams-local/dev.env
IMAGE_BIN=.local/image/messaging
DATA_VOLUME="${COMPOSE_PROJECT}_data"
READY_TIMEOUT_SECONDS=60

usage() {
  cat <<'EOF'
Usage: scripts/local_cams_up.sh [--rebuild] [--reset] [--public-keys <path>]

Starts the isolated Campusly Messaging Compose stack for local CAMS and H5
(project campusly-messaging-cams-local, loopback ports 28094-28097).

Options:
  --rebuild             Rebuild .local/image/messaging even if it already exists.
  --reset               Regenerate .local/cams-local/dev.env with fresh random
                        passwords (use after scripts/local_cams_down.sh --volumes).
  --public-keys <path>  CAMS-generated public.json keyring (default:
                        $PUBLIC_KEYS_FILE or .local/cams-local/public.json).
  -h, --help            Show this help.
EOF
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    printf 'error: required command not found: %s\n' "$1" >&2
    exit 1
  fi
}

env_file_value() {
  local key="$1" line
  [[ -f "$ENV_FILE" ]] || return 0
  line=$(grep -E "^${key}=" "$ENV_FILE" | tail -n 1 || true)
  printf '%s' "${line#*=}"
}

public_keys_hint() {
  cat >&2 <<'EOF'
Generate a keyring in the CAMS repository first:
  python -m app.messaging.keyring generate ...
Then pass the generated public.json path with --public-keys <path>
(or PUBLIC_KEYS_FILE=<path>), or copy it to .local/cams-local/public.json.
EOF
}

rebuild=false
reset_env=false
public_keys=""
public_keys_from_user=false
if [[ -n "${PUBLIC_KEYS_FILE+x}" ]]; then
  public_keys="$PUBLIC_KEYS_FILE"
  public_keys_from_user=true
else
  public_keys=".local/cams-local/public.json"
fi

while (($# > 0)); do
  case "$1" in
    --rebuild)
      rebuild=true
      shift
      ;;
    --reset)
      reset_env=true
      shift
      ;;
    --public-keys)
      if (($# < 2)); then
        printf 'error: --public-keys requires a path\n' >&2
        usage >&2
        exit 2
      fi
      public_keys="$2"
      public_keys_from_user=true
      shift 2
      ;;
    --public-keys=*)
      public_keys="${1#*=}"
      public_keys_from_user=true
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

if [[ -z "$public_keys" ]]; then
  printf 'error: public key path must not be empty\n' >&2
  public_keys_hint
  exit 1
fi

if [[ "$public_keys" != /* ]]; then
  if [[ "$public_keys_from_user" == true ]]; then
    public_keys="${CALLER_PWD}/${public_keys}"
  else
    public_keys="${REPO_ROOT}/${public_keys}"
  fi
fi

require_cmd docker
require_cmd curl
require_cmd python3

if [[ ! -f "$public_keys" ]]; then
  printf 'error: public key file not found: %s\n' "$public_keys" >&2
  public_keys_hint
  exit 1
fi
if [[ ! -s "$public_keys" ]]; then
  printf 'error: public key file is empty: %s\n' "$public_keys" >&2
  public_keys_hint
  exit 1
fi
if ! python3 - "$public_keys" <<'PY'
import base64
import binascii
import json
import re
import sys

KID_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
path = sys.argv[1]
try:
    with open(path, encoding="utf-8") as handle:
        data = json.load(handle)
except (OSError, ValueError) as exc:
    print(f"error: invalid public key JSON in {path}: {exc}", file=sys.stderr)
    sys.exit(1)
if not isinstance(data, dict) or not data:
    print(f"error: public key file {path} must be a non-empty JSON object", file=sys.stderr)
    sys.exit(1)
for kid, val in data.items():
    if not isinstance(kid, str) or not KID_RE.fullmatch(kid):
        print(f"error: invalid keyring kid {kid!r} in {path}", file=sys.stderr)
        sys.exit(1)
    if not isinstance(val, str):
        print(f"error: public key for kid {kid!r} must be a base64 string", file=sys.stderr)
        sys.exit(1)
    try:
        raw = base64.b64decode(val.encode("ascii"), validate=True)
    except (UnicodeEncodeError, binascii.Error):
        print(f"error: public key for kid {kid!r} is not valid standard base64", file=sys.stderr)
        sys.exit(1)
    if len(raw) != 32:
        print(f"error: public key for kid {kid!r} must decode to 32 bytes (got {len(raw)})", file=sys.stderr)
        sys.exit(1)
PY
then
  public_keys_hint
  exit 1
fi
chmod 644 "$public_keys"
public_keys_abs="$(CDPATH= cd -- "$(dirname -- "$public_keys")" && pwd)/$(basename -- "$public_keys")"
printf 'Using public keyring: %s\n' "$public_keys_abs"

mkdir -p .local/image

if [[ "$rebuild" == true || ! -f "$IMAGE_BIN" ]]; then
  if ! command -v go >/dev/null 2>&1; then
    printf 'error: go toolchain not found on PATH; install Go 1.25+ or add the cached toolchain (see README.md)\n' >&2
    exit 1
  fi
  printf 'Building %s...\n' "$IMAGE_BIN"
  CGO_ENABLED=0 GOOS=linux go build -trimpath -o "$IMAGE_BIN" ./cmd/messaging
  chmod 755 "$IMAGE_BIN"
fi

mkdir -p .local/cams-local
tmp_env=""
cleanup() {
  if [[ -n "$tmp_env" ]]; then
    rm -f -- "$tmp_env"
  fi
}
trap cleanup EXIT

if [[ "$reset_env" == true || ! -f "$ENV_FILE" ]]; then
  if ! docker info >/dev/null 2>&1; then
    printf 'error: Docker daemon is not reachable; cannot verify volume %s before generating %s.\n' "$DATA_VOLUME" "$ENV_FILE" >&2
    exit 1
  fi
  if docker volume inspect "$DATA_VOLUME" >/dev/null 2>&1; then
    printf 'error: Docker volume %s already exists; refusing to generate new passwords that would mismatch the existing database.\n' "$DATA_VOLUME" >&2
    printf 'Run scripts/local_cams_down.sh --volumes first (or reuse the original worktree dev.env).\n' >&2
    exit 1
  fi
  require_cmd openssl
  db_admin_pw=$(openssl rand -hex 24)
  messaging_pw=$(openssl rand -hex 24)
  redis_pw=$(openssl rand -hex 24)
  redis_edge_pw=$(openssl rand -hex 24)
  redis_monitor_pw=$(openssl rand -hex 24)
  tmp_env="${ENV_FILE}.tmp.$$"
  printf 'DB_ADMIN_PASSWORD=%s\nMESSAGING_PASSWORD=%s\nREDIS_PASSWORD=%s\nREDIS_EDGE_PASSWORD=%s\nREDIS_MONITOR_PASSWORD=%s\n' \
    "$db_admin_pw" "$messaging_pw" "$redis_pw" "$redis_edge_pw" "$redis_monitor_pw" > "$tmp_env"
  mv -f "$tmp_env" "$ENV_FILE"
  tmp_env=""
  printf 'Generated %s with fresh random passwords.\n' "$ENV_FILE"
fi

# Backfill any missing key without overwriting existing passwords.
for key in DB_ADMIN_PASSWORD MESSAGING_PASSWORD REDIS_PASSWORD REDIS_EDGE_PASSWORD REDIS_MONITOR_PASSWORD; do
  if ! grep -qE "^${key}=.+" "$ENV_FILE"; then
    require_cmd openssl
    val=$(openssl rand -hex 24)
    if [[ -s "$ENV_FILE" ]] && [[ "$(tail -c 1 "$ENV_FILE" | wc -l)" -eq 0 ]]; then
      printf '\n' >> "$ENV_FILE"
    fi
    printf '%s=%s\n' "$key" "$val" >> "$ENV_FILE"
  fi
done
chmod 600 "$ENV_FILE"

compose=(
  docker compose
  --env-file "$ENV_FILE"
  -f "$COMPOSE_FILE"
  -p "$COMPOSE_PROJECT"
)

printf 'Starting Campusly Messaging local CAMS stack...\n'
if ! PUBLIC_KEYS_FILE="$public_keys_abs" "${compose[@]}" up --build --force-recreate -d api worker edge; then
  printf 'error: docker compose up failed; recent logs:\n' >&2
  PUBLIC_KEYS_FILE="$public_keys_abs" "${compose[@]}" logs --no-color --tail=100 >&2 || true
  exit 1
fi

api_port="${CAMS_MESSAGING_API_PORT:-$(env_file_value CAMS_MESSAGING_API_PORT)}"
api_port="${api_port:-28094}"
worker_port="${CAMS_MESSAGING_WORKER_PORT:-$(env_file_value CAMS_MESSAGING_WORKER_PORT)}"
worker_port="${worker_port:-28095}"
ws_port="${CAMS_MESSAGING_WS_PORT:-$(env_file_value CAMS_MESSAGING_WS_PORT)}"
ws_port="${ws_port:-28096}"
edge_ops_port="${CAMS_MESSAGING_EDGE_OPS_PORT:-$(env_file_value CAMS_MESSAGING_EDGE_OPS_PORT)}"
edge_ops_port="${edge_ops_port:-28097}"

ready_names=(api worker edge-ops)
ready_urls=(
  "http://127.0.0.1:${api_port}/readyz"
  "http://127.0.0.1:${worker_port}/readyz"
  "http://127.0.0.1:${edge_ops_port}/readyz"
)

# Bounded readiness probe: every iteration checks HTTP /readyz; there is no
# assumed startup delay.
deadline=$((SECONDS + READY_TIMEOUT_SECONDS))
pending=(0 1 2)
while ((${#pending[@]} > 0)); do
  next=()
  for idx in "${pending[@]}"; do
    url="${ready_urls[$idx]}"
    if curl --fail --silent --max-time 2 -o /dev/null "$url" 2>/dev/null; then
      printf 'ready: %s (%s)\n' "${ready_names[$idx]}" "$url"
    else
      next+=("$idx")
    fi
  done
  if ((${#next[@]} == 0)); then
    break
  fi
  pending=("${next[@]}")
  if ((SECONDS >= deadline)); then
    printf 'error: timed out after %ss waiting for /readyz:\n' "$READY_TIMEOUT_SECONDS" >&2
    for idx in "${pending[@]}"; do
      printf '  - %s (%s)\n' "${ready_names[$idx]}" "${ready_urls[$idx]}" >&2
    done
    PUBLIC_KEYS_FILE="$public_keys_abs" "${compose[@]}" logs --no-color --tail=100 >&2 || true
    exit 1
  fi
  sleep 0.5
done

printf 'Campusly Messaging local CAMS stack is ready:\n'
printf '  API:       http://127.0.0.1:%s\n' "$api_port"
printf '  Worker:    http://127.0.0.1:%s (ops)\n' "$worker_port"
printf '  WebSocket: ws://127.0.0.1:%s/v1/ws\n' "$ws_port"
printf '  Edge ops:  http://127.0.0.1:%s\n' "$edge_ops_port"
