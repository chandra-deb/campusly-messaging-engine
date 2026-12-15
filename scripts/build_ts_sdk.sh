#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
OUT_DIR="$ROOT_DIR/sdk/ts/dist"

while [ "$#" -gt 0 ]; do
  case "$1" in
    --out-dir)
      if [ "$#" -lt 2 ]; then
        echo "build_ts_sdk.sh: --out-dir requires a value" >&2
        exit 2
      fi
      OUT_DIR="$2"
      shift 2
      ;;
    *)
      echo "build_ts_sdk.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

case "$OUT_DIR" in
  /*) ;;
  *) OUT_DIR="$ROOT_DIR/$OUT_DIR" ;;
esac

TOOLS_DIR="$ROOT_DIR/.local/ts-tools"
TOOLS_SRC_DIR="$ROOT_DIR/sdk/ts/tools"
TSC_BIN="$TOOLS_DIR/node_modules/.bin/tsc"
HASH_FILE="$TOOLS_DIR/.lock-sha256"

mkdir -p "$TOOLS_DIR"
cp "$TOOLS_SRC_DIR/package.json" "$TOOLS_DIR/package.json"
cp "$TOOLS_SRC_DIR/package-lock.json" "$TOOLS_DIR/package-lock.json"

LOCK_HASH=$(sha256sum "$TOOLS_SRC_DIR/package-lock.json" | awk '{print $1}')
CURRENT_HASH=""
if [ -f "$HASH_FILE" ]; then
  CURRENT_HASH=$(cat "$HASH_FILE")
fi

if [ ! -x "$TSC_BIN" ] || [ "$CURRENT_HASH" != "$LOCK_HASH" ]; then
  npm ci --prefix "$TOOLS_DIR" --ignore-scripts --no-audit --no-fund
  printf '%s\n' "$LOCK_HASH" > "$HASH_FILE"
fi

if [ ! -x "$TSC_BIN" ]; then
  echo "build_ts_sdk.sh: TypeScript compiler missing at $TSC_BIN" >&2
  exit 1
fi

rm -rf "$OUT_DIR"
mkdir -p "$OUT_DIR/esm" "$OUT_DIR/cjs"

"$TSC_BIN" -p "$ROOT_DIR/sdk/ts/tsconfig.esm.json" --outDir "$OUT_DIR/esm"
"$TSC_BIN" -p "$ROOT_DIR/sdk/ts/tsconfig.cjs.json" --outDir "$OUT_DIR/cjs"

printf '{"type":"module"}\n' > "$OUT_DIR/esm/package.json"
printf '{"type":"commonjs"}\n' > "$OUT_DIR/cjs/package.json"

echo "Built TypeScript SDK into $OUT_DIR"
