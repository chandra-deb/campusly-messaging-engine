#!/usr/bin/env bash
# Bounded two-guest qualification. Requires the owner's confirmed Free workspace.
set -euo pipefail
umask 077
if [[ $# != 2 || -e "$2" ]]; then
  printf 'Usage: %s FREESTYLE_KEY_FILE NEW_PROBE_DIRECTORY\n' "$0" >&2
  exit 2
fi
key=$(realpath "$1")
probe_dir=$(realpath -m "$2")
script_dir=$(dirname "$(realpath "$0")")
mkdir -p "$(dirname "$probe_dir")"
mkdir -m 700 "$probe_dir"
private="$probe_dir/private"
evidence="$probe_dir/evidence"
mkdir -m 700 "$private" "$evidence"
journal="$private/journal.json"
provider=(python3 -B "$script_dir/freestyle.py")
probe=(python3 -B "$script_dir/ingress_probe.py")
cleanup() {
  local status=$?
  if [[ -f "$journal" ]]; then
    "${provider[@]}" down --key-file "$key" --journal "$journal" >"$evidence/teardown.json" || status=1
  fi
  "${provider[@]}" inventory --key-file "$key" >"$evidence/inventory-after.json" || status=1
  printf '%s\n' "$status" >"$evidence/exit-status"
  (cd "$evidence" && find . -type f ! -name checksums.sha256 -print0 | sort -z | xargs -0 sha256sum) >"$evidence/checksums.sha256"
  printf 'Evidence at %s\n' "$evidence"
  return "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
"${provider[@]}" inventory --key-file "$key" >"$evidence/inventory-before.json"
"${provider[@]}" create --mode probe --seconds 600 --free-plan-confirmed --key-file "$key" --journal "$journal" \
  >"$evidence/allocation.json"
openssl rand -hex 24 >"$private/token"
chmod 600 "$private/token"
for role in api generator; do
  "${provider[@]}" upload --key-file "$key" --journal "$journal" --role "$role" \
    --file "$script_dir/ingress_probe.py" --destination /tmp/f32-probe.py
  "${provider[@]}" upload --key-file "$key" --journal "$journal" --role "$role" \
    --file "$private/token" --destination /tmp/f32-probe-token
done
cat >"$private/server.sh" <<'EOF'
set -eu
cd /tmp
nohup timeout 420 python3 -B f32-probe.py serve --port 18080 --token-file f32-probe-token </dev/null >/tmp/f32-probe-server.log 2>&1 &
EOF
"${provider[@]}" exec --key-file "$key" --journal "$journal" --role api --file "$private/server.sh" >"$evidence/server.json"
"${provider[@]}" route --port 18080 --key-file "$key" --journal "$journal" >"$evidence/route.json"
domain=$(jq -r '.tls.domain' "$journal")
internal=$(jq -r '.guest_specs.api.private_ipv4' "$journal")

remote_probe() {
  local mode=$1 family=$2 target=$3 port=$4
  printf 'python3 -B /tmp/f32-probe.py sample --mode %s --family %s --host %s --port %s --count 3 --token-file /tmp/f32-probe-token\n' \
    "$mode" "$family" "$target" "$port" >"$private/sample.sh"
  "${provider[@]}" exec --key-file "$key" --journal "$journal" --role generator --file "$private/sample.sh" \
    >"$evidence/cloud-$mode-$family.json"
}

ok=0
remote_probe private ipv4 "$internal" 18080 || ok=1
for mode in https wss; do
  remote_probe "$mode" first "$domain" 443 || ok=1
  for family in ipv4 ipv6; do
    timeout 16 "${probe[@]}" sample --mode "$mode" --host "$domain" --port 443 \
      --family "$family" --count 3 --token-file "$private/token" >"$evidence/external-$mode-$family.jsonl" || true
  done
done
exit "$ok"
