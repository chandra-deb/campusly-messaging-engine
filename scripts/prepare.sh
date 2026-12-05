#!/usr/bin/env bash
set -euo pipefail
umask 077
mkdir -p .local/image
go build -o .local/devissuer ./cmd/devissuer
if [[ ! -d .local/issuer ]]; then .local/devissuer init .local/issuer; fi
chmod 700 .local/issuer
if [[ -f .local/issuer/signing.key ]]; then chmod 600 .local/issuer/signing.key; fi
# The API container runs under another uid and mounts only this public file.
chmod 644 .local/issuer/public.json
if [[ ! -e .local/dev.env ]]; then
  db_admin_pw=$(openssl rand -hex 24)
  messaging_pw=$(openssl rand -hex 24)
  redis_pw=$(openssl rand -hex 24)
  redis_test_pw=$(openssl rand -hex 24)
  redis_edge_pw=$(openssl rand -hex 24)
  redis_monitor_pw=$(openssl rand -hex 24)
  ( set -o noclobber
    printf 'DB_ADMIN_PASSWORD=%s\nMESSAGING_PASSWORD=%s\nREDIS_PASSWORD=%s\nREDIS_TEST_PASSWORD=%s\nREDIS_EDGE_PASSWORD=%s\nREDIS_MONITOR_PASSWORD=%s\n' \
      "$db_admin_pw" "$messaging_pw" "$redis_pw" "$redis_test_pw" "$redis_edge_pw" "$redis_monitor_pw" > .local/dev.env )
fi
chmod 600 .local/dev.env
for key in REDIS_PASSWORD REDIS_TEST_PASSWORD REDIS_EDGE_PASSWORD REDIS_MONITOR_PASSWORD; do
  if ! grep -q "^${key}=" .local/dev.env; then
    val=$(openssl rand -hex 24)
    if [[ -s .local/dev.env ]] && [[ "$(tail -c 1 .local/dev.env | wc -l)" -eq 0 ]]; then
      printf '\n' >> .local/dev.env
    fi
    printf '%s=%s\n' "$key" "$val" >> .local/dev.env
  fi
done
chmod 600 .local/dev.env
CGO_ENABLED=0 GOOS=linux go build -trimpath -o .local/image/messaging ./cmd/messaging
chmod 755 .local/image/messaging
