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
  ( set -o noclobber
    { echo "DB_ADMIN_PASSWORD=$(openssl rand -hex 24)"
      echo "MESSAGING_PASSWORD=$(openssl rand -hex 24)"
      echo "REDIS_PASSWORD=$(openssl rand -hex 24)"
      echo "REDIS_TEST_PASSWORD=$(openssl rand -hex 24)"
    } > .local/dev.env )
fi
for key in REDIS_PASSWORD REDIS_TEST_PASSWORD; do
  if ! grep -q "^${key}=" .local/dev.env; then
    printf '%s=%s\n' "$key" "$(openssl rand -hex 24)" >> .local/dev.env
  fi
done
chmod 600 .local/dev.env
CGO_ENABLED=0 GOOS=linux go build -trimpath -o .local/image/messaging ./cmd/messaging
chmod 755 .local/image/messaging
