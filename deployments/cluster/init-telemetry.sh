#!/bin/sh
set -eu
# A private development cluster. This script runs after 01-role.sh, on a fresh
# PostgreSQL volume only, and creates the read-only telemetry role.
#
# psql does NOT substitute :'variables' inside a dollar-quoted DO $$ ... $$
# block, so the role is created by a generated statement executed with
# \gexec instead. That stays idempotent without ever printing the password.
: "${TELEMETRY_PG_PASSWORD:?TELEMETRY_PG_PASSWORD is required}"
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname messaging \
  --set=telemetry_password="$TELEMETRY_PG_PASSWORD" <<'SQL'
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SELECT format(
  'CREATE ROLE f32_telemetry LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE',
  :'telemetry_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'f32_telemetry') \gexec
GRANT CONNECT ON DATABASE messaging TO f32_telemetry;
REVOKE ALL ON SCHEMA public FROM f32_telemetry;
GRANT pg_read_all_stats TO f32_telemetry;
-- Server-side read-only even when a client omits PGOPTIONS.
ALTER ROLE f32_telemetry SET default_transaction_read_only = on;
SQL
