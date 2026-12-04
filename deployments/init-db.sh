#!/bin/sh
set -eu
# A private development cluster. Only the database owner credential goes to Messaging.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname messaging --set=role_password="$MESSAGING_PASSWORD" <<'SQL'
CREATE ROLE messaging LOGIN PASSWORD :'role_password';
ALTER DATABASE messaging OWNER TO messaging;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SQL
