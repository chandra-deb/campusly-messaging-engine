# Production deployment template

This directory is a generic, single-host Compose template for deploying the
messaging engine behind a TLS-terminating reverse proxy. It is a starting
point: operators supply their own image tag, secrets, keyring, and origin
allowlists. No product-specific domains or credentials belong in these files.

## Files

- `compose.yaml` — PostgreSQL, Redis, the one-shot schema migrator, and the
  `api`, `worker`, and `edge` processes.
- `production.env.example` — required variables and production defaults.
  Copy it to a secret-managed file with mode `0600` and replace placeholders.
- `verify_production.py` — stdlib-only static checks for this bundle and the
  root development Compose passthroughs.

```sh
python3 -B deployments/production/verify_production.py
```

## Reverse proxy and loopback binds

Only `api`, `worker`, and `edge` publish host ports, and all of them bind to
`127.0.0.1`; the database and Redis publish no host ports. Place a
TLS-terminating reverse proxy on the same host and terminate HTTPS there.

- Proxy public API traffic to `127.0.0.1:8090`.
- Proxy `/v1/ws` to `127.0.0.1:8092` and preserve the HTTP/1.1 `Upgrade` and
  `Connection` hop-by-hop headers. Do not rewrite the `Origin` header; the
  edge matches it byte-for-byte against `WS_ALLOWED_ORIGINS`.
- Keep `127.0.0.1:8091` (worker operations) and `127.0.0.1:8093` (edge
  operations) private to local monitoring and never expose them publicly;
  unlike the API listener (`8090`), those internal listeners do not enforce
  CORS origin rejection.

`api`, `worker`, `edge`, `migrate`, and `redis` run with a read-only root
filesystem, all Linux capabilities dropped, and `no-new-privileges`. Redis
also runs as `999:1000` with a small `/data` tmpfs and no persistence.

## Redis ACL isolation

Redis starts with `user default off` and only three least-privilege users
derived from `APP_ID`:

- `worker` may only `PING` and `PUBLISH` on
  `messaging:v1:app:$APP_ID:conv:*`.
- `edge` resets channels and may only `PING`, `SUBSCRIBE`, and `UNSUBSCRIBE`
  on `messaging:v1:app:$APP_ID:conv:*`.
- `monitor` may only `PING`, `INFO`, and `PUBSUB` for local health checks.

Each process receives only its own Redis credential. There are no shared
test users; rotating a credential or changing `APP_ID` is a coordinated
restart of Redis and the processes that use it.

## Database pool sizing

The engine binary has conservative development defaults, but production
Compose sets the same idle and open connection counts per role:

| Role | `DB_MAX_OPEN_CONNS` | `DB_MAX_IDLE_CONNS` | `DB_CONN_MAX_LIFETIME` | `DB_CONN_MAX_IDLE_TIME` |
| --- | --- | --- | --- | --- |
| `api` | 16 | 16 | 30m | 15m |
| `worker` | 4 | 4 | 30m | 15m |
| `edge` | 12 | 12 | 30m | 15m |

Total default max open connections are `16 + 4 + 12 = 32`, leaving headroom
below a default PostgreSQL limit of 100 connections (keep the sum at or below
70 to preserve operational headroom). Always set
`DB_MAX_IDLE_CONNS == DB_MAX_OPEN_CONNS` for every role: an idle pool smaller
than the open pool discards connections under load, creating connection churn
and avoidable `connect_timeout` failures. If you lower a role's
`*_DB_MAX_OPEN_CONNS`, lower its `*_DB_MAX_IDLE_CONNS` to match — the binary
refuses to start if `DB_MAX_IDLE_CONNS > DB_MAX_OPEN_CONNS`. Both duration
values per role (`DB_CONN_MAX_LIFETIME` and `DB_CONN_MAX_IDLE_TIME`) must be
positive Go durations.

Database and Redis passwords in the environment file must be URL-safe (avoid
unencoded `@`, `:`, `/`, `?`, `#`, `%`, or whitespace) because Compose
interpolates them directly into `DATABASE_URL` and `REDIS_URL`.

## Canonical origin allowlists

`CORS_ALLOWED_ORIGINS` (HTTP API) and `WS_ALLOWED_ORIGINS` (WebSocket edge) are
comma-separated exact-match allowlists. Every entry must be a canonical
`https://host[:port]` origin:

- Use lowercase scheme and host, with no path, trailing slash, query,
  fragment, userinfo, or wildcard. Omit default ports (`:443` for `https://`):
  browsers omit default ports from the `Origin` header, so configuring `:443`
  will not byte-match real browser requests and will reject them with
  `403 forbidden`.
- Do not use `*`; a wildcard authorizes nothing. Multiple `Origin` headers,
  `null`, and empty values are rejected.
- Requests without an `Origin` header remain allowed for non-browser SDKs;
  on the HTTP API listener (`8090`), any present `Origin` on operations routes
  (`/healthz`, `/readyz`, `/metrics`) is rejected with `403 forbidden`.
- Allowed HTTP origins receive the exact `Access-Control-Allow-Origin` value
  and `Vary: Origin` on success and error responses, never `*` and never
  `Access-Control-Allow-Credentials`.

## Public key rotation

Public keys are mounted read-only at `/public.json` from `PUBLIC_KEYS_FILE`
into `api` and `edge` (ensure the host file is readable by container UID
`65532`, the non-root engine runtime user); the private signing key stays with
the issuer and is never deployed with the engine.

To rotate keys without invalidating live sessions:

1. Add the new public key alongside the old key in the keyring JSON and deploy
   the updated file to every `api` and `edge` verifier, restarting them so the
   keyring reloads.
2. Switch the issuer to sign new credentials with the new `kid`.
3. Keep the old public key deployed until every credential signed with it has
   expired (at most ten minutes plus clock leeway), then remove it and restart
   the verifiers.
4. For emergency removal, remove the compromised key immediately and restart
   all verifiers; tokens signed by that key fail on the next request.

## Schema v5 drain and upgrade

`api`, `worker`, and `edge` share an exact schema compatibility window; mixed
versions are rejected at startup and by `/readyz`. Upgrade procedure:

1. Stop accepting traffic at the reverse proxy and drain old `api`, `worker`,
   and `edge` processes. Compose allows a 12-second worker grace period and a
   15-second edge grace period.
2. Take a verified PostgreSQL backup (`pg_dump`) or volume snapshot before
   migrating.
3. Run the one-shot `migrate` service (`docker compose ... up migrate`) to
   apply schema version 5. The migration runs under an advisory lock and rolls
   back atomically on failure.
4. Start the new `api`, `worker`, and `edge` services together on the same
   image, verify `/readyz`, then reopen the reverse proxy.

There are no destructive down migrations. If a failed migration occurs, fix
forward; restoring a pre-upgrade backup discards writes committed after the
backup and can resurrect deleted groups or recalled messages, so reconcile
access and tombstones before reopening traffic.
