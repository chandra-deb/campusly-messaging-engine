# Local CAMS + H5 Compose bundle

Isolated local messaging stack for the F7.2b Core (`CAMS`) and H5
(`cams-h5`) integration. This bundle runs in Compose project
`campusly-messaging-cams-local` with its own PostgreSQL volume and loopback
ports `28094-28097`, so it never collides with root `compose.yaml`
(`campusly-messaging-dev`), `deployments/production/`, or `make verify`.

It reuses the same static binary and `deployments/Dockerfile` as the root
development stack and keeps the hardened container settings: `read_only: true`,
`cap_drop: [ALL]`, `no-new-privileges:true`, non-root engine user, loopback-only
host ports, and the app-scoped Redis ACL. Only the CAMS-generated public keyring
is mounted into `api` and `edge`; `.local/issuer/public.json` is never used.

## Services and defaults

| Service | Host bind | Container | Notes |
| --- | --- | --- | --- |
| `api` | `127.0.0.1:${CAMS_MESSAGING_API_PORT:-28094}` | `8090` | HTTP API, exact-origin CORS |
| `worker` | `127.0.0.1:${CAMS_MESSAGING_WORKER_PORT:-28095}` | `8091` | `/healthz`, `/readyz`, `/metrics` |
| `edge` | `127.0.0.1:${CAMS_MESSAGING_WS_PORT:-28096}` | `8092` | `ws://.../v1/ws` live WebSocket |
| `edge` ops | `127.0.0.1:${CAMS_MESSAGING_EDGE_OPS_PORT:-28097}` | `8093` | `/healthz`, `/readyz`, `/metrics` |
| `db`, `redis` | no host port | internal | PostgreSQL volume `campusly-messaging-cams-local_data` |

Default app settings:

- `APP_ID=campusly`
- `TOKEN_ISSUER=campusly-core-local`
- `CORS_ALLOWED_ORIGINS=http://127.0.0.1:5173,http://localhost:5173`
- `WS_ALLOWED_ORIGINS=http://127.0.0.1:5173,http://localhost:5173`
- Database pools (`DB_MAX_IDLE_CONNS == DB_MAX_OPEN_CONNS`): `api` `16/16`,
  `worker` `4/4`, `edge` `12/12`; connection lifetime `30m`, idle time `15m`.
- Redis users: `default off`; `worker` may `PING`/`PUBLISH` and `edge` may
  `PING`/`SUBSCRIBE`/`UNSUBSCRIBE` only on
  `messaging:v1:app:$APP_ID:conv:*`; `monitor` may `PING`/`INFO`/`PUBSUB`.

Override any of these by exporting the variable before calling
`scripts/local_cams_up.sh`.

## Prerequisites

- Docker Engine with Compose v2+
- Go 1.25+ on `PATH` (needed when `scripts/local_cams_up.sh` builds
  `.local/image/messaging`; if `go` is missing, add the cached toolchain from
  the repository README):
  ```bash
  command -v go >/dev/null || export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
  ```
- `openssl`, `curl`, and `python3`
- A `CAMS` checkout for signing-key generation and the Core API
- A `cams-h5` checkout with Node dependencies installed

## 1. Generate signing keys in CAMS (via Docker Compose)

In the `CAMS` repository, generate an Ed25519 PKCS#8 signing key and public
keyring using the CAMS Docker Compose backend image (no host `.venv` needed):

```bash
cd /path/to/CAMS
mkdir -p .local/messaging
docker compose -f docker-compose.yml -f docker-compose.override.yml run --rm --no-deps backend \
  python -m app.messaging.keyring generate \
  --kid local-cams-k1 \
  --private-out /app/.local/messaging/signing.pem \
  --public-json /app/.local/messaging/public.json
```

It writes the PKCS#8 PEM private key (`0600`, used only by CAMS) and
`public.json` (`0644`) containing the 32-byte raw public key in standard
Base64. Copy or reference that `public.json`:

```bash
mkdir -p /path/to/campusly-messaging/.local/cams-local
cp /path/to/CAMS/.local/messaging/public.json /path/to/campusly-messaging/.local/cams-local/public.json
# or pass its path directly:
scripts/local_cams_up.sh --public-keys /path/to/CAMS/.local/messaging/public.json
```

`local_cams_up.sh` verifies the file exists and contains non-empty JSON, then
sets `chmod 644` so container UID `65532` can read it. Never point this bundle
at `.local/issuer/public.json`; that is the unrelated `devissuer` key for the
default development stack.

## 2. Start the Messaging stack

From the `campusly-messaging` repository root:

```bash
scripts/local_cams_up.sh
# or with an explicit keyring, or to force a rebuild / reset local passwords:
scripts/local_cams_up.sh --public-keys /path/to/public.json
scripts/local_cams_up.sh --rebuild
scripts/local_cams_up.sh --reset
```

On first run the script:

1. Builds `.local/image/messaging` (`CGO_ENABLED=0 GOOS=linux`) if missing (or
   with `--rebuild`).
2. Creates `.local/cams-local/dev.env` (`0600`) with random hex values for
   `DB_ADMIN_PASSWORD`, `MESSAGING_PASSWORD`, `REDIS_PASSWORD`,
   `REDIS_EDGE_PASSWORD`, and `REDIS_MONITOR_PASSWORD`. Existing passwords are
   reused on later runs; `--reset` is the only way it overwrites them.
3. Runs:
   ```bash
   docker compose --env-file .local/cams-local/dev.env \
     -f deployments/local-cams/compose.yaml \
     -p campusly-messaging-cams-local up --build --force-recreate -d api worker edge
   ```
   (`--force-recreate` ensures `api` and `edge` reload mounted `public.json`
   changes even when their container config hash is unchanged.)
4. Polls `/readyz` on `127.0.0.1:28094`, `127.0.0.1:28095`, and
   `127.0.0.1:28097` for up to 60 seconds and prints container logs on timeout.

`--reset` changes local database credentials, which PostgreSQL only initializes
on an empty volume. Run `scripts/local_cams_down.sh --volumes` before using
`--reset` on an existing stack.

## 3. Start CAMS (Core) via Docker Compose

CAMS ships `docker-compose.messaging.yml`, which attaches the `backend`
container to the API-only `campusly-messaging-cams-api` bridge network so
Core reaches the Messaging Engine internally at `http://messaging-api:8090`
(with zero network access to Messaging's private `db` or `redis` containers)
while browsers still connect over `127.0.0.1:28094` / `ws://127.0.0.1:28096/v1/ws`:

```bash
cd /path/to/CAMS
docker compose \
  -f docker-compose.yml \
  -f docker-compose.override.yml \
  -f docker-compose.messaging.yml \
  up --build -d backend
```

`docker-compose.messaging.yml` mounts `./.local/messaging/signing.pem`
read-only at `/run/secrets/messaging-signing.pem`, sets
`MESSAGING_ENABLED=true`, `MESSAGING_APP_ID=campusly`,
`MESSAGING_TOKEN_ISSUER=campusly-core-local`, `MESSAGING_SERVICE_SUB=cams-core`,
`MESSAGING_ENGINE_HTTP_URL=${MESSAGING_COMPOSE_ENGINE_HTTP_URL:-http://messaging-api:8090}`
(so a host `.env` setting of `MESSAGING_ENGINE_HTTP_URL=http://127.0.0.1:28094`
never leaks into the container),
`MESSAGING_PUBLIC_HTTP_URL=http://127.0.0.1:28094`,
`MESSAGING_PUBLIC_WS_URL=ws://127.0.0.1:28096/v1/ws`,
`MESSAGING_SIGNING_KID=local-cams-k1`, and allows the H5 Vite dev origins
(`http://127.0.0.1:5173`, `http://localhost:5173`). When
`MESSAGING_ENABLED=false`, every `/api/messaging/*` route fails closed with
`503`.

## 4. Start H5 Vite

Pin the dev server to the exact origin allowlist:

```bash
cd /path/to/cams-h5
VITE_CHAT_DATA_SOURCE=api npm run dev:h5 -- --host 127.0.0.1 --port 5173 --strictPort
```

Use `http://127.0.0.1:5173` or `http://localhost:5173` in the browser. Optional
static overrides fall back to the URLs returned by `POST /api/messaging/token`:

```bash
export VITE_MESSAGING_HTTP_URL=http://127.0.0.1:28094
export VITE_MESSAGING_WS_URL=ws://127.0.0.1:28096/v1/ws
```

Changing the host, port, or scheme breaks the exact `CORS_ALLOWED_ORIGINS` /
`WS_ALLOWED_ORIGINS` match and is rejected by the Engine.

## Health checks and logs

```bash
curl -fsS http://127.0.0.1:28094/readyz
curl -fsS http://127.0.0.1:28095/readyz
curl -fsS http://127.0.0.1:28097/readyz
docker compose --env-file .local/cams-local/dev.env \
  -f deployments/local-cams/compose.yaml \
  -p campusly-messaging-cams-local logs -f api worker edge
```

## Teardown

Stop the CAMS `backend` container first so it detaches from the shared
`campusly-messaging-cams-api` bridge network, then tear down the Messaging
stack:

```bash
# 1. Detach CAMS backend from campusly-messaging-cams-api
cd /path/to/CAMS
docker compose \
  -f docker-compose.yml \
  -f docker-compose.override.yml \
  -f docker-compose.messaging.yml \
  down

# 2. Tear down the local Messaging stack
cd /path/to/campusly-messaging
scripts/local_cams_down.sh           # remove containers, keep the DB volume
scripts/local_cams_down.sh --volumes # or -v: also wipe the isolated DB volume
```

This only affects the `campusly-messaging-cams-local` Compose project; root
`compose.yaml`, `deployments/production/`, and verification stacks remain
untouched.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `CAMS_MESSAGING_API_PORT` | `28094` | Loopback host port for the HTTP API |
| `CAMS_MESSAGING_WORKER_PORT` | `28095` | Loopback host port for worker ops |
| `CAMS_MESSAGING_WS_PORT` | `28096` | Loopback host port for WebSocket edge |
| `CAMS_MESSAGING_EDGE_OPS_PORT` | `28097` | Loopback host port for edge ops |
| `PUBLIC_KEYS_FILE` | `.local/cams-local/public.json` | CAMS `public.json` keyring (`--public-keys` overrides) |
| `APP_ID` | `campusly` | App scope for tokens, DB rows, and Redis ACL |
| `TOKEN_ISSUER` | `campusly-core-local` | Expected JWT issuer in `api` and `edge` |
| `CORS_ALLOWED_ORIGINS` | `http://127.0.0.1:5173,http://localhost:5173` | Exact HTTP Origin allowlist |
| `WS_ALLOWED_ORIGINS` | `http://127.0.0.1:5173,http://localhost:5173` | Exact WebSocket Origin allowlist |
| `API_DB_MAX_OPEN_CONNS` / `API_DB_MAX_IDLE_CONNS` | `16` / `16` | API pool size |
| `WORKER_DB_MAX_OPEN_CONNS` / `WORKER_DB_MAX_IDLE_CONNS` | `4` / `4` | Worker pool size |
| `EDGE_DB_MAX_OPEN_CONNS` / `EDGE_DB_MAX_IDLE_CONNS` | `12` / `12` | Edge pool size |
