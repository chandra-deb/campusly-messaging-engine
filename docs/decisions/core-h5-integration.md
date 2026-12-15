# F7.2b Core and H5 adapter integration • 15 December 2026

Accepted as the frozen F7.2b design baseline following pre-design architecture consultancy across `campusly-messaging` (`f7.2a-verified`, `e73070db5b89b5e2b5c110452c9878db74bf656c`), `CAMS` (`staging` at `89f46bf`), and `cams-h5` (`feat/chat-assistant-ux` at `d8d393a`). The standalone Messaging Engine Schema v5 wire contract ([protocol.md](../contracts/protocol.md), [api/openapi.yaml](../../api/openapi.yaml)) and `@campusly/messaging-sdk` remain unmodified.

## 1. Trust boundary and Ed25519 credential minter (`CAMS`)

1. **Zero new dependencies:** `CAMS` mints compact JWS credentials (`alg: "EdDSA"`, `typ: "messaging+jwt"`, `kid`) directly with stdlib `base64`/`json` and the already-installed `cryptography 46.0.3` `Ed25519PrivateKey`.
2. **Configuration and fail-closed startup:**
   - Settings (`app/core/config.py`, secrets stored as `pydantic.SecretStr`):
     - `MESSAGING_ENABLED: bool = False`
     - `MESSAGING_APP_ID: str = "campusly"`
     - `MESSAGING_TOKEN_ISSUER: str = "campusly-core-local"`
     - `MESSAGING_SERVICE_SUB: str = "cams-core"` (must remain constant across key rotations because the Engine keys `client_key` idempotency on `(app, provision_creator, client_key)`)
     - `MESSAGING_ENGINE_HTTP_URL: str = "http://127.0.0.1:28094"` (Core → Engine)
     - `MESSAGING_PUBLIC_HTTP_URL: str = "http://127.0.0.1:28094"` (H5 → Engine HTTP)
     - `MESSAGING_PUBLIC_WS_URL: str = "ws://127.0.0.1:28096/v1/ws"` (H5 → Engine WebSocket)
     - `MESSAGING_SIGNING_KID: str = ""`
     - `MESSAGING_SIGNING_KEY_FILE: str | None = None` (preferred) / `MESSAGING_SIGNING_KEY_PEM: SecretStr | None = None` (exclusive: fail closed if neither or both are set when enabled)
     - `MESSAGING_HUMAN_TOKEN_TTL_SECONDS: int = 600` (`60 <= ttl <= 600`)
     - `MESSAGING_SERVICE_TOKEN_TTL_SECONDS: int = 60` (`10 <= ttl <= 300`)
     - `MESSAGING_HUMAN_SCOPES: str = "join send history leave discover invites:write invites:read members:read"`
   - Key format: single canonical **PKCS#8 PEM** (`serialization.load_pem_private_key(..., password=None)`, asserting `Ed25519PrivateKey`) with a startup sign/verify self-test. When `MESSAGING_ENABLED=False`, every `/api/messaging/*` route fails closed with `503 ServiceUnavailableError`.
   - Keyring CLI helper (`python -m app.messaging.keyring generate | public-json`) writes PKCS#8 PEM (`0600`) and atomic `public.json` (`0644`, readable by container UID `65532`) encoding the 32-byte raw public key with **standard Base64** (matching `internal/identity/identity.go` `base64.StdEncoding`), whereas JWS segments use unpadded **Base64url**.
3. **Sub-second refresh collision guard (`jti`):** RFC 8032 Ed25519 signing is deterministic. Every minted JWS payload includes `"jti": uuid4().hex` so refreshes within the same wall-clock second never produce byte-identical strings that would trip `TokenManager`'s `StaleTokenError` guard.
4. **Principal kinds and scope isolation:**
   - Only `human` and `service` principals are minted in F7.2b (`agent` deferred to F8).
   - **Hard security invariant:** `mint_human_token()` MUST reject `conversations:delete`, `provision`, and `members:write` at both configuration startup and mint time — no human JWT (client-returned or internal) may ever carry those three scopes.
   - Service tokens are minted fresh per outbound Engine call (`ttl=60s`, never cached/logged/returned) with the single least-privilege scope required (`provision`, `members:read`, `members:write`, or `conversations:delete`).
   - **Residual scope note:** Per owner decision, human tokens carry `join send history leave discover invites:write invites:read members:read`. Because Core groups are provisioned `private`/`managed`, `join` and `discover` cannot admit into Core groups, though `invites:write` + `join` could allow a group manager calling the Engine directly to issue Engine-native invitations bypassing Core's short-code `max_uses`/revocation ledger. `MESSAGING_HUMAN_SCOPES` is configurable so deployment policy can tighten it to `send history leave members:read` without changing H5.
5. **Human token endpoint (`POST /api/messaging/token`):**
   - Empty body (no Pydantic body param, avoiding `422` when `http.client.ts` sends `Content-Type: application/json` with 0 bytes). Requires `get_current_user` (verifying `User.is_active == True` on every mint). Sets `Cache-Control: no-store`.
   - Uses `ttl=600s` (Engine maximum), giving ~508s proactive renewal (`min(90s, ttl/2)` lead), ~90s guaranteed Core-outage floor, and ~5.7m median degraded survival while preserving the 10-minute deactivation bound.
   - Response (`200 OK`): `{ "token", "token_type": "messaging+jwt", "expires_in", "expires_at", "app_id", "issuer", "principal": { "kind": "human", "sub": "<User.id>" }, "http_base_url", "ws_url" }`.

## 2. Stateless DMs and crash-safe group provisioning (`CAMS`)

1. **Purely user-created chats:** Messaging groups are decoupled from Campusly activities and organizations. No activity/organization foreign keys exist in messaging tables.
2. **Stateless DMs (`POST /api/messaging/dms`):**
   - Body `{ "peer_user_id": "<uuid>" }`. Rejects self-DM (`400 ValidationError`). Verifies peer exists with `is_active == True` (`404 NotFoundError`). Closes DB work before calling Engine `POST /v1/conversations` (`service`, `scope="provision"`) with `kind="direct"`, `visibility="private"`, `admission="managed"`, `members=[caller, peer]` (no `client_key`, no `role`). Returns `200 { "conversation_id", "kind": "direct", "peer": <PrincipalProfile> }`.
   - Core stores no DM table; Engine owns canonical pair deduplication and returns `peer` on inbox rows.
3. **Group metadata and crash-safe two-phase provisioning (`messaging_groups`):**
   - Alembic migration chained directly from single head `4d9ba5fe3c17` (verified with `tests/test_migration_history.py`).
   - **Confused-deputy `client_key` isolation:** Callers supply (or omit for server-generated) `client_key` (`^[A-Za-z0-9._-]{1,64}$`), scoped per user via `UNIQUE (creator_user_id, client_key)`. Core allocates `id = uuid4()` and sends `engine_client_key = f"grp-{id.hex}"` (`UNIQUE`) to the Engine so one user can never collide with or probe another user's provision keys.
   - Core stores exact `provision_body` JSONB (`{"kind":"group","visibility":"private","admission":"managed","client_key":engine_client_key,"members":[{"kind":"human","sub":caller.id,"role":"manager"}]}`) so retries replay byte-equivalent canonical payloads (matching Engine `provision_hash`).
   - Columns: `id` (UUID PK), `conversation_id` (UUID nullable UNIQUE), `creator_user_id` (VARCHAR FK `users.id` ON DELETE RESTRICT), `client_key` (VARCHAR(64)), `engine_client_key` (VARCHAR(128) UNIQUE), `name` (VARCHAR(100)), `description` (VARCHAR(500) DEFAULT `''`), `provision_body` (JSONB), `status` (`provisioning | active | deleting | deleted`), `deleting_by_user_id` (VARCHAR nullable FK `users.id` ON DELETE SET NULL), `created_at`, `updated_at`, `deleted_at`.
   - **No DB transaction spans outbound `httpx` calls:**
     - **Tx 1:** Insert `status='provisioning'` with `ON CONFLICT (creator_user_id, client_key) DO NOTHING`. On conflict, verify `(name, description)` match (`409 ConflictError` otherwise); return `200` if `active`; raise `404` if `deleting`/`deleted`; continue to Phase 2 if `provisioning`. Commit Tx 1.
     - **Phase 2 (HTTP):** Call Engine `POST /v1/conversations` (`service`, `scope="provision"`) with `provision_body`. `503`/timeout leaves row `provisioning` (`503 ServiceUnavailableError`, safely retryable with same `client_key`). Engine `404` (retired out-of-band) marks `deleted` and raises `404`.
     - **Tx 2:** Lock row `FOR UPDATE`; transition `provisioning -> active`, store `conversation_id`, and insert a default active invite (`max_uses=NULL`) `ON CONFLICT DO NOTHING`. Commit and return `201` (or `200` on active replay).
   - **Crash self-healing on `POST /api/messaging/groups/resolve`:** If caller has stale `provisioning` rows (`created_at < now() - 5s`) and requested `conversation_ids` misses a room, Core replays `engine_client_key` once against Engine to finalize `active`.
4. **Group metadata reads (no `PATCH`):**
   - `cams-h5` `group-info.vue` renders group title (`:526`) and description (`:534`) read-only; no metadata `PATCH` endpoint is added.
   - `POST /api/messaging/groups/resolve` (`conversation_ids`: 0..100): queries `status IN ('active', 'deleting')`, verifies caller membership via bounded `asyncio.Semaphore(8)` Engine `members:read` (O(1) `human` `members:read` `limit=1`), returns `{ "groups": [{ "conversation_id", "name", "description", "created_at" }] }` (never includes `invite_code`).
   - `GET /api/messaging/groups/{conversation_id}`: verifies `status IN ('active', 'deleting')` and caller membership via Engine `service` `members:read` (`404` if non-member); returns `{ "conversation_id", "name", "description", "created_at", "caller_role", "member_count", "active_invite" }` where `active_invite` (`{ "code", "max_uses", "use_count", "created_at" }`) is included **only when `caller_role == "manager"` and `status == "active"`** (preventing rotated codes from leaking to non-managers).

## 3. Simple revocable short invite codes and `max_uses` concurrency (`CAMS`)

1. **Schema (leased reservation ledger):**
   - `messaging_group_invites`: `id` (UUID PK), `group_id` (UUID FK `messaging_groups.id` ON DELETE CASCADE), `code` (VARCHAR(16) UNIQUE, 12-char CSPRNG Crockford uppercase `23456789ABCDEFGHJKMNPQRSTUVWXYZ`), `created_by_user_id` (VARCHAR FK `users.id`), `max_uses` (INTEGER nullable `>= 1`), `consumed_count` (INTEGER default 0 `>= 0`), `reserved_count` (INTEGER default 0 `>= 0`), `revoked_at` (TIMESTAMPTZ nullable), `created_at` (TIMESTAMPTZ). Check constraint: `max_uses IS NULL OR consumed_count + reserved_count <= max_uses`. Partial unique index `uq_mgi_one_active_per_group ON (group_id) WHERE revoked_at IS NULL`.
   - `messaging_group_invite_redemptions`: `(invite_id, user_id)` PK, `state` (`reserved | redeemed`), `redemption_count` (INTEGER default 0 `>= 0`), `lease_token` (UUID nullable), `lease_expires_at` (TIMESTAMPTZ nullable), `created_at`, `redeemed_at`.
   - **Global lock hierarchy across all Core transactions:** `messaging_groups` → `messaging_group_invites` → `messaging_group_invite_redemptions`.
2. **Manager endpoints:**
   - `POST /api/messaging/groups/{conversation_id}/invites` (`{ "max_uses": int | null }`): verifies caller is `manager` via Engine `members:read` (`404` non-member, `403` non-manager); in one tx locks `messaging_groups FOR SHARE` (`status == 'active'`), revokes any prior live invite, inserts a fresh 12-char code (up to 3 collision retries), returns `{ "code", "max_uses", "use_count": 0, "created_at" }`.
   - `POST /api/messaging/groups/{conversation_id}/invites/revoke` (empty body): verifies `manager`; revokes active invite (`204 No Content`).
3. **Authenticated preview (`GET /api/messaging/invites/{code}`):**
   - Requires `get_current_user`. Normalizes `code = raw.strip().upper().replace("-", "").replace(" ", "")`.
   - Uniform `404 NotFoundError` when unknown, revoked, group not `active`, Engine room missing/empty (abandoned last-manager leave guard), or invite full while `not already_member`.
   - Returns `{ "code", "conversation_id": (cid if already_member else null), "group_name", "description", "member_count", "manager_names", "already_member" }`. Hides `conversation_id` until redeemed and never exposes `max_uses`, `consumed_count`, or user emails.
4. **Concurrency-safe redemption (`POST /api/messaging/invites/{code}/redeem`, empty body):**
   - **Step 0 (no write tx):** Look up `(invite, group)` (`404` if missing, revoked, or `status != 'active'`). Paginate Engine `service` `members:read`:
     - If Engine `404` or `len(members) == 0` (orphaned empty group after sole manager left): clean up orphaned group (`status='deleted'`, calling Engine delete if empty) and raise `404`.
     - Reconcile expired `reserved` leases (`lease_expires_at <= now()`) against the fetched Engine member set in a short fenced tx (`reserved -> redeemed` if present in Engine, else release).
     - If `human:<caller.id>` is already in Engine `members`: if `(invite.id, caller.id)` is currently `reserved` (retry after crash right after Engine `204`), finalize `reserved -> redeemed` and return `200 { conversation_id, name, description, already_member: false }`; otherwise return `200 { ..., already_member: true }` without consuming a use.
   - **Step 1 (Tx 1 — atomic slot reservation):** Lock `messaging_groups FOR SHARE` (`status == 'active'`), lock `messaging_group_invites FOR UPDATE` (`revoked_at IS NULL`). Reject live in-flight `reserved` row for same user with `409 ConflictError`; reject `max_uses IS NOT NULL AND consumed_count + reserved_count >= max_uses` with `409 ConflictError`. Increment `reserved_count += 1` and upsert redemption row (`state='reserved'`, `lease_token=uuid4()`, `lease_expires_at=now() + 30s`). Commit.
   - **Step 2 (HTTP):** Call Engine `POST /v1/conversations/{cid}/members/add` (`service`, `scope="members:write"`) with `{"kind": "human", "sub": caller.id}` (**always omit `role`** so existing managers never hit `409 already_member`).
   - **Step 3 (Tx 2 — fenced by `lease_token`):**
     - Engine `204`: finalize `state='redeemed'`, `reserved_count -= 1`, `consumed_count += 1`, `redemption_count += 1` (even if invite was revoked while HTTP was in flight). Return `200 { conversation_id, name, description, already_member: false }`.
     - Concrete Engine `404`/`503`: release reservation (`reserved_count -= 1`, delete row if `redemption_count == 0` else restore `'redeemed'`); raise `404` or `503`.
     - Ambiguous transport timeout: leave 30s lease intact and raise `503` so Step 0 reconciles against Engine on retry or expiry.

## 4. Core-routed group deletion and manager roles (`CAMS`)

1. **Deletion (`DELETE /api/messaging/groups/{conversation_id}`, empty body → `204`):**
   - Look up `messaging_groups WHERE conversation_id = :cid`; missing or `status == 'deleted'` → `404`.
   - Paginate Engine `service` `members:read`:
     - Engine `200`: caller absent → `404`; caller `role != "manager"` → `403 AuthorizationError`.
     - Engine `404`: if `row.status == 'deleting'`, finalize `deleted` (delete invites) and return `204` if `deleting_by_user_id == caller.id` else `404`; if `active`, finalize `deleted` and return `404`.
   - **Tx 1:** Lock `messaging_groups FOR UPDATE`; set `status = 'deleting'`, `deleting_by_user_id = caller.id`, revoke all active invites. Commit.
   - **HTTP:** Call Engine `POST /v1/conversations/{cid}/delete` (`service`, `scope="conversations:delete"`, zero-byte body). On `503`/timeout, leave `status='deleting'` and raise `503` (room remains readable in `groups/resolve` and `GET /groups/{cid}` and retryable by any manager).
   - **Tx 2 (on Engine `204` or `404`):** Mark `status = 'deleted'`, `deleted_at = statement_timestamp()`, delete invite rows, commit, return `204`. (Tombstone row in `messaging_groups` stays so `(creator_user_id, client_key)` remains retired.)
   - **Documented residual TOCTOU:** Because human JWTs never receive `conversations:delete` and Engine `service` deletion skips per-member role checks, a manager demoted in the millisecond between `members:read` and `delete` could finish an in-flight delete; same residual class applies to `members/role`.
2. **Manager roles (`POST /api/messaging/groups/{conversation_id}/members/role` → `204`):**
   - Body `{ "user_id": "<uuid>", "role": "member" | "manager" }` (keeping `user_id` out of URL logs).
   - Verifies `status == 'active'`, caller is `manager` (`404` non-member, `403` non-manager), target is a current member (`404` if not) and active when promoting to `manager`; calls Engine `POST /v1/conversations/{cid}/members/role` (`service`, `scope="members:write"`); maps Engine `409 last_manager` → `409 ConflictError`.

## 5. Principal directory (`CAMS`)

- **`POST /api/messaging/principals/resolve`** (`{ "ids": list[str] }`, 0..100 items, deduplicated) and **`GET /api/messaging/principals/search`** (`q`: 1..64 trimmed chars, `limit`: 1..50 default 20, `exclude_self=true`).
- Both require `get_current_user` and return `{ "principals": [{ "id", "display_name", "avatar_url": null, "kind": "human", "org": str | null }] }` across active users (`u.is_active = TRUE`).
- `org` uses a single `LEFT JOIN LATERAL` query requiring **both** `organization_roles.is_active = TRUE` and `organizations.is_active = TRUE`, ordered deterministically by `PRESIDENT > VICE_PRESIDENT > MEMBER`, then `organizations.id ASC`.
- `search` matches **only `users.name`** (never `email`, `phone`, or `student_id`), escaping `\`, `%`, `_` with `ESCAPE '\'`, ranking prefix matches ahead of substring matches.

## 6. H5 integration, session isolation and Core-outage continuity (`cams-h5`)

1. **SDK pin and runtime guardrails:**
   - Pin `"@campusly/messaging-sdk": "git+https://github.com/chandra-deb/campusly-messaging-engine.git#3251f9a98704974ab5641ca5c711c3425245246b"` (the slim `.gitattributes` `export-ignore` baseline on `main`, ~106 KB GitHub tarball, zero engine/SDK source delta above `f7.2a-verified` `e73070db5b89b5e2b5c110452c9878db74bf656c`) and install via `npm ci --ignore-scripts`.
   - Import **only** root `"@campusly/messaging-sdk"` (never `"/web"`). Implement `createUniHttpTransport` (`dataType: "text"`, `responseType: "text"`, omit `data` when `body === null`, `firstIpv4: true`), `createUniWebSocketTransport` (`complete: () => {}`, no `protocols`, at-most-once `1006` synthesis), and `createUniCursorStore` (`'' -> null`) in `src/app/core/messaging/uni-adapters.ts`. Keep `cross-platform-guardrails.test.mjs` and CJS unit tests passing without new allowlist exemptions.
2. **Env toggle:** `chat.config.ts` evaluates exact literal `(import.meta.env.VITE_CHAT_DATA_SOURCE as string | undefined) === 'api' ? 'api' : 'mock'` (preserving `social-harness.mjs` transpilation and mock-default tests). Static `VITE_MESSAGING_HTTP_URL` / `VITE_MESSAGING_WS_URL` env overrides fall back to values returned by `POST /api/messaging/token`.
3. **Account isolation and synchronous logout:**
   - Leaf module `src/app/core/services/session-lifecycle.service.ts` (`currentAuthEpoch`, `onAuthSessionChange`, `notifyAuthSessionChange`) decouples `auth.store.ts` from `modules/chat/` (zero circular imports).
   - `auth.store.ts` captures `prevUserId = user.value?.id ?? getStoredUserId()`, updates tokens, and invokes `notifyAuthSessionChange({ type: 'login' | 'logout', prevUserId, nextUserId })`.
   - `ActiveUserChatContext` binds `{ userId, authEpoch, session, roomSyncers, readSeqSyncers, groupMetaCache, principalCache }`. The `tokenProvider` captures `(userId, authEpoch)` and throws immediately if `currentAuthEpoch() !== authEpoch` or `!getAccessToken()`. On a Core `401` while still in the exact same `(userId, authEpoch)`, it performs a single fenced `refreshAccessToken()` (invoking `logout()` only on an explicit `401`/`403` session rejection within the same `(userId, authEpoch)` fence, never on transient network/5xx errors), re-verifies `currentAuthEpoch() === authEpoch` and `getStoredUserId() === userId`, and retries `POST /api/messaging/token` (`retryOnUnauthorized: false`) once — keeping long-lived sessions alive past Core's 15-minute access token TTL while preventing post-logout `ReadSeqSyncer` flushes from minting a token for a newly logged-in user. `TokenManager` sets `expectedSub: userId`, `expectedApp`, `expectedIssuer`; `MessagingSession` sets `cursorScope: userId`.
   - On `logout`, `auth.bootstrap.ts` registers a boot-time `onAuthSessionChange` listener that synchronously sweeps `uni.getStorageInfoSync().keys` for `msg:v1:${prevUserId}:*` and `cams.chat.cache.v1:${prevUserId}` even if the chat repository was never instantiated in the current runtime, and `ApiChatRepository` likewise synchronously detaches `ctx`, fires `void old.dispose({ forgetCursors: true })`, and sweeps those prefixes on logout.
4. **Core-outage degraded continuity:**
   - `sendMessage`, `redactMessage`, `markRead`, `getHistory`, `RoomSyncer` WS, and `listConversations` call the **Messaging Engine directly** via `MessagingSession` (zero per-message Core token fetches).
   - Group metadata (`groups/resolve`) and user profiles (`principals/resolve`) are cached in memory and mirrored to `uni.setStorageSync('cams.chat.cache.v1:' + userId, ...)`. Core enrichment failures degrade cleanly to cached names or `"Group"` / `"Member"` without blocking messaging. Deactivated senders omitted from a `200` resolve are negative-cached for 5 minutes and rendered as `"Former member"`.
5. **Selective UI swap:**
   - Wire `inbox.vue` (Engine inbox + cached metadata + "New message" DM search sheet), `room.vue` (live `RoomSyncer` + `ReadSeqSyncer` + reply/mentions + 30s sender Recall + tombstone rendering + older history), `group-info.vue` (Engine members + Core metadata + manager-only invite copy/create/revoke + `addLeader`/`removeLeader` + `leaveGroup` + Core-routed `deleteGroup`), `create-group.vue` (Core group create with `client_key`; activity linking gated behind `isMock` with `TODO`), and `join.vue` (Core invite preview + redeem). Leave AI assistant, leader panel, voice input, and activity auto-group toggle on dummy data with explicit `TODO` markers.

## 7. Local multi-Compose topology and E2E scope (`campusly-messaging`)

- Root `compose.yaml` (`demo`/`local-dev`, ports `18094–18097`) and `deployments/production/` remain **100% untouched** so `make check` (`verify_production.py` 95/95) and `make verify` stay invariant.
- Add `deployments/local-cams/compose.yaml` + `scripts/local_cams_up.sh` / `scripts/local_cams_down.sh` using isolated project `campusly-messaging-cams-local`, ports `28094–28097`, `APP_ID=campusly`, `TOKEN_ISSUER=campusly-core-local`, parameterized Redis ACL `&messaging:v1:app:$$APP_ID:conv:*`, read-only `.local/cams-local/public.json`, and exact `CORS_ALLOWED_ORIGINS` / `WS_ALLOWED_ORIGINS` for H5 Vite (`http://127.0.0.1:5173,http://localhost:5173`, pinned via `--host 127.0.0.1 --port 5173 --strictPort`).
- Local E2E runs against real CAMS + real Messaging Compose + real H5 Web in headless Chromium (`google-chrome`), verifying exact-origin CORS, WS `/v1/ws` upgrade, `User.id` UUID4 subject mapping, DM/group/invite/`max_uses` race, live sync/recall/read-seq, `conversations:delete` withheld from human JWTs + Core-routed deletion, multi-account logout isolation, and active messaging continuity while CAMS is stopped. Android `app-plus` device execution is explicitly deferred per owner direction while static guardrails remain green.
