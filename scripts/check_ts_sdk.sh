#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT_DIR"

# 1. Node version check (minimum Node 22).
NODE_MAJOR=$(node -p 'process.versions.node.split(".")[0]')
if ! [[ "$NODE_MAJOR" =~ ^[0-9]+$ ]] || [ "$NODE_MAJOR" -lt 22 ]; then
  echo "check_ts_sdk.sh: Node >= 22 is required (found $(node --version))" >&2
  exit 1
fi

# 2. Packaging lint: root package.json, toolchain lockfile, no stray node_modules.
node --input-type=module <<'NODE'
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";

const root = process.cwd();
const pkg = JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8"));
const allowedKeys = new Set([
  "name",
  "version",
  "private",
  "description",
  "sideEffects",
  "main",
  "module",
  "types",
  "exports",
  "files",
]);
for (const key of Object.keys(pkg)) {
  assert.equal(allowedKeys.has(key), true, `unexpected root package.json key: ${key}`);
}
assert.equal(pkg.name, "@campusly/messaging-sdk");
assert.equal(pkg.version, "0.1.0");
assert.equal(pkg.private, true);
assert.equal(pkg.sideEffects, false);
for (const forbidden of ["type", "scripts", "dependencies", "devDependencies"]) {
  assert.equal(Object.prototype.hasOwnProperty.call(pkg, forbidden), false, `root package.json must not contain ${forbidden}`);
}
assert.deepEqual(pkg.files, ["sdk/ts/dist/", "sdk/ts/README.md"]);
assert.equal(pkg.main, "./sdk/ts/dist/cjs/index.js");
assert.equal(pkg.module, "./sdk/ts/dist/esm/index.js");
assert.equal(pkg.types, "./sdk/ts/dist/esm/index.d.ts");
assert.equal(pkg.exports["."].import.types, "./sdk/ts/dist/esm/index.d.ts");
assert.equal(pkg.exports["."].import.default, "./sdk/ts/dist/esm/index.js");
assert.equal(pkg.exports["."].require.types, "./sdk/ts/dist/cjs/index.d.ts");
assert.equal(pkg.exports["."].require.default, "./sdk/ts/dist/cjs/index.js");
assert.equal(pkg.exports["./web"].import.types, "./sdk/ts/dist/esm/web.d.ts");
assert.equal(pkg.exports["./web"].import.default, "./sdk/ts/dist/esm/web.js");
assert.equal(pkg.exports["./web"].require.types, "./sdk/ts/dist/cjs/web.d.ts");
assert.equal(pkg.exports["./web"].require.default, "./sdk/ts/dist/cjs/web.js");
assert.equal(pkg.exports["./package.json"], "./package.json");

const toolsPkg = JSON.parse(fs.readFileSync(path.join(root, "sdk/ts/tools/package.json"), "utf8"));
assert.deepEqual(toolsPkg.dependencies, { typescript: "5.9.3" });
assert.equal(Object.prototype.hasOwnProperty.call(toolsPkg, "devDependencies"), false);
const lock = JSON.parse(fs.readFileSync(path.join(root, "sdk/ts/tools/package-lock.json"), "utf8"));
assert.equal(lock.lockfileVersion, 3);
assert.equal(lock.packages[""].dependencies.typescript, "5.9.3");
const packageKeys = Object.keys(lock.packages).filter((key) => key !== "");
assert.deepEqual(packageKeys, ["node_modules/typescript"]);
const tsEntry = lock.packages["node_modules/typescript"];
assert.equal(tsEntry.version, "5.9.3");
assert.equal(
  tsEntry.resolved,
  "https://registry.npmjs.org/typescript/-/typescript-5.9.3.tgz",
);
assert.equal(typeof tsEntry.integrity, "string");
assert.equal(Array.isArray(tsEntry.dependencies), false);
assert.equal(tsEntry.dependencies, undefined);

function assertNoNodeModules(directory, label) {
  assert.equal(fs.existsSync(directory), false, `${label} must not exist`);
}
assertNoNodeModules(path.join(root, "node_modules"), "repo root node_modules");
assertNoNodeModules(path.join(root, "sdk/ts/node_modules"), "sdk/ts/node_modules");
assertNoNodeModules(path.join(root, "sdk/ts/tools/node_modules"), "sdk/ts/tools/node_modules");
function walkForNodeModules(dir) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.isDirectory()) {
      assert.notEqual(entry.name, "node_modules", `unexpected node_modules under ${dir}`);
      walkForNodeModules(path.join(dir, entry.name));
    }
  }
}
walkForNodeModules(path.join(root, "sdk/ts"));
NODE

# 3. Non-mutating compile and freshness diff against committed dist/.
rm -rf .local/ts-dist-check
bash scripts/build_ts_sdk.sh --out-dir .local/ts-dist-check
diff -ru .local/ts-dist-check sdk/ts/dist

# 4. Banned runtime token scan over dist/{esm,cjs} (excluding web.js/web.d.ts)
#    plus SCHEMA_VERSION parity with api/openapi.yaml.
node --input-type=module <<'NODE'
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { createRequire } from "node:module";

const root = process.cwd();
const bannedWords = [
  "window",
  "document",
  "navigator",
  "localStorage",
  "sessionStorage",
  "URLSearchParams",
  "TextEncoder",
  "TextDecoder",
  "atob",
  "btoa",
  "replaceAll",
  "AbortController",
  "structuredClone",
  "globalThis",
  "Buffer",
  "process",
];

function stripCommentsAndStrings(source) {
  let out = "";
  let i = 0;
  const n = source.length;
  const templateExprDepths = [];
  let mode = "code";
  let regexAllowed = true;
  const regexPrefixKeywords = new Set([
    "return",
    "case",
    "throw",
    "else",
    "do",
    "typeof",
    "void",
    "delete",
    "in",
    "instanceof",
    "new",
    "yield",
    "await",
    "of",
  ]);
  const isWordStart = (ch) => /[A-Za-z_$]/.test(ch);
  const isWordPart = (ch) => /[A-Za-z0-9_$]/.test(ch);
  while (i < n) {
    const ch = source.charAt(i);
    const next = i + 1 < n ? source.charAt(i + 1) : "";
    if (mode === "template") {
      if (ch === "\\") {
        out += " ";
        i += 1;
        if (i < n) {
          out += source.charAt(i) === "\n" ? "\n" : " ";
          i += 1;
        }
        continue;
      }
      if (ch === "`") {
        out += " ";
        i += 1;
        mode = "code";
        regexAllowed = false;
        continue;
      }
      if (ch === "$" && next === "{") {
        out += "  ";
        i += 2;
        templateExprDepths.push(1);
        mode = "code";
        regexAllowed = true;
        continue;
      }
      out += ch === "\n" ? "\n" : " ";
      i += 1;
      continue;
    }
    // code mode
    if (ch === "/" && next === "/") {
      out += "  ";
      i += 2;
      while (i < n && source.charAt(i) !== "\n") {
        out += " ";
        i += 1;
      }
      continue;
    }
    if (ch === "/" && next === "*") {
      out += "  ";
      i += 2;
      while (i < n && !(source.charAt(i) === "*" && source.charAt(i + 1) === "/")) {
        out += source.charAt(i) === "\n" ? "\n" : " ";
        i += 1;
      }
      if (i < n) {
        out += "  ";
        i += 2;
      }
      continue;
    }
    if (ch === "/" && regexAllowed) {
      let j = i + 1;
      let inClass = false;
      let closed = false;
      let regexOut = " ";
      while (j < n) {
        const c = source.charAt(j);
        if (c === "\n" || c === "\r") {
          break;
        }
        if (c === "\\") {
          regexOut += " ";
          j += 1;
          if (j < n) {
            regexOut += " ";
            j += 1;
          }
          continue;
        }
        if (c === "[") {
          inClass = true;
        } else if (c === "]") {
          inClass = false;
        } else if (c === "/" && !inClass) {
          regexOut += " ";
          j += 1;
          closed = true;
          break;
        }
        regexOut += " ";
        j += 1;
      }
      if (closed) {
        while (j < n && /[A-Za-z]/.test(source.charAt(j))) {
          regexOut += " ";
          j += 1;
        }
        out += regexOut;
        i = j;
        regexAllowed = false;
        continue;
      }
    }
    if (ch === "'" || ch === '"') {
      const quote = ch;
      out += " ";
      i += 1;
      while (i < n) {
        const c = source.charAt(i);
        if (c === "\\") {
          out += " ";
          i += 1;
          if (i < n) {
            out += " ";
            i += 1;
          }
          continue;
        }
        if (c === quote) {
          out += " ";
          i += 1;
          break;
        }
        out += c === "\n" ? "\n" : " ";
        i += 1;
      }
      regexAllowed = false;
      continue;
    }
    if (ch === "`") {
      out += " ";
      i += 1;
      mode = "template";
      regexAllowed = false;
      continue;
    }
    if (isWordStart(ch)) {
      let j = i + 1;
      while (j < n && isWordPart(source.charAt(j))) {
        j += 1;
      }
      const word = source.substring(i, j);
      out += word;
      regexAllowed = regexPrefixKeywords.has(word);
      i = j;
      continue;
    }
    if (ch >= "0" && ch <= "9") {
      let j = i + 1;
      while (j < n && /[A-Za-z0-9_.]/.test(source.charAt(j))) {
        j += 1;
      }
      out += source.substring(i, j);
      regexAllowed = false;
      i = j;
      continue;
    }
    if (ch === " " || ch === "\t" || ch === "\n" || ch === "\r") {
      out += ch;
      i += 1;
      continue;
    }
    if (templateExprDepths.length > 0) {
      if (ch === "{") {
        templateExprDepths[templateExprDepths.length - 1] += 1;
      } else if (ch === "}") {
        templateExprDepths[templateExprDepths.length - 1] -= 1;
        if (templateExprDepths[templateExprDepths.length - 1] === 0) {
          templateExprDepths.pop();
          out += " ";
          i += 1;
          mode = "template";
          regexAllowed = false;
          continue;
        }
      }
    }
    if (ch === ")" || ch === "]" || ch === ".") {
      out += ch;
      i += 1;
      regexAllowed = false;
      continue;
    }
    if (ch === "}") {
      out += ch;
      i += 1;
      regexAllowed = true;
      continue;
    }
    out += ch;
    i += 1;
    regexAllowed = true;
  }
  return out;
}

{
  const regexProbe = 'const re = /["\'`]\\/\\/[/*]/g;\nconst windowValue = 1;\n';
  const strippedRegex = stripCommentsAndStrings(regexProbe);
  assert.equal(
    strippedRegex.includes("windowValue"),
    true,
    "scanner regex self-test: code after regex literal must survive",
  );
  const bannedRegexProbe = "const re = /window/g;\nconst x = 1;\n";
  const strippedBannedRegex = stripCommentsAndStrings(bannedRegexProbe);
  assert.equal(
    strippedBannedRegex.includes("window"),
    false,
    "scanner regex self-test: regex literal content must be stripped",
  );
  const divisionProbe = "const x = a / b; const window = 1; const y = c / d;\n";
  const strippedDivision = stripCommentsAndStrings(divisionProbe);
  assert.equal(
    /\bwindow\b/.test(strippedDivision),
    true,
    "scanner division self-test: code after division must survive",
  );
}

function walkFiles(dir) {
  const out = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      out.push(...walkFiles(full));
    } else {
      out.push(full);
    }
  }
  return out;
}

const files = [];
for (const family of ["esm", "cjs"]) {
  const dir = path.join(root, "sdk/ts/dist", family);
  for (const file of walkFiles(dir)) {
    const base = path.basename(file);
    if (base === "web.js" || base === "web.d.ts") {
      continue;
    }
    files.push(file);
  }
}
assert.ok(files.length > 0, "no dist files found to scan");
const violations = [];
for (const file of files) {
  const raw = fs.readFileSync(file, "utf8");
  const code = stripCommentsAndStrings(raw);
  const lineStarts = [0];
  for (let i = 0; i < code.length; i += 1) {
    if (code.charCodeAt(i) === 10) {
      lineStarts.push(i + 1);
    }
  }
  const report = (index, message) => {
    let line = 0;
    for (let l = 0; l < lineStarts.length; l += 1) {
      if (lineStarts[l] <= index) {
        line = l;
      } else {
        break;
      }
    }
    const column = index - lineStarts[line] + 1;
    violations.push(`${path.relative(root, file)}:${line + 1}:${column} ${message}`);
  };
  const wordRe = /[$A-Za-z_][A-Za-z0-9_$]*/g;
  let match;
  while ((match = wordRe.exec(code)) !== null) {
    if (bannedWords.includes(match[0])) {
      report(match.index, `banned token ${match[0]}`);
    }
  }
  const newUrlRe = /\bnew\s+URL\b/g;
  while ((match = newUrlRe.exec(code)) !== null) {
    report(match.index, "banned token new URL");
  }
  for (const token of ["?.", "??"]) {
    let index = code.indexOf(token);
    while (index >= 0) {
      report(index, `banned token ${token}`);
      index = code.indexOf(token, index + token.length);
    }
  }
}
if (violations.length > 0) {
  throw new Error(`banned runtime tokens found in dist:\n${violations.join("\n")}`);
}

const openapi = fs.readFileSync(path.join(root, "api/openapi.yaml"), "utf8");
const versionMatch = /MinSupportedVersion\s*=\s*MaxSupportedVersion\s*=\s*(\d+)/.exec(openapi);
assert.ok(versionMatch, "could not find MinSupportedVersion = MaxSupportedVersion in api/openapi.yaml");
const schemaVersion = Number(versionMatch[1]);
assert.equal(schemaVersion, 6, "api/openapi.yaml schema version");
const esm = await import(pathToFileURL(path.join(root, "sdk/ts/dist/esm/index.js")).href);
assert.equal(esm.SCHEMA_VERSION, schemaVersion, "ESM SCHEMA_VERSION matches OpenAPI");
const require = createRequire(import.meta.url);
const cjs = require(path.join(root, "sdk/ts/dist/cjs/index.js"));
assert.equal(cjs.SCHEMA_VERSION, schemaVersion, "CJS SCHEMA_VERSION matches OpenAPI");
NODE

# 5. Android app-plus V8 sandbox purity test.
node --test sdk/ts/test/sandbox.test.mjs

# 6. Unit + shared fixture tests against both ESM and CJS builds.
TEST_FILES=(
  sdk/ts/test/primitives.test.mjs
  sdk/ts/test/token_manager.test.mjs
  sdk/ts/test/client.test.mjs
  sdk/ts/test/room_syncer.test.mjs
  sdk/ts/test/web_adapters.test.mjs
  sdk/ts/test/fixtures.test.mjs
)
for kind in esm cjs; do
  echo "=== node --test TypeScript SDK ($kind) ==="
  CAMPUSLY_TS_SDK_KIND="$kind" node --test "${TEST_FILES[@]}"
done

# 7. npm pack consumer smoke test (pack contents, runtime ESM/CJS, TS bundler + node16).
SMOKE_DIR=".local/ts-pack-smoke"
rm -rf "$SMOKE_DIR"
mkdir -p "$SMOKE_DIR/consumer/node_modules/@campusly/messaging-sdk"
PACK_JSON="$SMOKE_DIR/pack.json"
# Pack directly from the real repository root (no staged copy). npm always
# injects the repository-root README.md into packs; the root package.json
# files allowlist itself is linted in step 2.
(cd "$ROOT_DIR" && npm pack --pack-destination "$ROOT_DIR/$SMOKE_DIR" --json > "$ROOT_DIR/$PACK_JSON")
TARBALL=$(node -e 'const fs=require("node:fs"); const data=JSON.parse(fs.readFileSync(process.argv[1],"utf8")); process.stdout.write(data[0].filename);' "$PACK_JSON")
TARBALL_PATH="$SMOKE_DIR/$TARBALL"
if [ ! -f "$TARBALL_PATH" ]; then
  echo "check_ts_sdk.sh: packed tarball missing: $TARBALL_PATH" >&2
  exit 1
fi
PACK_JSON="$PACK_JSON" TARBALL_PATH="$TARBALL_PATH" node --input-type=module <<'NODE'
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
const tarball = process.env.TARBALL_PATH;
const output = execFileSync("tar", ["-tzf", tarball], { encoding: "utf8" });
const entries = output.split("\n").filter((line) => line.length > 0).map((line) => line.replace(/^\.\//, ""));
const allowedExact = new Set([
  "package/package.json",
  "package/README.md",
  "package/sdk/ts/README.md",
]);
for (const entry of entries) {
  const isAllowed =
    allowedExact.has(entry) ||
    (entry.startsWith("package/sdk/ts/dist/") && !entry.includes("../"));
  assert.equal(isAllowed, true, `unexpected tarball entry: ${entry}`);
}
for (const required of [
  "package/package.json",
  "package/README.md",
  "package/sdk/ts/README.md",
  "package/sdk/ts/dist/esm/package.json",
  "package/sdk/ts/dist/esm/index.js",
  "package/sdk/ts/dist/esm/index.d.ts",
  "package/sdk/ts/dist/esm/web.js",
  "package/sdk/ts/dist/esm/web.d.ts",
  "package/sdk/ts/dist/cjs/package.json",
  "package/sdk/ts/dist/cjs/index.js",
  "package/sdk/ts/dist/cjs/index.d.ts",
  "package/sdk/ts/dist/cjs/web.js",
  "package/sdk/ts/dist/cjs/web.d.ts",
]) {
  assert.equal(entries.includes(required), true, `tarball missing required entry: ${required}`);
}
for (const entry of entries) {
  assert.equal(entry.includes("/src/"), false, `tarball must not include src: ${entry}`);
  assert.equal(entry.includes("/test/"), false, `tarball must not include tests: ${entry}`);
  assert.equal(entry.endsWith("/live_verify.mjs"), false, "tarball must not include live_verify");
}
NODE

tar -xzf "$TARBALL_PATH" --strip-components=1 -C "$SMOKE_DIR/consumer/node_modules/@campusly/messaging-sdk"

cat > "$SMOKE_DIR/consumer/package.json" <<'EOF'
{
  "name": "sdk-consumer-smoke",
  "private": true
}
EOF

cat > "$SMOKE_DIR/consumer/esm-check.mjs" <<'EOF'
import assert from "node:assert/strict";
import {
  SCHEMA_VERSION,
  MessagingClient,
  MessagingSession,
  TokenManager,
  MemoryCursorStore,
  WebStorageCursorStore,
  RoomSyncer,
  ReadSeqSyncer,
  validateMetadata,
  validateMetadataRawJson,
  canonicalizeMetadata,
  parseRfc3339Micros,
  utf8ByteLength,
  decodeUntrustedJwtClaims,
  classifyWsClose,
  newClientKey,
  createCancelSource,
  defaultClock,
  isMessagingError,
  isProtocolError,
  isValidationError,
  MessagingError,
} from "@campusly/messaging-sdk";
import {
  createFetchHttpTransport,
  createBrowserWebSocketTransport,
  fromAbortSignal,
  createCryptoClientKey,
} from "@campusly/messaging-sdk/web";
import pkg from "@campusly/messaging-sdk/package.json" with { type: "json" };

assert.equal(SCHEMA_VERSION, 6);
assert.equal(pkg.name, "@campusly/messaging-sdk");
assert.equal(pkg.version, "0.1.0");
for (const fn of [
  MessagingClient,
  MessagingSession,
  TokenManager,
  MemoryCursorStore,
  WebStorageCursorStore,
  RoomSyncer,
  ReadSeqSyncer,
  createFetchHttpTransport,
  createBrowserWebSocketTransport,
  fromAbortSignal,
  createCryptoClientKey,
  newClientKey,
  createCancelSource,
  validateMetadata,
  validateMetadataRawJson,
  canonicalizeMetadata,
  parseRfc3339Micros,
  utf8ByteLength,
  decodeUntrustedJwtClaims,
  classifyWsClose,
  isMessagingError,
  isProtocolError,
  isValidationError,
  MessagingError,
]) {
  assert.equal(typeof fn, "function");
}
assert.equal(typeof defaultClock.monotonicMs(), "number");
assert.equal(validateMetadata({ b: 1, a: "x" }).ok, true);
assert.equal(parseRfc3339Micros("2026-12-04T12:00:00.000000Z").epochMs, 1796385600000);
assert.equal(utf8ByteLength("😀"), 4);
assert.match(createCryptoClientKey("smoke"), /^[A-Za-z0-9._-]{1,128}$/);
console.log("esm consumer smoke ok");
EOF

cat > "$SMOKE_DIR/consumer/cjs-check.cjs" <<'EOF'
"use strict";
const assert = require("node:assert/strict");
const sdk = require("@campusly/messaging-sdk");
const web = require("@campusly/messaging-sdk/web");
const pkg = require("@campusly/messaging-sdk/package.json");

assert.equal(sdk.SCHEMA_VERSION, 6);
assert.equal(pkg.name, "@campusly/messaging-sdk");
for (const name of [
  "MessagingClient",
  "MessagingSession",
  "TokenManager",
  "MemoryCursorStore",
  "RoomSyncer",
  "ReadSeqSyncer",
  "validateMetadata",
  "parseRfc3339Micros",
  "isMessagingError",
  "isProtocolError",
  "isValidationError",
]) {
  assert.equal(typeof sdk[name], "function", name);
}
for (const name of [
  "createFetchHttpTransport",
  "createBrowserWebSocketTransport",
  "fromAbortSignal",
  "createCryptoClientKey",
]) {
  assert.equal(typeof web[name], "function", name);
}
assert.equal(sdk.validateMetadata({ a: 1 }).ok, true);
assert.equal(sdk.isMessagingError(new sdk.MessagingError(404, "unavailable")), true);
assert.equal(typeof web.createCryptoClientKey(), "string");
console.log("cjs consumer smoke ok");
EOF

node "$SMOKE_DIR/consumer/esm-check.mjs"
node "$SMOKE_DIR/consumer/cjs-check.cjs"

cat > "$SMOKE_DIR/consumer/types-bundler.ts" <<'EOF'
import {
  SCHEMA_VERSION,
  MessagingClient,
  MessagingSession,
  TokenManager,
  MemoryCursorStore,
  WebStorageCursorStore,
  RoomSyncer,
  ReadSeqSyncer,
  validateMetadata,
  parseRfc3339Micros,
  decodeUntrustedJwtClaims,
  classifyWsClose,
  newClientKey,
  createCancelSource,
  isMessagingError,
  type Message,
  type ConversationInput,
  type HistoryParams,
  type HintV1,
  type HttpTransport,
  type RequestOptions,
  type SessionRoomSyncerOptions,
  type SessionReadSeqSyncerOptions,
} from "@campusly/messaging-sdk";
import {
  createFetchHttpTransport,
  createBrowserWebSocketTransport,
  fromAbortSignal,
  createCryptoClientKey,
  type AbortSignalLike,
} from "@campusly/messaging-sdk/web";

const version: 6 = SCHEMA_VERSION;
void version;

const meta = validateMetadata({ a: 1 });
if (meta.ok) {
  const bytes: number = meta.byteLength;
  void bytes;
}
const parsed = parseRfc3339Micros("2026-12-04T12:00:00.000000Z");
if (parsed !== null) {
  const epochUs: number | null = parsed.epochUs;
  void epochUs;
}
const hint: HintV1 = {
  schema_version: 1,
  event_id: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
  event_type: "message.created.v1",
  app: "app",
  conversation_id: "11111111-1111-4111-8111-111111111111",
  seq: 1,
  created_at: "2026-12-04T12:00:00.000000Z",
};
void hint;
const classification: ReturnType<typeof classifyWsClose> = classifyWsClose(4401, true);
void classification;
const sign: AbortSignalLike = { aborted: false };
void fromAbortSignal(sign);
const key: string = createCryptoClientKey("k");
void key;
void newClientKey;
void createCancelSource;
void decodeUntrustedJwtClaims;
void isMessagingError;

function useClient(options: {
  baseUrl: string;
  http: HttpTransport;
  tokens: () => string;
}) {
  const client = new MessagingClient(options);
  const input: ConversationInput = {
    kind: "group",
    visibility: "public",
    admission: "open",
    members: [{ kind: "human", sub: "alice", role: "manager" }],
  };
  const provision = client.provisionConversation(input);
  const sent: Promise<Message> = client.sendMessage("conversation", {
    client_key: "key",
    text: "hello",
  });
  const historyParams: HistoryParams = { limit: 50, after: 0 };
  const history = client.getHistory("conversation", historyParams);
  const reqOpts: RequestOptions = {};
  const inbox = client.listConversations({ limit: 50 }, reqOpts);
  return { provision, sent, history, inbox };
}

function useAdapters() {
  const http = createFetchHttpTransport({
    defaultHeaders: { Origin: "https://app.example" },
    timeoutMs: 15000,
  });
  const ws = createBrowserWebSocketTransport();
  return { http, ws };
}

function useSyncers(
  options: { baseUrl: string; http: HttpTransport; tokens: () => string },
) {
  const client = new MessagingClient(options);
  const { http, ws } = useAdapters();
  const tokens = new TokenManager({ provider: () => "token" });
  const session = new MessagingSession({
    tokens,
    client,
    ws,
    wsUrl: "wss://messaging.example/v1/ws",
    cursorStore: new MemoryCursorStore(),
    tokenOptions: { expectedSub: "alice" },
  });
  const storage = {
    getItem: (_key: string): string | null => null,
    setItem: (_key: string, _value: string): void => undefined,
    removeItem: (_key: string): void => undefined,
  };
  const cursorStore = new WebStorageCursorStore(storage);
  const room = new RoomSyncer({
    client,
    ws,
    wsUrl: "wss://messaging.example/v1/ws",
    conversationId: "conversation",
    tokens,
    cursorStore,
    cursorScope: "alice",
    onMessage: async (message: Message) => {
      void message;
    },
    onError: (error, info) => {
      if (info.terminal) {
        void error;
      }
    },
  });
  const read = new ReadSeqSyncer({
    client,
    conversationId: "conversation",
    onAck: (state) => {
      void state.read_seq;
    },
  });
  return { session, room, read, http };
}

function useSessionFactories(
  options: { baseUrl: string; http: HttpTransport; tokens: () => string },
) {
  const client = new MessagingClient(options);
  const { ws } = useAdapters();
  const tokens = new TokenManager({ provider: () => "token" });
  const session = new MessagingSession({
    tokens,
    client,
    ws,
    wsUrl: "wss://messaging.example/v1/ws",
  });
  const id = "11111111-1111-4111-8111-111111111111";
  const roomOptions: SessionRoomSyncerOptions = { onMessage: () => {} };
  const readOptions: SessionReadSeqSyncerOptions = { onAck: () => {} };
  const room = session.createRoomSyncer(id, roomOptions);
  const read = session.createReadSeqSyncer(id, readOptions);
  const room2 = session.createRoomSyncer(id, { onMessage: () => {} });
  const read2 = session.createReadSeqSyncer(id, { onAck: () => {} });
  return { room, read, room2, read2 };
}

void useClient;
void useSyncers;
void useSessionFactories;
EOF

cat > "$SMOKE_DIR/consumer/types-node16-esm.mts" <<'EOF'
import {
  SCHEMA_VERSION,
  MessagingClient,
  MessagingSession,
  TokenManager,
  RoomSyncer,
  ReadSeqSyncer,
  type Message,
  type ConversationInput,
  type HttpTransport,
} from "@campusly/messaging-sdk";
import {
  createFetchHttpTransport,
  createBrowserWebSocketTransport,
  fromAbortSignal,
  createCryptoClientKey,
  type AbortSignalLike,
} from "@campusly/messaging-sdk/web";

const version: 6 = SCHEMA_VERSION;
void version;
const http: HttpTransport = createFetchHttpTransport({ timeoutMs: 1000 });
const ws = createBrowserWebSocketTransport();
const signal: AbortSignalLike = { aborted: false };
void fromAbortSignal(signal);
void createCryptoClientKey("mts");
const tokens = new TokenManager({ provider: () => "token" });
const client = new MessagingClient({ baseUrl: "https://example.test", http, tokens: () => "token" });
const input: ConversationInput = {
  kind: "direct",
  visibility: "private",
  admission: "managed",
  members: [
    { kind: "human", sub: "alice" },
    { kind: "human", sub: "bob" },
  ],
};
const provision = client.provisionConversation(input);
const message: Promise<Message> = client.sendMessage("c", { client_key: "k", text: "t" });
const session = new MessagingSession({
  tokens,
  client,
  ws,
  wsUrl: "wss://example.test/v1/ws",
});
const room = new RoomSyncer({
  client,
  ws,
  wsUrl: "wss://example.test/v1/ws",
  conversationId: "c",
  tokens,
  onMessage: (m: Message) => {
    void m.seq;
  },
});
const read = new ReadSeqSyncer({ client, conversationId: "c" });
const factoryId = "11111111-1111-4111-8111-111111111111";
const roomFactory = session.createRoomSyncer(factoryId, { onMessage: () => {} });
const readFactory = session.createReadSeqSyncer(factoryId, { onAck: () => {} });
void provision;
void message;
void session;
void room;
void read;
void roomFactory;
void readFactory;
EOF

cat > "$SMOKE_DIR/consumer/types-node16-cjs.cts" <<'EOF'
import {
  SCHEMA_VERSION,
  MessagingClient,
  TokenManager,
  MessagingSession,
  RoomSyncer,
  ReadSeqSyncer,
  type Message,
  type HistoryResponse,
} from "@campusly/messaging-sdk";
import {
  createFetchHttpTransport,
  createBrowserWebSocketTransport,
  createCryptoClientKey,
} from "@campusly/messaging-sdk/web";

const version: 6 = SCHEMA_VERSION;
void version;
const http = createFetchHttpTransport({ timeoutMs: 1000 });
const ws = createBrowserWebSocketTransport();
void createCryptoClientKey("cts");
const tokens = new TokenManager({ provider: () => "token" });
const client = new MessagingClient({ baseUrl: "https://example.test", http, tokens: () => "token" });
const history: Promise<HistoryResponse> = client.getHistory("c", { limit: 10 });
const message: Promise<Message> = client.sendMessage("c", { client_key: "k", text: "t" });
const room = new RoomSyncer({
  client,
  ws,
  wsUrl: "wss://example.test/v1/ws",
  conversationId: "c",
  tokens,
});
const read = new ReadSeqSyncer({ client, conversationId: "c" });
const session = new MessagingSession({
  tokens,
  client,
  ws,
  wsUrl: "wss://example.test/v1/ws",
});
const factoryId = "11111111-1111-4111-8111-111111111111";
const roomFactory = session.createRoomSyncer(factoryId, { onMessage: () => {} });
const readFactory = session.createReadSeqSyncer(factoryId, { onAck: () => {} });
void history;
void message;
void room;
void read;
void roomFactory;
void readFactory;
EOF

cat > "$SMOKE_DIR/consumer/tsconfig.bundler.json" <<'EOF'
{
  "compilerOptions": {
    "target": "ES2020",
    "module": "ESNext",
    "moduleResolution": "bundler",
    "lib": ["ES2020"],
    "types": [],
    "strict": true,
    "verbatimModuleSyntax": true,
    "noEmit": true,
    "skipLibCheck": false
  },
  "include": ["types-bundler.ts"]
}
EOF

cat > "$SMOKE_DIR/consumer/tsconfig.node16.json" <<'EOF'
{
  "compilerOptions": {
    "target": "ES2020",
    "module": "Node16",
    "moduleResolution": "Node16",
    "lib": ["ES2020"],
    "types": [],
    "strict": true,
    "noEmit": true,
    "skipLibCheck": false
  },
  "include": ["types-node16-esm.mts", "types-node16-cjs.cts"]
}
EOF

TSC_BIN="$ROOT_DIR/.local/ts-tools/node_modules/.bin/tsc"
"$TSC_BIN" -p "$SMOKE_DIR/consumer/tsconfig.bundler.json"
"$TSC_BIN" -p "$SMOKE_DIR/consumer/tsconfig.node16.json"

echo "check_ts_sdk.sh: all TypeScript SDK checks passed"
