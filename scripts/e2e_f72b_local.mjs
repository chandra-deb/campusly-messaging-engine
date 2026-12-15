#!/usr/bin/env node
/**
 * Full live local F7.2b E2E:
 *   real CAMS Docker Compose (isolated project cams-f72b-e2e)
 * + real campusly-messaging local-cams Compose (project campusly-messaging-cams-local)
 * + real cams-h5 Vite H5 Web
 * + real headless Google Chrome (CDP, mobile 390x844 @ DPR 2)
 *
 * Zero external dependencies: Node 24 built-in fetch/WebSocket/http/crypto + google-chrome.
 */
import { spawn, spawnSync } from 'node:child_process';
import {
    createHash,
    createPublicKey,
    randomBytes,
    randomUUID,
    verify as cryptoVerify,
} from 'node:crypto';
import {
    appendFileSync,
    chmodSync,
    existsSync,
    mkdirSync,
    mkdtempSync,
    readFileSync,
    rmSync,
    writeFileSync,
} from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join, relative, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------
const SCRIPT_DIR = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = resolve(SCRIPT_DIR, '..');
const CAMS_WORKTREE =
    process.env.CAMS_WORKTREE || '/home/chandra/.t3/worktrees/CAMS/f7.2b-messaging-adapter';
const H5_WORKTREE =
    process.env.CAMS_H5_WORKTREE ||
    '/home/chandra/.t3/worktrees/cams-h5/f7.2b-messaging-sdk-integration';
const SCREENSHOT_DIR =
    process.env.E2E_SCREENSHOT_DIR ||
    join(REPO_ROOT, '.local/e2e-f72b-screenshots');
const ALLOW_DIRTY =
    process.argv.includes('--allow-dirty') || process.env.E2E_ALLOW_DIRTY === '1';

const ENGINE_HTTP = 'http://127.0.0.1:28094';
const ENGINE_WS = 'ws://127.0.0.1:28096/v1/ws';
const CAMS_BASE = 'http://127.0.0.1:18000';
const H5_ORIGIN = 'http://127.0.0.1:5173';
const H5_URL = `${H5_ORIGIN}/#/modules/chat/pages/inbox`;
const KID = 'local-cams-k1';
const USER_PASSWORD = 'E2ePass123!';

const CAMS_PROJECT = 'cams-f72b-e2e';
const LOCAL_PROJECT = 'campusly-messaging-cams-local';
const GO_TOOLCHAIN_BIN =
    '/home/chandra/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin';

const FORBIDDEN_HUMAN_SCOPES = ['conversations:delete', 'provision', 'members:write'];

// ---------------------------------------------------------------------------
// Check reporting
// ---------------------------------------------------------------------------
const checks = [];

function section(title) {
    console.log(`\n${'='.repeat(78)}\n${title}\n${'='.repeat(78)}`);
}

function markPass(name, detail = '') {
    checks.push({ name, status: 'pass', detail });
    const extra = detail ? ` — ${detail}` : '';
    console.log(`  [PASS] ${name}${extra}`);
}

function markFail(name, err) {
    const message = err instanceof Error ? err.message : String(err);
    checks.push({ name, status: 'fail', error: message });
    console.error(`  [FAIL] ${name} — ${message}`);
}

async function runCheck(name, fn) {
    try {
        const detail = await fn();
        markPass(name, typeof detail === 'string' ? detail : '');
        return detail;
    } catch (err) {
        markFail(name, err);
        throw err;
    }
}

function assert(condition, message) {
    if (!condition) throw new Error(message);
}

function assertEqual(actual, expected, label) {
    if (actual !== expected) {
        throw new Error(`${label}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
    }
}

function logInfo(message) {
    console.log(`  · ${message}`);
}

// ---------------------------------------------------------------------------
// Process / filesystem helpers
// ---------------------------------------------------------------------------
const state = {
    hostTmp: mkdtempSync(join(existsSync('/tmp/opencode') ? '/tmp/opencode' : tmpdir(), 'f72b-e2e-')),
    camsLocalDir: '',
    camsOverridePath: '',
    camsEnvBackupPath: '',
    camsEnvExisted: false,
    camsEnvOriginalBytes: null,
    localEnvExisted: false,
    localImageExisted: false,
    localCamsEnvPath: join(REPO_ROOT, '.local/cams-local/dev.env'),
    localImagePath: join(REPO_ROOT, '.local/image/messaging'),
    localCamsStarted: false,
    camsStarted: false,
    viteProc: null,
    vitePid: 0,
    viteLogPath: join('', ''),
    chromeProc: null,
    cdp: null,
    browserContextIds: [],
    pageDrivers: [],
    screenshots: [],
    revisions: {},
    cleanupPromise: null,
    cleanupErrors: [],
    failure: null,
    phase: 'bootstrap',
};

function runSync(cmd, args, opts = {}) {
    const res = spawnSync(cmd, args, {
        cwd: opts.cwd || REPO_ROOT,
        env: { ...process.env, ...(opts.env || {}) },
        input: opts.input,
        encoding: 'utf8',
        maxBuffer: 64 * 1024 * 1024,
        timeout: opts.timeoutMs || 120000,
    });
    if (res.error) throw res.error;
    return { code: res.status, stdout: res.stdout || '', stderr: res.stderr || '' };
}

function runExpectOk(cmd, args, opts = {}) {
    const res = runSync(cmd, args, opts);
    if (res.code !== 0) {
        const tail = `${res.stdout}\n${res.stderr}`.trim().split('\n').slice(-30).join('\n');
        throw new Error(`${cmd} ${args.join(' ')} failed (${res.code}):\n${tail}`);
    }
    return res;
}

function runStreaming(cmd, args, opts = {}) {
    return new Promise((resolvePromise, rejectPromise) => {
        const child = spawn(cmd, args, {
            cwd: opts.cwd || REPO_ROOT,
            env: { ...process.env, ...(opts.env || {}) },
            detached: true,
            stdio: ['ignore', 'pipe', 'pipe'],
        });
        let out = '';
        const onData = (chunk) => {
            const text = chunk.toString('utf8');
            out += text;
            if (opts.logFile) appendFileSync(opts.logFile, text);
        };
        child.stdout.on('data', onData);
        child.stderr.on('data', onData);
        let timedOut = false;
        const timer = setTimeout(() => {
            timedOut = true;
            try {
                process.kill(-child.pid, 'SIGKILL');
            } catch {
                try {
                    child.kill('SIGKILL');
                } catch {
                    // ignore
                }
            }
        }, opts.timeoutMs || 180000);
        child.on('error', (err) => {
            clearTimeout(timer);
            rejectPromise(err);
        });
        child.on('close', (code) => {
            clearTimeout(timer);
            if (code === 0 && !timedOut) {
                resolvePromise(out);
            } else {
                const tail = out.trim().split('\n').slice(-40).join('\n');
                rejectPromise(
                    new Error(
                        `${cmd} ${args.join(' ')} ${timedOut ? 'timed out' : `exited ${code}`}:\n${tail}`,
                    ),
                );
            }
        });
    });
}

async function waitFor(fn, label, { timeoutMs = 20000, intervalMs = 120 } = {}) {
    const deadline = Date.now() + timeoutMs;
    let lastError = null;
    while (Date.now() < deadline) {
        try {
            const result = await fn();
            if (result) return result;
        } catch (err) {
            lastError = err;
        }
        await delay(intervalMs);
    }
    const suffix = lastError ? `: ${lastError.message}` : '';
    throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}${suffix}`);
}

async function waitForPortClosed(port, host = '127.0.0.1', timeoutMs = 8000) {
    await waitFor(
        () =>
            new Promise((resolvePromise) => {
                const socket = net.connect({ host, port });
                let settled = false;
                const done = (closed) => {
                    if (settled) return;
                    settled = true;
                    socket.destroy();
                    resolvePromise(closed);
                };
                socket.once('connect', () => done(false));
                socket.once('error', () => done(true));
                socket.setTimeout(500, () => done(true));
            }),
        `port ${port} closed`,
        { timeoutMs, intervalMs: 100 },
    );
}

async function waitForPortOpen(port, host = '127.0.0.1', timeoutMs = 8000) {
    await waitFor(
        () =>
            new Promise((resolvePromise) => {
                const socket = net.connect({ host, port });
                let settled = false;
                const done = (open) => {
                    if (settled) return;
                    settled = true;
                    socket.destroy();
                    resolvePromise(open);
                };
                socket.once('connect', () => done(true));
                socket.once('error', () => done(false));
                socket.setTimeout(500, () => done(false));
            }),
        `port ${port} open`,
        { timeoutMs, intervalMs: 100 },
    );
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------
async function httpJson(url, { method = 'GET', headers = {}, body, timeoutMs = 20000 } = {}) {
    const finalHeaders = { ...headers };
    const opts = { method, headers: finalHeaders, signal: AbortSignal.timeout(timeoutMs) };
    if (body !== undefined) {
        finalHeaders['Content-Type'] = finalHeaders['Content-Type'] || 'application/json';
        opts.body = JSON.stringify(body);
    }
    const res = await fetch(url, opts);
    const text = await res.text();
    let json = null;
    try {
        json = text ? JSON.parse(text) : null;
    } catch {
        json = null;
    }
    return {
        status: res.status,
        headers: res.headers,
        text,
        json,
    };
}

function rawHttp({ host = '127.0.0.1', port, method = 'GET', path = '/', headers = {}, body }) {
    return new Promise((resolvePromise, rejectPromise) => {
        const finalHeaders = { ...headers };
        if (body !== undefined && finalHeaders['Content-Length'] === undefined) {
            finalHeaders['Content-Length'] = Buffer.byteLength(body);
        }
        const req = http.request(
            { host, port, method, path, headers: finalHeaders },
            (res) => {
                const chunks = [];
                res.on('data', (c) => chunks.push(c));
                res.on('end', () =>
                    resolvePromise({
                        status: res.statusCode,
                        headers: res.headers,
                        text: Buffer.concat(chunks).toString('utf8'),
                    }),
                );
            },
        );
        req.on('error', rejectPromise);
        if (body !== undefined) req.write(body);
        req.end();
    });
}

// ---------------------------------------------------------------------------
// JWT helpers
// ---------------------------------------------------------------------------
function decodeJwt(token) {
    const parts = token.split('.');
    if (parts.length !== 3) throw new Error('JWT must have 3 segments');
    const header = JSON.parse(Buffer.from(parts[0], 'base64url').toString('utf8'));
    const payload = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf8'));
    return { header, payload, parts };
}

function verifyEd25519Jwt(token, publicKeyB64) {
    const { parts } = decodeJwt(token);
    const rawPub = Buffer.from(publicKeyB64, 'base64');
    if (rawPub.length !== 32) throw new Error('public key must decode to 32 bytes');
    const spki = Buffer.concat([Buffer.from('302a300506032b6570032100', 'hex'), rawPub]);
    const key = createPublicKey({ key: spki, format: 'der', type: 'spki' });
    const sig = Buffer.from(parts[2], 'base64url');
    return cryptoVerify(null, Buffer.from(`${parts[0]}.${parts[1]}`, 'ascii'), key, sig);
}

const UUID4_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

// ---------------------------------------------------------------------------
// Compose helpers
// ---------------------------------------------------------------------------
function camsBaseEnv() {
    return {
        PROJECT_NAME: CAMS_PROJECT,
        BACKEND_IMAGE: 'cams-f72b-e2e-backend:local',
        MESSAGING_SIGNING_KEY_HOST_PATH: `${state.camsLocalDir}/keys/signing.pem`,
        MESSAGING_COMPOSE_ENGINE_HTTP_URL: 'http://messaging-api:8090',
    };
}

function camsComposeArgs({ includeMessaging = true } = {}) {
    const args = ['compose', '-p', CAMS_PROJECT];
    args.push('-f', join(CAMS_WORKTREE, 'docker-compose.yml'));
    if (includeMessaging) {
        args.push('-f', join(CAMS_WORKTREE, 'docker-compose.messaging.yml'));
    }
    args.push('-f', state.camsOverridePath);
    return args;
}

function camsCompose(args, opts = {}) {
    const res = runSync('docker', [...camsComposeArgs({ includeMessaging: opts.includeMessaging !== false }), ...args], {
        cwd: CAMS_WORKTREE,
        env: camsBaseEnv(),
        timeoutMs: opts.timeoutMs || 180000,
        input: opts.input,
    });
    return res;
}

function camsComposeExpectOk(args, opts = {}) {
    const res = camsCompose(args, opts);
    if (res.code !== 0) {
        const tail = `${res.stdout}\n${res.stderr}`.trim().split('\n').slice(-30).join('\n');
        throw new Error(`cams compose ${args.join(' ')} failed (${res.code}):\n${tail}`);
    }
    return res;
}

/**
 * Docker Desktop occasionally returns a transient "invalid cluster node while
 * attaching to network" right after creating a fresh Compose network. Retry
 * bounded attempts on that specific transient only.
 */
async function camsComposeExpectOkWithRetry(args, opts = {}, attempts = 3) {
    let lastError = null;
    for (let attempt = 1; attempt <= attempts; attempt += 1) {
        try {
            return camsComposeExpectOk(args, opts);
        } catch (err) {
            lastError = err;
            const transient = /invalid cluster node while attaching to network|network .* not found/i.test(
                String(err.message || ''),
            );
            if (!transient || attempt === attempts) throw err;
            await delay(attempt * 1000);
        }
    }
    throw lastError;
}

// ---------------------------------------------------------------------------
// WebSocket raw client (handshake with exact Origin + RFC6455 frames)
// ---------------------------------------------------------------------------
function wsHandshake(url, { origin } = {}) {
    return new Promise((resolvePromise, rejectPromise) => {
        const u = new URL(url);
        const key = randomBytes(16).toString('base64');
        const headers = {
            Connection: 'Upgrade',
            Upgrade: 'websocket',
            'Sec-WebSocket-Key': key,
            'Sec-WebSocket-Version': '13',
        };
        if (origin !== undefined) headers.Origin = origin;
        const req = http.request(
            {
                host: u.hostname,
                port: Number(u.port || 80),
                path: `${u.pathname}${u.search}`,
                method: 'GET',
                headers,
            },
        );
        let settled = false;
        const finish = (value) => {
            if (settled) return;
            settled = true;
            resolvePromise({ ...value, key });
        };
        req.on('upgrade', (res, socket, head) =>
            finish({ status: res.statusCode, headers: res.headers, socket, head }),
        );
        req.on('response', (res) => {
            const chunks = [];
            res.on('data', (c) => chunks.push(c));
            res.on('end', () =>
                finish({
                    status: res.statusCode,
                    headers: res.headers,
                    text: Buffer.concat(chunks).toString('utf8'),
                }),
            );
        });
        req.on('error', (err) => {
            if (!settled) {
                settled = true;
                rejectPromise(err);
            }
        });
        req.end();
    });
}

class WsConn {
    constructor(socket, head) {
        this.socket = socket;
        this.buf = Buffer.alloc(0);
        this.frames = [];
        this.waiters = [];
        this.closed = false;
        this.onData = (chunk) => {
            this.buf = Buffer.concat([this.buf, chunk]);
            this.parse();
        };
        socket.on('data', this.onData);
        socket.on('close', () => {
            this.closed = true;
            this.flushWaiters();
        });
        socket.on('error', () => {});
        if (head && head.length) this.onData(head);
    }

    flushWaiters() {
        while (this.waiters.length && (this.frames.length || this.closed)) {
            const waiter = this.waiters.shift();
            if (this.frames.length) waiter.resolve(this.frames.shift());
            else waiter.resolve({ type: 'closed' });
        }
    }

    parse() {
        while (true) {
            if (this.buf.length < 2) break;
            const b0 = this.buf[0];
            const b1 = this.buf[1];
            const opcode = b0 & 0x0f;
            const masked = (b1 & 0x80) !== 0;
            let len = b1 & 0x7f;
            let offset = 2;
            if (len === 126) {
                if (this.buf.length < 4) break;
                len = this.buf.readUInt16BE(2);
                offset = 4;
            } else if (len === 127) {
                if (this.buf.length < 10) break;
                len = Number(this.buf.readBigUInt64BE(2));
                offset = 10;
            }
            let maskKey = null;
            if (masked) {
                if (this.buf.length < offset + 4) break;
                maskKey = this.buf.subarray(offset, offset + 4);
                offset += 4;
            }
            if (this.buf.length < offset + len) break;
            const payload = Buffer.from(this.buf.subarray(offset, offset + len));
            this.buf = this.buf.subarray(offset + len);
            if (masked) {
                for (let i = 0; i < payload.length; i += 1) payload[i] ^= maskKey[i & 3];
            }
            if (opcode === 9) {
                this.sendFrame(10, payload);
                continue;
            }
            if (opcode === 10) continue;
            if (opcode === 8) {
                let code = 1005;
                let reason = '';
                if (payload.length >= 2) {
                    code = payload.readUInt16BE(0);
                    reason = payload.subarray(2).toString('utf8');
                }
                this.frames.push({ type: 'close', code, reason });
                try {
                    this.socket.end();
                } catch {
                    // ignore
                }
                this.flushWaiters();
                break;
            }
            if (opcode === 1) this.frames.push({ type: 'text', text: payload.toString('utf8') });
            else if (opcode === 2) this.frames.push({ type: 'binary', data: payload });
            this.flushWaiters();
        }
    }

    nextFrame(timeoutMs = 10000) {
        if (this.frames.length) return Promise.resolve(this.frames.shift());
        if (this.closed) return Promise.resolve({ type: 'closed' });
        return new Promise((resolvePromise, rejectPromise) => {
            const waiter = {};
            const timer = setTimeout(() => {
                const idx = this.waiters.indexOf(waiter);
                if (idx !== -1) this.waiters.splice(idx, 1);
                rejectPromise(new Error('Timed out waiting for WebSocket frame'));
            }, timeoutMs);
            waiter.resolve = (value) => {
                clearTimeout(timer);
                resolvePromise(value);
            };
            this.waiters.push(waiter);
        });
    }

    sendFrame(opcode, payload) {
        if (this.socket.destroyed) return;
        const len = payload.length;
        let header;
        if (len < 126) {
            header = Buffer.alloc(2);
            header[0] = 0x80 | opcode;
            header[1] = 0x80 | len;
        } else if (len < 65536) {
            header = Buffer.alloc(4);
            header[0] = 0x80 | opcode;
            header[1] = 0x80 | 126;
            header.writeUInt16BE(len, 2);
        } else {
            header = Buffer.alloc(10);
            header[0] = 0x80 | opcode;
            header[1] = 0x80 | 127;
            header.writeBigUInt64BE(BigInt(len), 2);
        }
        const mask = randomBytes(4);
        const masked = Buffer.alloc(len);
        for (let i = 0; i < len; i += 1) masked[i] = payload[i] ^ mask[i & 3];
        this.socket.write(Buffer.concat([header, mask, masked]));
    }

    sendText(text) {
        this.sendFrame(1, Buffer.from(text, 'utf8'));
    }

    close(code = 1000, reason = '') {
        const b = Buffer.alloc(2 + Buffer.byteLength(reason));
        b.writeUInt16BE(code, 0);
        b.write(reason, 2);
        try {
            this.sendFrame(8, b);
        } catch {
            // ignore
        }
    }

    destroy() {
        try {
            this.socket.destroy();
        } catch {
            // ignore
        }
    }
}

async function openAuthorizedWs({ token, conversationId, origin = H5_ORIGIN }) {
    const upgrade = await wsHandshake(ENGINE_WS, { origin });
    if (upgrade.status !== 101) {
        throw new Error(`WS upgrade expected 101, got ${upgrade.status}: ${upgrade.text || ''}`);
    }
    const expectedAccept = createHash('sha1')
        .update(`${upgrade.key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
        .digest('base64');
    if (upgrade.headers['sec-websocket-accept'] !== expectedAccept) {
        throw new Error('WS upgrade Sec-WebSocket-Accept mismatch');
    }
    const conn = new WsConn(upgrade.socket, upgrade.head);
    conn.sendText(JSON.stringify({ type: 'auth', credential: token, conversation_id: conversationId }));
    const frame = await conn.nextFrame(10000);
    if (frame.type === 'close') {
        throw new Error(`WS closed before ready: ${frame.code} ${frame.reason}`);
    }
    if (frame.type !== 'text') throw new Error(`WS expected ready text frame, got ${frame.type}`);
    const parsed = JSON.parse(frame.text);
    if (parsed.type !== 'ready') throw new Error(`WS expected ready, got ${frame.text}`);
    return conn;
}

// ---------------------------------------------------------------------------
// Chrome CDP helpers
// ---------------------------------------------------------------------------
class CdpClient {
    constructor(wsUrl) {
        this.wsUrl = wsUrl;
        this.ws = null;
        this.nextId = 0;
        this.pending = new Map();
        this.eventHandlers = new Map();
    }

    async connect() {
        this.ws = new WebSocket(this.wsUrl);
        await new Promise((resolvePromise, rejectPromise) => {
            const onOpen = () => {
                this.ws.removeEventListener('error', onError);
                resolvePromise();
            };
            const onError = (err) => rejectPromise(new Error(`CDP websocket error: ${err?.message || 'error'}`));
            this.ws.addEventListener('open', onOpen, { once: true });
            this.ws.addEventListener('error', onError, { once: true });
        });
        this.ws.addEventListener('message', (ev) => {
            let msg;
            try {
                msg = JSON.parse(typeof ev.data === 'string' ? ev.data : String(ev.data));
            } catch {
                return;
            }
            if (msg.id !== undefined) {
                const pending = this.pending.get(msg.id);
                if (!pending) return;
                this.pending.delete(msg.id);
                if (msg.error) {
                    pending.reject(new Error(`CDP ${pending.method} failed: ${JSON.stringify(msg.error)}`));
                } else {
                    pending.resolve(msg.result);
                }
                return;
            }
            if (msg.method) {
                const handler = this.eventHandlers.get(msg.sessionId || '');
                if (handler) handler(msg.method, msg.params || {});
            }
        });
        this.ws.addEventListener('close', () => {
            for (const pending of this.pending.values()) {
                pending.reject(new Error('CDP connection closed'));
            }
            this.pending.clear();
        });
    }

    send(method, params = {}, sessionId) {
        const id = ++this.nextId;
        const payload = { id, method, params };
        if (sessionId) payload.sessionId = sessionId;
        return new Promise((resolvePromise, rejectPromise) => {
            this.pending.set(id, { resolve: resolvePromise, reject: rejectPromise, method });
            this.ws.send(JSON.stringify(payload));
        });
    }

    onSessionEvent(sessionId, handler) {
        this.eventHandlers.set(sessionId, handler);
    }

    close() {
        try {
            this.ws?.close();
        } catch {
            // ignore
        }
    }
}

function summarizeRemoteObjectPreview(args) {
    if (!Array.isArray(args)) return '';
    return args
        .map((a) => {
            if (a.type === 'string') return a.value;
            if (a.value !== undefined) return String(a.value);
            return a.description || a.type || '';
        })
        .join(' ');
}

class PageDriver {
    constructor(cdp, sessionId, name) {
        this.cdp = cdp;
        this.sessionId = sessionId;
        this.name = name;
        this.phase = 'bootstrap';
        this.uncaught = [];
        this.consoleErrors = [];
        this.consoleWarnings = [];
        this.logErrors = [];
        this.httpErrors = [];
        this.networkFailures = [];
        this.wsEvents = [];
        this.requests = new Map();
    }

    async init() {
        await this.send('Page.enable');
        await this.send('Runtime.enable');
        await this.send('Log.enable');
        await this.send('Network.enable');
        // Keep the messaging visual review deterministic: the third-party
        // Webpushr CDN widget is unrelated to F7.2b and renders a blocking
        // promo modal + floating bell over the chat composer.
        await this.send('Network.setBlockedURLs', {
            urls: ['*://cdn.webpushr.com/*', '*webpushr-sw.js'],
        });
        await this.send('Emulation.setDeviceMetricsOverride', {
            width: 390,
            height: 844,
            deviceScaleFactor: 2,
            mobile: true,
            screenWidth: 390,
            screenHeight: 844,
        });
        this.cdp.onSessionEvent(this.sessionId, (method, params) => this.handleEvent(method, params));
    }

    setPhase(phase) {
        this.phase = phase;
    }

    send(method, params = {}) {
        return this.cdp.send(method, params, this.sessionId);
    }

    handleEvent(method, params) {
        const phase = this.phase;
        if (method === 'Runtime.exceptionThrown') {
            const d = params.exceptionDetails || {};
            const text =
                d.exception?.description ||
                d.exception?.value ||
                d.text ||
                'Uncaught exception';
            this.uncaught.push({
                phase,
                text: String(text),
                url: d.url || '',
                line: d.lineNumber,
                column: d.columnNumber,
            });
            return;
        }
        if (method === 'Runtime.consoleAPICalled') {
            const type = params.type;
            if (type === 'error' || type === 'warning') {
                const text = summarizeRemoteObjectPreview(params.args);
                if (type === 'error') this.consoleErrors.push({ phase, text });
                else this.consoleWarnings.push({ phase, level: 'warning', text });
            }
            return;
        }
        if (method === 'Log.entryAdded') {
            const entry = params.entry || {};
            if (entry.level === 'error') {
                this.logErrors.push({
                    phase,
                    level: 'error',
                    text: entry.text || '',
                    url: entry.url || '',
                });
            }
            return;
        }
        if (method === 'Network.requestWillBeSent') {
            this.requests.set(params.requestId, {
                url: params.request?.url || '',
                method: params.request?.method || '',
            });
            return;
        }
        if (method === 'Network.responseReceived') {
            const status = params.response?.status || 0;
            const req = this.requests.get(params.requestId);
            if (status >= 400) {
                this.httpErrors.push({
                    phase,
                    status,
                    url: params.response?.url || req?.url || '',
                    method: req?.method || '',
                });
            }
            return;
        }
        if (method === 'Network.loadingFailed') {
            const req = this.requests.get(params.requestId);
            this.networkFailures.push({
                phase,
                url: req?.url || '',
                method: req?.method || '',
                errorText: params.errorText || '',
                canceled: Boolean(params.canceled),
            });
            return;
        }
        if (method === 'Network.webSocketCreated') {
            this.wsEvents.push({
                phase,
                type: 'created',
                requestId: params.requestId || '',
                url: params.url || '',
            });
            return;
        }
        if (method === 'Network.webSocketHandshakeResponseReceived') {
            this.wsEvents.push({
                phase,
                type: 'handshake',
                requestId: params.requestId || '',
                status: params.response?.status || 0,
            });
            return;
        }
        if (method === 'Network.webSocketClosed') {
            this.wsEvents.push({
                phase,
                type: 'closed',
                requestId: params.requestId || '',
            });
            return;
        }
        if (method === 'Network.webSocketFrameError') {
            this.wsEvents.push({
                phase,
                type: 'frame-error',
                requestId: params.requestId || '',
                errorMessage: params.errorMessage || '',
            });
        }
    }

    async evaluate(expression) {
        const res = await this.send('Runtime.evaluate', {
            expression,
            returnByValue: true,
            awaitPromise: true,
        });
        if (res.exceptionDetails) {
            const d = res.exceptionDetails;
            const detail = d.exception?.description || d.text || 'evaluate failed';
            throw new Error(`page evaluate failed (${this.name}): ${detail}`);
        }
        return res.result?.value;
    }

    async navigate(url) {
        await this.send('Page.navigate', { url });
    }

    async reload() {
        await this.send('Page.reload', { ignoreCache: false });
    }

    async waitForExpression(expression, label, timeoutMs = 15000, intervalMs = 100) {
        const deadline = Date.now() + timeoutMs;
        let lastError = null;
        while (Date.now() < deadline) {
            try {
                const value = await this.evaluate(expression);
                if (value) return value;
            } catch (err) {
                lastError = err;
            }
            await delay(intervalMs);
        }
        throw new Error(
            `Timed out waiting for ${label || expression} (${this.name})${lastError ? `: ${lastError.message}` : ''}`,
        );
    }

    waitForSelector(selector, timeoutMs = 15000) {
        return this.waitForExpression(
            `!!document.querySelector(${JSON.stringify(selector)})`,
            `selector ${selector}`,
            timeoutMs,
        );
    }

    waitForNoSelector(selector, timeoutMs = 15000) {
        return this.waitForExpression(
            `!document.querySelector(${JSON.stringify(selector)})`,
            `selector ${selector} to disappear`,
            timeoutMs,
        );
    }

    waitForText(text, timeoutMs = 15000) {
        return this.waitForExpression(
            `Boolean(document.body && document.body.innerText.includes(${JSON.stringify(text)}))`,
            `text ${JSON.stringify(text)}`,
            timeoutMs,
        );
    }

    async click(selector) {
        const ok = await this.evaluate(`(() => {
            const el = document.querySelector(${JSON.stringify(selector)});
            if (!el) return false;
            if (el.disabled) return false;
            el.click();
            return true;
        })()`);
        if (!ok) throw new Error(`Could not click ${selector} (${this.name})`);
    }

    async clickByText(selector, text) {
        const ok = await this.evaluate(`(() => {
            const nodes = [...document.querySelectorAll(${JSON.stringify(selector)})];
            const match = nodes.find((el) => {
                const label = (el.innerText || el.textContent || '').trim();
                return label === ${JSON.stringify(text)};
            });
            if (!match || match.disabled) return false;
            match.click();
            return true;
        })()`);
        if (!ok) throw new Error(`Could not click ${selector} with text ${JSON.stringify(text)} (${this.name})`);
    }

    async clickRowByChildText(rowSelector, childSelector, text) {
        const ok = await this.evaluate(`(() => {
            const rows = [...document.querySelectorAll(${JSON.stringify(rowSelector)})];
            const match = rows.find((row) => {
                const child = row.querySelector(${JSON.stringify(childSelector)});
                return child && (child.innerText || child.textContent || '').trim() === ${JSON.stringify(text)};
            });
            if (!match) return false;
            match.click();
            return true;
        })()`);
        if (!ok) throw new Error(`Could not click ${rowSelector} with ${childSelector}=${JSON.stringify(text)} (${this.name})`);
    }

    async fill(selector, text) {
        const meta = await this.evaluate(`(() => {
            const root = document.querySelector(${JSON.stringify(selector)});
            if (!root) throw new Error('missing input root ' + ${JSON.stringify(selector)});
            const el = root.matches('input,textarea') ? root : root.querySelector('input,textarea');
            if (!el) throw new Error('missing native input in ' + ${JSON.stringify(selector)});
            el.focus();
            if (typeof el.select === 'function') el.select();
            return { tag: el.tagName, cls: el.className };
        })()`);
        if (text.length > 0) {
            await this.send('Input.insertText', { text });
        }
        await this.waitForExpression(
            `(() => {
                const root = document.querySelector(${JSON.stringify(selector)});
                if (!root) return false;
                const el = root.matches('input,textarea') ? root : root.querySelector('input,textarea');
                return Boolean(el) && el.value === ${JSON.stringify(text)};
            })()`,
            `input ${selector} value ${JSON.stringify(text)}`,
            5000,
        );
        return meta;
    }

    async mouseHold(selector, holdMs = 540) {
        await this.evaluate(`(() => {
            const el = document.querySelector(${JSON.stringify(selector)});
            if (!el) throw new Error('missing element for long press: ' + ${JSON.stringify(selector)});
            el.scrollIntoView({ block: 'center' });
            el.dispatchEvent(new MouseEvent('mousedown', {
                bubbles: true, cancelable: true, view: window, button: 0
            }));
            return true;
        })()`);
        await delay(holdMs);
        await this.evaluate(`(() => {
            const el = document.querySelector(${JSON.stringify(selector)});
            if (!el) return false;
            el.dispatchEvent(new MouseEvent('mouseup', {
                bubbles: true, cancelable: true, view: window, button: 0
            }));
            return true;
        })()`);
    }

    async findMessageAnchorId(text) {
        const id = await this.evaluate(`(() => {
            const anchors = [...document.querySelectorAll('.message-anchor')];
            const match = anchors.find((anchor) =>
                [...anchor.querySelectorAll('.bubble-text')].some((el) =>
                    (el.innerText || el.textContent || '').includes(${JSON.stringify(text)}),
                ),
            );
            return match ? match.id : '';
        })()`);
        if (!id) throw new Error(`Message anchor not found for ${JSON.stringify(text)} (${this.name})`);
        return id;
    }

    async waitForBubbleText(text, timeoutMs = 15000) {
        await this.waitForExpression(
            `(() => [...document.querySelectorAll('.message-anchor .bubble-text')].some((el) => (el.innerText || el.textContent || '').includes(${JSON.stringify(text)})))()`,
            `bubble text ${JSON.stringify(text)}`,
            timeoutMs,
        );
    }

    async waitForRecalledInAnchor(anchorId, timeoutMs = 15000) {
        await this.waitForExpression(
            `(() => {
                const anchor = document.getElementById(${JSON.stringify(anchorId)});
                if (!anchor) return false;
                const recalled = anchor.querySelector('.recalled-text');
                return Boolean(recalled) && (recalled.innerText || recalled.textContent || '').trim() === 'Message recalled';
            })()`,
            `recalled tombstone in ${anchorId}`,
            timeoutMs,
        );
    }

    async waitForNoToast(timeoutMs = 6000) {
        try {
            await this.waitForExpression(
                `(() => {
                    const toast = document.querySelector('uni-toast');
                    if (!toast) return true;
                    const style = window.getComputedStyle(toast);
                    return style.display === 'none' || style.visibility === 'hidden' || style.opacity === '0' || !toast.querySelector('.uni-toast');
                })()`,
                'toast gone',
                timeoutMs,
            );
        } catch {
            // Toast is transient; never fail the run because of it.
        }
    }

    async screenshot(filename) {
        await this.evaluate(`(async () => { if (document.fonts && document.fonts.ready) { try { await document.fonts.ready; } catch (e) {} } return true; })()`);
        try {
            await this.waitForExpression(
                `(() => !document.getAnimations || document.getAnimations().every((a) => a.playState !== 'running' || !a.effect || Number(a.effect.getTiming().duration) < 60))()`,
                'UI animations settled',
                1500,
                80,
            );
        } catch {
            // Transient shimmer/pulse animations may run forever; proceed with capture.
        }
        const shot = await this.send('Page.captureScreenshot', { format: 'png', fromSurface: true });
        const outPath = join(SCREENSHOT_DIR, filename);
        writeFileSync(outPath, Buffer.from(shot.data, 'base64'));
        state.screenshots.push(outPath);
        logInfo(`screenshot ${outPath}`);
        return outPath;
    }
}

async function createPageDriver(cdp, browserContextId, name) {
    const { targetId } = await cdp.send('Target.createTarget', {
        url: 'about:blank',
        browserContextId,
    });
    const { sessionId } = await cdp.send('Target.attachToTarget', {
        targetId,
        flatten: true,
    });
    const driver = new PageDriver(cdp, sessionId, name);
    await driver.init();
    state.pageDrivers.push(driver);
    return driver;
}

function storedUniTokens(auth) {
    return JSON.stringify({
        type: 'object',
        data: {
            accessToken: auth.access_token,
            refreshToken: auth.refresh_token,
            tokenType: auth.token_type || 'bearer',
        },
    });
}

async function openAuthenticatedPage(cdp, browserContextId, name, auth, targetUrl) {
    const contextResult = await cdp.send('Target.createBrowserContext');
    const contextId = contextResult.browserContextId;
    state.browserContextIds.push(contextId);
    const page = await createPageDriver(cdp, contextId, name);
    const stored = storedUniTokens(auth);
    const source = `try { if (!localStorage.getItem('cams.auth.tokens')) { localStorage.setItem('cams.auth.tokens', ${JSON.stringify(stored)}); } } catch (e) {}`;
    const { identifier } = await page.send('Page.addScriptToEvaluateOnNewDocument', { source });
    await page.navigate(targetUrl);
    await page.waitForSelector('.inbox-page', 20000);
    await page.send('Page.removeScriptToEvaluateOnNewDocument', { identifier });
    await waitForInboxLoaded(page);
    return { page, contextId };
}

async function waitForInboxLoaded(page) {
    await page.waitForSelector('.inbox-page', 15000);
    await page.waitForExpression(
        `(() => {
            if (!document.querySelector('.inbox-page')) return false;
            if (document.querySelector('.skeleton-list')) return false;
            return Boolean(document.querySelector('.conversation-row, .empty-state, .state-card'));
        })()`,
        'inbox loaded',
        15000,
    );
}

async function waitForRoomLoaded(page, expectedTitle) {
    await page.waitForExpression(
        `(() => {
            if (!location.hash.includes('/modules/chat/pages/room')) return false;
            if (document.querySelector('.room-skeleton')) return false;
            const title = document.querySelector('.room-title');
            if (!title) return false;
            if (${JSON.stringify(expectedTitle || '')} && !((title.innerText || title.textContent || '').includes(${JSON.stringify(expectedTitle || '')}))) return false;
            return Boolean(document.querySelector('.composer-input'));
        })()`,
        `room loaded ${expectedTitle || ''}`,
        20000,
    );
}

function getConversationIdFromHash(page) {
    return page.evaluate(`(() => {
        const hash = location.hash || '';
        const idx = hash.indexOf('conversationId=');
        if (idx === -1) return '';
        const raw = hash.slice(idx + 'conversationId='.length).split('&')[0];
        try { return decodeURIComponent(raw); } catch { return raw; }
    })()`);
}

async function sendMessageInRoom(page, text, { waitForText = null } = {}) {
    await page.fill('.composer-input', text);
    await page.click('.send-btn');
    await page.waitForBubbleText(waitForText ?? text);
    await page.waitForExpression(
        `(() => {
            const root = document.querySelector('.composer-input');
            if (!root) return false;
            const el = root.matches('input,textarea') ? root : root.querySelector('input,textarea');
            return Boolean(el) && el.value === '';
        })()`,
        'composer cleared',
        8000,
    );
    await page.waitForNoSelector('.send-spinner', 5000).catch(() => {});
}

async function longPressAndSelectAction(page, messageText, actionLabel) {
    const anchorId = await page.findMessageAnchorId(messageText);
    const selector = `[id="${anchorId}"]`;
    await page.mouseHold(selector, 540);
    await page.waitForSelector('.action-row', 5000);
    await page.waitForExpression(
        `(() => [...document.querySelectorAll('.action-row .action-label')].some((el) => (el.innerText || el.textContent || '').trim() === ${JSON.stringify(actionLabel)}))()`,
        `action ${actionLabel}`,
        5000,
    );
    const clicked = await page.evaluate(`(() => {
        const rows = [...document.querySelectorAll('.action-row')];
        const row = rows.find((r) => {
            const label = r.querySelector('.action-label');
            return label && (label.innerText || label.textContent || '').trim() === ${JSON.stringify(actionLabel)};
        });
        if (!row) return false;
        row.click();
        return true;
    })()`);
    if (!clicked) throw new Error(`Could not select action ${actionLabel} (${page.name})`);
    await page.waitForNoSelector('.action-row', 5000);
    return anchorId;
}

async function recallMessageInPage(page, messageText) {
    const anchorId = await longPressAndSelectAction(page, messageText, 'Recall');
    await page.waitForRecalledInAnchor(anchorId, 10000);
    return anchorId;
}

async function getStorageDump(page) {
    return page.evaluate(`(() => {
        const entries = {};
        for (let i = 0; i < localStorage.length; i += 1) {
            const key = localStorage.key(i);
            entries[key] = localStorage.getItem(key);
        }
        return entries;
    })()`);
}

async function clickElementById(page, id) {
    const ok = await page.evaluate(`(() => {
        const el = document.getElementById(${JSON.stringify(id)});
        if (!el) return false;
        el.click();
        return true;
    })()`);
    if (!ok) throw new Error(`Could not click element #${id} (${page.name})`);
}

async function clickFirstBackButton(page) {
    const ok = await page.evaluate(`(() => {
        const el = document.querySelector('.room-header .back-btn') || document.querySelector('.info-header .header-btn') || document.querySelector('.back-btn');
        if (!el) return false;
        el.click();
        return true;
    })()`);
    if (!ok) throw new Error(`No back button found (${page.name})`);
}

async function loginViaForm(page, studentId, password) {
    await page.waitForSelector('.auth-page', 15000);
    await page.waitForExpression(`document.querySelectorAll('.auth-card .uni-input-input').length >= 2`, 'login inputs', 10000);
    const filled = await page.evaluate(`(() => {
        const inputs = [...document.querySelectorAll('.auth-card input.uni-input-input')];
        return inputs.map((i) => ({ type: i.type, value: i.value }));
    })()`);
    logInfo(`login form inputs: ${JSON.stringify(filled)}`);
    // Focus first input and type student ID, then second for password.
    await page.evaluate(`(() => { const inputs = [...document.querySelectorAll('.auth-card input.uni-input-input')]; inputs[0].focus(); inputs[0].select(); return true; })()`);
    await page.send('Input.insertText', { text: studentId });
    await page.evaluate(`(() => { const inputs = [...document.querySelectorAll('.auth-card input.uni-input-input')]; inputs[1].focus(); inputs[1].select(); return true; })()`);
    await page.send('Input.insertText', { text: password });
    await page.waitForExpression(
        `(() => { const inputs = [...document.querySelectorAll('.auth-card input.uni-input-input')]; return inputs.length >= 2 && inputs[0].value === ${JSON.stringify(studentId)} && inputs[1].value === ${JSON.stringify(password)}; })()`,
        'login form filled',
        5000,
    );
    const clicked = await page.evaluate(`(() => {
        const buttons = [...document.querySelectorAll('.auth-card button')];
        const target = buttons.find((b) => (b.innerText || b.textContent || '').trim() === 'Sign in') || document.querySelector('.auth-card .u-button--primary');
        if (!target || target.disabled) return false;
        target.click();
        return true;
    })()`);
    if (!clicked) throw new Error('Could not click Sign in button');
}

// ---------------------------------------------------------------------------
// Bootstrap helpers
// ---------------------------------------------------------------------------
function prepareCamsEnvironment() {
    state.camsLocalDir = join(CAMS_WORKTREE, '.local', `e2e-f72b-${randomBytes(4).toString('hex')}`);
    mkdirSync(join(state.camsLocalDir, 'keys'), { recursive: true });
    state.camsOverridePath = join(state.hostTmp, 'cams-e2e-override.yml');
    writeFileSync(
        state.camsOverridePath,
        `services:
  backend:
    build: .
    image: cams-f72b-e2e-backend:local
    ports:
      - "127.0.0.1:18000:8000"
    volumes:
      - .:/app
    command: sh -c "python -m app.migrations upgrade && exec uvicorn app.main:app --host 0.0.0.0 --port 8000"
    environment:
      - ALLOWED_ORIGINS=http://127.0.0.1:5173,http://localhost:5173
      - MESSAGING_SIGNING_KID=local-cams-k1
      - MESSAGING_COMPOSE_ENGINE_HTTP_URL=http://messaging-api:8090
  worker:
    build: .
    image: cams-f72b-e2e-backend:local
    volumes:
      - .:/app
`,
        'utf8',
    );

    const envPath = join(CAMS_WORKTREE, '.env');
    state.camsEnvExisted = existsSync(envPath);
    if (state.camsEnvExisted) {
        state.camsEnvOriginalBytes = readFileSync(envPath);
        state.camsEnvBackupPath = join(state.hostTmp, 'cams-env.backup');
        writeFileSync(state.camsEnvBackupPath, state.camsEnvOriginalBytes);
    }
    const postgresPassword = randomBytes(16).toString('hex');
    const secretKey = randomBytes(32).toString('hex');
    const envContent = [
        'POSTGRES_USER=cams_e2e',
        `POSTGRES_PASSWORD=${postgresPassword}`,
        'POSTGRES_DB=cams_f72b_e2e',
        'POSTGRES_PORT=5432',
        'REDIS_PORT=6379',
        'REGISTRY=docker.1ms.run/',
        `PROJECT_NAME=${CAMS_PROJECT}`,
        'BACKEND_IMAGE=cams-f72b-e2e-backend:local',
        `SECRET_KEY=${secretKey}`,
        'ENVIRONMENT=local',
        'DEBUG=True',
        'ALLOWED_ORIGINS=http://127.0.0.1:5173,http://localhost:5173',
        'REQUIRE_EMAIL_VERIFICATION_FOR_LOGIN=False',
        'SEND_VERIFICATION_EMAIL_ON_REGISTER=False',
        'WEBPUSHR_ENABLED=false',
        'EMAIL_PROVIDER=sendcloud',
        'WRITING_ENABLED=false',
        'TEAM_REGISTRATION_ENABLED=False',
        'MESSAGING_ENABLED=true',
        'MESSAGING_APP_ID=campusly',
        'MESSAGING_TOKEN_ISSUER=campusly-core-local',
        'MESSAGING_SERVICE_SUB=cams-core',
        'MESSAGING_ENGINE_HTTP_URL=http://messaging-api:8090',
        'MESSAGING_PUBLIC_HTTP_URL=http://127.0.0.1:28094',
        'MESSAGING_PUBLIC_WS_URL=ws://127.0.0.1:28096/v1/ws',
        `MESSAGING_SIGNING_KID=${KID}`,
        'MESSAGING_SIGNING_KEY_FILE=/run/secrets/messaging-signing.pem',
        `MESSAGING_SIGNING_KEY_HOST_PATH=${join(state.camsLocalDir, 'keys/signing.pem')}`,
        'MESSAGING_COMPOSE_ENGINE_HTTP_URL=http://messaging-api:8090',
        '',
    ].join('\n');
    writeFileSync(envPath, envContent, { mode: 0o600 });
    chmodSync(envPath, 0o600);
    state.camsEnvPath = envPath;

    state.localEnvExisted = existsSync(state.localCamsEnvPath);
    state.localImageExisted = existsSync(state.localImagePath);
}

async function generateKeyring() {
    const relDir = relative(CAMS_WORKTREE, join(state.camsLocalDir, 'keys')).replace(/\\/g, '/');
    const privateOut = `/app/${relDir}/signing.pem`;
    const publicOut = `/app/${relDir}/public.json`;
    const res = await camsComposeExpectOkWithRetry([
        'run',
        '--rm',
        '--no-deps',
        'backend',
        'python',
        '-m',
        'app.messaging.keyring',
        'generate',
        '--kid',
        KID,
        '--private-out',
        privateOut,
        '--public-json',
        publicOut,
    ], { includeMessaging: false });
    const publicJsonPath = join(state.camsLocalDir, 'keys/public.json');
    const signingPath = join(state.camsLocalDir, 'keys/signing.pem');
    if (!existsSync(publicJsonPath) || !existsSync(signingPath)) {
        throw new Error(`Keyring generation did not produce files: ${res.stdout}\n${res.stderr}`);
    }
    return { publicJsonPath, signingPath };
}

async function startMessagingLocalStack(publicJsonPath) {
    const env = { ...process.env };
    if (existsSync(GO_TOOLCHAIN_BIN) && !`${env.PATH || ''}`.split(':').includes(GO_TOOLCHAIN_BIN)) {
        env.PATH = `${GO_TOOLCHAIN_BIN}:${env.PATH || ''}`;
    }
    state.localCamsStarted = true;
    return runStreaming(
        'bash',
        ['scripts/local_cams_up.sh', '--rebuild', '--public-keys', publicJsonPath],
        {
            cwd: REPO_ROOT,
            env,
            timeoutMs: 240000,
            logFile: join(state.hostTmp, 'local-cams-up.log'),
        },
    );
}

async function startCamsStack() {
    state.camsStarted = true;
    await camsComposeExpectOkWithRetry(['up', '-d', '--build', 'backend'], { timeoutMs: 300000 });
    await waitFor(
        async () => {
            const res = await fetch(`${CAMS_BASE}/`, { signal: AbortSignal.timeout(2000) });
            return res.ok;
        },
        'CAMS backend / ready',
        { timeoutMs: 90000, intervalMs: 400 },
    );
}

async function seedUsers(users) {
    const script = `import asyncio, json
from sqlmodel import select
from app.core.database import async_session_maker
from app.core.security import hash_password
from app.models.user import User
from app.models.student import Student
from app.models.organization import Organization
from app.models.organization_role import OrganizationRole
from app.models.enums import UserType, Department, OrgRole

USERS = ${JSON.stringify(users)}
PASSWORD = ${JSON.stringify(USER_PASSWORD)}

async def main():
    async with async_session_maker() as s:
        orgs = {}
        for spec in USERS:
            org_name = spec["org"]
            if org_name not in orgs:
                org = (await s.exec(select(Organization).where(Organization.name == org_name))).first()
                if not org:
                    org = Organization(name=org_name, description="F7.2b live E2E organization", is_active=True)
                    s.add(org)
                    await s.flush()
                orgs[org_name] = org
        for spec in USERS:
            existing = await s.get(User, spec["id"])
            if existing:
                continue
            user = User(
                id=spec["id"],
                email=spec["email"],
                password_hash=hash_password(PASSWORD),
                name=spec["name"],
                user_type=UserType.STUDENT,
                is_active=True,
                email_verified=True,
            )
            s.add(user)
            await s.flush()
            student = Student(
                user_id=spec["id"],
                student_id=spec["studentId"],
                department=Department.CST,
                year=2,
            )
            s.add(student)
            await s.flush()
            s.add(OrganizationRole(
                student_id=student.id,
                org_id=orgs[spec["org"]].id,
                role=OrgRole[spec["role"]],
                is_active=True,
            ))
        await s.commit()
        rows = (await s.exec(select(User))).all()
        print("SEEDED " + json.dumps([{"id": u.id, "name": u.name, "email": u.email} for u in rows]))
asyncio.run(main())
`;
    const res = camsComposeExpectOk(['exec', '-T', 'backend', 'python', '-'], {
        input: script,
        timeoutMs: 60000,
    });
    if (!res.stdout.includes('SEEDED')) {
        throw new Error(`Seed script did not report success: ${res.stdout}\n${res.stderr}`);
    }
}

async function loginUser(email) {
    const res = await httpJson(`${CAMS_BASE}/api/auth/login`, {
        method: 'POST',
        body: { email, password: USER_PASSWORD },
    });
    if (res.status !== 200 || !res.json?.access_token) {
        throw new Error(`Login failed for ${email}: ${res.status} ${res.text}`);
    }
    return res.json;
}

async function mintMessagingToken(auth) {
    const res = await httpJson(`${CAMS_BASE}/api/messaging/token`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${auth.access_token}` },
    });
    if (res.status !== 200 || !res.json?.token) {
        throw new Error(`Messaging token failed: ${res.status} ${res.text}`);
    }
    return res;
}

async function startVite() {
    state.viteLogPath = join(state.hostTmp, 'vite.log');
    state.viteProc = spawn(
        'npm',
        ['run', 'dev:h5', '--', '--host', '127.0.0.1', '--port', '5173', '--strictPort'],
        {
            cwd: H5_WORKTREE,
            env: {
                ...process.env,
                VITE_CHAT_DATA_SOURCE: 'api',
                VITE_API_BASE_URL: `${CAMS_BASE}/api`,
                VITE_MESSAGING_HTTP_URL: ENGINE_HTTP,
                VITE_MESSAGING_WS_URL: ENGINE_WS,
            },
            detached: true,
            stdio: ['ignore', 'pipe', 'pipe'],
        },
    );
    state.vitePid = state.viteProc.pid;
    state.viteProc.stdout.on('data', (chunk) => appendFileSync(state.viteLogPath, chunk));
    state.viteProc.stderr.on('data', (chunk) => appendFileSync(state.viteLogPath, chunk));
    await waitFor(
        async () => {
            try {
                const res = await fetch(`${H5_ORIGIN}/`, { signal: AbortSignal.timeout(1500) });
                return res.ok;
            } catch {
                return false;
            }
        },
        'H5 Vite dev server',
        { timeoutMs: 90000, intervalMs: 300 },
    );
}

async function startChrome() {
    // Pick a free remote debugging port.
    const debugPort = await new Promise((resolvePromise, rejectPromise) => {
        const srv = net.createServer();
        srv.once('error', rejectPromise);
        srv.listen(0, '127.0.0.1', () => {
            const { port } = srv.address();
            srv.close(() => resolvePromise(port));
        });
    });
    const profileDir = join(state.hostTmp, 'chrome-profile');
    mkdirSync(profileDir, { recursive: true });
    const chromeLogPath = join(state.hostTmp, 'chrome.log');
    state.chromeProc = spawn(
        'google-chrome',
        [
            '--headless=new',
            '--disable-gpu',
            '--no-sandbox',
            '--disable-dev-shm-usage',
            `--remote-debugging-port=${debugPort}`,
            '--remote-allow-origins=*',
            `--user-data-dir=${profileDir}`,
            '--no-first-run',
            '--no-default-browser-check',
            '--disable-extensions',
            '--disable-background-networking',
            '--disable-sync',
            '--disable-translate',
            '--hide-scrollbars',
            '--mute-audio',
            '--window-size=390,844',
            'about:blank',
        ],
        {
            detached: true,
            stdio: ['ignore', 'pipe', 'pipe'],
        },
    );
    state.chromeProc.stderr.on('data', (chunk) => appendFileSync(chromeLogPath, chunk));
    state.chromeProc.stdout.on('data', (chunk) => appendFileSync(chromeLogPath, chunk));
    let version = null;
    await waitFor(
        async () => {
            try {
                const res = await fetch(`http://127.0.0.1:${debugPort}/json/version`, {
                    signal: AbortSignal.timeout(1500),
                });
                if (!res.ok) return false;
                version = await res.json();
                return true;
            } catch {
                return false;
            }
        },
        'headless Chrome CDP',
        { timeoutMs: 30000, intervalMs: 200 },
    );
    state.cdp = new CdpClient(version.webSocketDebuggerUrl);
    await state.cdp.connect();
    return state.cdp;
}

// ---------------------------------------------------------------------------
// Cleanup
// ---------------------------------------------------------------------------
async function terminateProcessGroup(child, label, timeoutMs = 5000) {
    if (!child || !child.pid) return;
    const isGone = () => {
        if (child.exitCode !== null || child.signalCode !== null) return true;
        try {
            process.kill(-child.pid, 0);
            return false;
        } catch (err) {
            return err?.code === 'ESRCH';
        }
    };
    if (isGone()) return;
    try {
        process.kill(-child.pid, 'SIGTERM');
    } catch {
        try {
            child.kill('SIGTERM');
        } catch {
            // ignore
        }
    }
    const deadline = Date.now() + timeoutMs;
    while (!isGone() && Date.now() < deadline) {
        await delay(50);
    }
    if (!isGone()) {
        try {
            process.kill(-child.pid, 'SIGKILL');
        } catch {
            try {
                child.kill('SIGKILL');
            } catch {
                // ignore
            }
        }
        const killDeadline = Date.now() + 2000;
        while (!isGone() && Date.now() < killDeadline) {
            await delay(50);
        }
    }
    if (!isGone()) {
        throw new Error(`${label} (pid ${child.pid}) did not exit after SIGKILL`);
    }
}

function inspectWorktreeRevision(label, dir) {
    const sha = runExpectOk('git', ['rev-parse', 'HEAD'], { cwd: dir }).stdout.trim();
    const branch = runExpectOk('git', ['rev-parse', '--abbrev-ref', 'HEAD'], { cwd: dir }).stdout.trim();
    const porcelain = runExpectOk('git', ['status', '--porcelain'], { cwd: dir }).stdout.trim();
    const clean = porcelain.length === 0;
    state.revisions[label] = { dir, branch, sha, clean, porcelain };
    logInfo(`${label}: ${branch} @ ${sha} (${clean ? 'clean' : 'DIRTY'})`);
    if (!clean && !ALLOW_DIRTY) {
        throw new Error(
            `${label} worktree (${dir}) has uncommitted changes (pass --allow-dirty for ad-hoc dev runs):\n${porcelain}`,
        );
    }
}

function preflightDockerState() {
    const existingLocalContainers = runExpectOk('docker', [
        'ps', '-aq', '--filter', `label=com.docker.compose.project=${LOCAL_PROJECT}`,
    ]).stdout.trim();
    const existingLocalVolume = runExpectOk('docker', [
        'volume', 'ls', '-q', '--filter', `name=^${LOCAL_PROJECT}_data$`,
    ]).stdout.trim();
    const existingCamsContainers = runExpectOk('docker', [
        'ps', '-aq', '--filter', `label=com.docker.compose.project=${CAMS_PROJECT}`,
    ]).stdout.trim();
    const conflicts = [];
    if (existingLocalContainers) {
        conflicts.push(`existing ${LOCAL_PROJECT} container(s): ${existingLocalContainers.replace(/\n/g, ', ')}`);
    }
    if (existingLocalVolume) {
        conflicts.push(`existing volume ${LOCAL_PROJECT}_data (refusing to wipe existing local DB)`);
    }
    if (existingCamsContainers) {
        conflicts.push(`existing ${CAMS_PROJECT} container(s): ${existingCamsContainers.replace(/\n/g, ', ')}`);
    }
    if (conflicts.length > 0) {
        throw new Error(
            `Preflight failed: ${conflicts.join('; ')}. Stop and clean existing local stacks first (e.g. bash scripts/local_cams_down.sh --volumes).`,
        );
    }
}

async function cleanup() {
    if (state.cleanupPromise) return state.cleanupPromise;
    state.cleanupPromise = (async () => {
    const errors = [];
    try {
        if (state.cdp) {
            state.cdp.close();
        }
    } catch (err) {
        errors.push(`cdp close: ${err.message}`);
    }
    try {
        if (state.chromeProc) {
            await terminateProcessGroup(state.chromeProc, 'chrome');
        }
    } catch (err) {
        errors.push(`chrome kill: ${err.message}`);
    }
    try {
        if (state.viteProc) {
            await terminateProcessGroup(state.viteProc, 'vite');
        }
    } catch (err) {
        errors.push(`vite kill: ${err.message}`);
    }
    try {
        if (state.camsStarted || state.camsOverridePath) {
            // Tear down isolated CAMS Compose project (only ours).
            const res1 = camsCompose(['down', '-v', '--remove-orphans'], { timeoutMs: 90000 });
            if (res1.code !== 0) {
                errors.push(`cams compose down (with messaging) exited ${res1.code}: ${res1.stderr.trim()}`);
            }
            // Also cover partial keygen-only state (without messaging.yml).
            const res2 = runSync(
                'docker',
                [...camsComposeArgs({ includeMessaging: false }), 'down', '-v', '--remove-orphans'],
                {
                    cwd: CAMS_WORKTREE,
                    env: camsBaseEnv(),
                    timeoutMs: 90000,
                },
            );
            if (res2.code !== 0) {
                errors.push(`cams compose down (base) exited ${res2.code}: ${res2.stderr.trim()}`);
            }
        }
    } catch (err) {
        errors.push(`cams compose down: ${err.message}`);
    }
    try {
        if (state.localCamsStarted) {
            const res = runSync('bash', ['scripts/local_cams_down.sh', '--volumes'], {
                cwd: REPO_ROOT,
                timeoutMs: 90000,
            });
            if (res.code !== 0) {
                errors.push(`local_cams_down.sh --volumes exited ${res.code}: ${res.stderr.trim()}`);
            }
        }
    } catch (err) {
        errors.push(`local cams down: ${err.message}`);
    }
    // Verify Docker teardown removed all E2E containers, volumes, and bridge network.
    try {
        if (state.camsStarted || state.localCamsStarted) {
            const remCams = runSync('docker', [
                'ps', '-aq', '--filter', `label=com.docker.compose.project=${CAMS_PROJECT}`,
            ]).stdout.trim();
            const remLocal = runSync('docker', [
                'ps', '-aq', '--filter', `label=com.docker.compose.project=${LOCAL_PROJECT}`,
            ]).stdout.trim();
            const remNet = runSync('docker', [
                'network', 'ls', '-q', '--filter', 'name=^campusly-messaging-cams-api$',
            ]).stdout.trim();
            const remVol = runSync('docker', [
                'volume', 'ls', '-q', '--filter', `name=^${LOCAL_PROJECT}_data$`,
            ]).stdout.trim();
            if (remCams) errors.push(`leftover ${CAMS_PROJECT} containers: ${remCams}`);
            if (remLocal) errors.push(`leftover ${LOCAL_PROJECT} containers: ${remLocal}`);
            if (remNet) errors.push(`leftover bridge network campusly-messaging-cams-api: ${remNet}`);
            if (remVol) errors.push(`leftover volume ${LOCAL_PROJECT}_data: ${remVol}`);
        }
    } catch (err) {
        errors.push(`teardown verification: ${err.message}`);
    }
    // Restore CAMS .env and clean generated local files.
    try {
        if (state.camsEnvExisted && state.camsEnvBackupPath && existsSync(state.camsEnvBackupPath)) {
            writeFileSync(state.camsEnvPath, readFileSync(state.camsEnvBackupPath));
        } else if (state.camsEnvPath && existsSync(state.camsEnvPath)) {
            rmSync(state.camsEnvPath, { force: true });
        }
    } catch (err) {
        errors.push(`restore cams .env: ${err.message}`);
    }
    try {
        if (state.camsLocalDir && existsSync(state.camsLocalDir)) {
            rmSync(state.camsLocalDir, { recursive: true, force: true });
        }
    } catch (err) {
        errors.push(`remove cams local dir: ${err.message}`);
    }
    try {
        if (!state.localEnvExisted && existsSync(state.localCamsEnvPath)) {
            rmSync(state.localCamsEnvPath, { force: true });
        }
        if (!state.localImageExisted && existsSync(state.localImagePath)) {
            rmSync(state.localImagePath, { force: true });
        }
    } catch (err) {
        errors.push(`remove local stack files: ${err.message}`);
    }
    try {
        if (existsSync(state.hostTmp)) {
            rmSync(state.hostTmp, { recursive: true, force: true });
        }
    } catch (err) {
        errors.push(`remove host tmp: ${err.message}`);
    }
    state.cleanupErrors = errors;
    if (errors.length) {
        console.error('\nCleanup errors:');
        for (const e of errors) console.error(`  - ${e}`);
    } else if (state.camsStarted || state.localCamsStarted) {
        logInfo('Teardown verified: zero leftover containers, volumes, or bridge networks');
    }
    })();
    return state.cleanupPromise;
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------
async function main() {
    section('0. Revision pinning and Docker preflight');
    await runCheck('Pin worktree SHAs and verify clean trees', async () => {
        inspectWorktreeRevision('campusly-messaging', REPO_ROOT);
        inspectWorktreeRevision('CAMS', CAMS_WORKTREE);
        inspectWorktreeRevision('cams-h5', H5_WORKTREE);
        return `engine=${state.revisions['campusly-messaging'].sha.slice(0, 7)}, CAMS=${state.revisions.CAMS.sha.slice(0, 7)}, H5=${state.revisions['cams-h5'].sha.slice(0, 7)}`;
    });
    await runCheck('Preflight Docker state (no conflicting local-cams stack or volume)', async () => {
        preflightDockerState();
        return 'no conflicting local-cams or cams-f72b-e2e containers/volumes';
    });

    mkdirSync(SCREENSHOT_DIR, { recursive: true });
    prepareCamsEnvironment();

    // -----------------------------------------------------------------------
    // 1. Stack bootstrap
    // -----------------------------------------------------------------------
    section('1. Stack bootstrap (Docker Compose only)');
    let publicJsonPath = '';
    await runCheck('Generate Ed25519 keypair via CAMS Docker Compose', async () => {
        const generated = await generateKeyring();
        publicJsonPath = generated.publicJsonPath;
        const payload = JSON.parse(readFileSync(publicJsonPath, 'utf8'));
        assert(payload[KID] && Buffer.from(payload[KID], 'base64').length === 32, 'public.json missing 32-byte key');
        return `kid=${KID}`;
    });
    const keys = JSON.parse(readFileSync(publicJsonPath, 'utf8'));
    const publicKeyB64 = keys[KID];

    await runCheck('Start campusly-messaging local-cams Compose stack', async () => {
        await startMessagingLocalStack(publicJsonPath);
        for (const port of [28094, 28095, 28097]) await waitForPortOpen(port);
        await waitForPortOpen(28096);
        return 'api/worker/edge ready on 28094-28097';
    });

    await runCheck('Start isolated CAMS Compose project cams-f72b-e2e', async () => {
        await startCamsStack();
        const info = runSync(
            'docker',
            [...camsComposeArgs(), 'ps', '--format', '{{.Name}} {{.Service}} {{.Status}}'],
            { cwd: CAMS_WORKTREE, env: camsBaseEnv() },
        );
        logInfo(info.stdout.trim());
        return 'backend + db + redis ready on 127.0.0.1:18000';
    });

    const aliceId = randomUUID();
    const bobId = randomUUID();
    const charlieId = randomUUID();
    const users = {
        alice: { id: aliceId, name: 'Alice Lin', email: '20260001@nuist.edu.cn', studentId: '20260001', password: USER_PASSWORD, org: 'Campusly E2E Club', role: 'PRESIDENT' },
        bob: { id: bobId, name: 'Bob Wu', email: '20260002@nuist.edu.cn', studentId: '20260002', password: USER_PASSWORD, org: 'Campusly E2E Club', role: 'MEMBER' },
        charlie: { id: charlieId, name: 'Charlie Gao', email: '20260003@nuist.edu.cn', studentId: '20260003', password: USER_PASSWORD, org: 'Campusly E2E Robotics', role: 'MEMBER' },
    };
    assert(UUID4_RE.test(aliceId) && UUID4_RE.test(bobId) && UUID4_RE.test(charlieId), 'UUID4 ids invalid');

    await runCheck('Seed 3 active synthetic CAMS users with Student + OrganizationRole', async () => {
        await seedUsers(Object.values(users));
        return 'Alice Lin, Bob Wu, Charlie Gao';
    });

    const auth = {};
    await runCheck('Log all 3 users in via real POST /api/auth/login', async () => {
        for (const [key, user] of Object.entries(users)) {
            auth[key] = await loginUser(user.email);
        }
        return 'real CAMS JWT access + refresh tokens';
    });

    // -----------------------------------------------------------------------
    // 2. Protocol, security, CORS, WS, invite race checks
    // -----------------------------------------------------------------------
    section('2. Protocol, security, exact-origin CORS/WS, and invite race checks');

    let aliceMsgToken = '';
    await runCheck('Human JWT structure, Ed25519 signature, TTL, scopes, and unique jti', async () => {
        const [first, second] = await Promise.all([
            mintMessagingToken(auth.alice),
            mintMessagingToken(auth.alice),
        ]);
        assertEqual(first.headers.get('cache-control'), 'no-store', 'Cache-Control');
        assertEqual(first.json.token_type, 'messaging+jwt', 'token_type');
        assertEqual(first.json.app_id, 'campusly', 'app_id');
        assertEqual(first.json.issuer, 'campusly-core-local', 'issuer');
        assertEqual(first.json.principal?.kind, 'human', 'principal.kind');
        assertEqual(first.json.principal?.sub, aliceId, 'principal.sub');
        assertEqual(first.json.http_base_url, ENGINE_HTTP, 'http_base_url');
        assertEqual(first.json.ws_url, ENGINE_WS, 'ws_url');
        assert(first.json.expires_in >= 60 && first.json.expires_in <= 600, 'expires_in out of range');

        const d1 = decodeJwt(first.json.token);
        const d2 = decodeJwt(second.json.token);
        assertEqual(d1.header.alg, 'EdDSA', 'alg');
        assertEqual(d1.header.typ, 'messaging+jwt', 'typ');
        assertEqual(d1.header.kid, KID, 'kid');
        assert(Array.isArray(d1.payload.aud) && d1.payload.aud.length === 1 && d1.payload.aud[0] === 'campusly-messaging-v1', 'aud mismatch');
        assertEqual(d1.payload.app, 'campusly', 'app');
        assertEqual(d1.payload.iss, 'campusly-core-local', 'iss');
        assertEqual(d1.payload.kind, 'human', 'kind');
        assert(UUID4_RE.test(d1.payload.sub), `sub is not UUID4: ${d1.payload.sub}`);
        assertEqual(d1.payload.sub, aliceId, 'sub === alice.id');
        const ttl = d1.payload.exp - d1.payload.iat;
        assert(ttl > 0 && ttl <= 600, `exp-iat out of range: ${ttl}`);
        assert(typeof d1.payload.jti === 'string' && d1.payload.jti.length >= 16, 'missing jti');
        assert(d1.payload.jti !== d2.payload.jti, 'jti must be unique across rapid calls');
        assert(first.json.token !== second.json.token, 'tokens must differ across rapid calls');
        const scopes = new Set(String(d1.payload.scope || '').split(/\s+/).filter(Boolean));
        for (const forbidden of FORBIDDEN_HUMAN_SCOPES) {
            assert(!scopes.has(forbidden), `human JWT must not contain ${forbidden}`);
        }
        for (const required of ['join', 'send', 'history', 'leave', 'discover', 'invites:write', 'invites:read', 'members:read']) {
            assert(scopes.has(required), `human JWT missing scope ${required}`);
        }
        assert(verifyEd25519Jwt(first.json.token, publicKeyB64), 'EdDSA signature verification failed');
        aliceMsgToken = first.json.token;
        return `alg=EdDSA typ=messaging+jwt kid=${KID} sub=${aliceId} ttl=${ttl}s jti unique`;
    });

    // Pre-check group created via Core for negative Engine checks and WS auth target.
    let precheckCid = '';
    await runCheck('Create temporary Core group for negative Engine checks', async () => {
        const res = await httpJson(`${CAMS_BASE}/api/messaging/groups`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${auth.alice.access_token}` },
            body: {
                name: 'E2E Scope Check Group',
                description: 'temporary precheck group',
                client_key: `e2e-scope-${randomBytes(3).toString('hex')}`,
            },
        });
        assertEqual(res.status, 201, 'create group status');
        precheckCid = res.json.conversation_id;
        assert(UUID4_RE.test(precheckCid), 'group conversation id must be UUID4');
        return `cid=${precheckCid}`;
    });

    await runCheck('Negative Engine scope checks with Alice human JWT', async () => {
        const authHeader = { Authorization: `Bearer ${aliceMsgToken}` };
        const createRes = await httpJson(`${ENGINE_HTTP}/v1/conversations`, {
            method: 'POST',
            headers: authHeader,
            body: {
                kind: 'group',
                visibility: 'private',
                admission: 'managed',
                members: [{ kind: 'human', sub: aliceId, role: 'manager' }],
            },
        });
        assertEqual(createRes.status, 403, 'POST /v1/conversations status');
        assertEqual(createRes.json?.error, 'scope_denied', 'POST /v1/conversations error');

        const deleteRes = await httpJson(`${ENGINE_HTTP}/v1/conversations/${precheckCid}/delete`, {
            method: 'POST',
            headers: authHeader,
        });
        assertEqual(deleteRes.status, 403, 'POST delete status');
        assertEqual(deleteRes.json?.error, 'scope_denied', 'POST delete error');

        const addRes = await httpJson(`${ENGINE_HTTP}/v1/conversations/${precheckCid}/members/add`, {
            method: 'POST',
            headers: authHeader,
            body: { kind: 'human', sub: bobId },
        });
        assertEqual(addRes.status, 403, 'POST members/add status');
        assertEqual(addRes.json?.error, 'scope_denied', 'POST members/add error');

        const joinRes = await httpJson(`${ENGINE_HTTP}/v1/conversations/${precheckCid}/join`, {
            method: 'POST',
            headers: authHeader,
        });
        assertEqual(joinRes.status, 404, 'POST join status');
        assertEqual(joinRes.json?.error, 'unavailable', 'POST join error');
        return 'provision/delete/members-add => 403 scope_denied; join => 404 unavailable';
    });

    await runCheck('Exact-origin CORS preflight allow and reject', async () => {
        const allowed = await rawHttp({
            port: 28094,
            method: 'OPTIONS',
            path: '/v1/conversations',
            headers: {
                Origin: H5_ORIGIN,
                'Access-Control-Request-Method': 'POST',
                'Access-Control-Request-Headers': 'authorization, content-type',
            },
        });
        assertEqual(allowed.status, 204, 'allowed preflight status');
        assertEqual(allowed.headers['access-control-allow-origin'], H5_ORIGIN, 'allowed ACAO');
        assert(!allowed.headers['access-control-allow-origin']?.includes('*'), 'ACAO must never be wildcard');
        const vary = String(allowed.headers.vary || '').toLowerCase();
        for (const token of ['origin', 'access-control-request-method', 'access-control-request-headers']) {
            assert(vary.includes(token), `Vary missing ${token}: ${allowed.headers.vary}`);
        }
        assert(String(allowed.headers['access-control-allow-methods'] || '').includes('GET') && String(allowed.headers['access-control-allow-methods'] || '').includes('POST'), 'allow-methods mismatch');
        assert(String(allowed.headers['access-control-allow-headers'] || '').includes('Authorization'), 'allow-headers missing Authorization');
        assertEqual(allowed.headers['access-control-max-age'], '600', 'max-age');

        const rejected = await rawHttp({
            port: 28094,
            method: 'OPTIONS',
            path: '/v1/conversations',
            headers: {
                Origin: 'https://evil.example',
                'Access-Control-Request-Method': 'POST',
                'Access-Control-Request-Headers': 'authorization, content-type',
            },
        });
        assertEqual(rejected.status, 403, 'disallowed preflight status');
        assert(rejected.headers['access-control-allow-origin'] === undefined, 'disallowed ACAO must be absent');
        assert(String(rejected.headers.vary || '').toLowerCase().includes('origin'), 'rejected Vary must include Origin');
        assert(rejected.text.includes('forbidden'), 'rejected body should mention forbidden');
        return '204/200 exact origin, 403 evil origin without ACAO';
    });

    await runCheck('WebSocket exact-origin upgrade reject and allow + ready frame', async () => {
        const bad = await wsHandshake(ENGINE_WS, { origin: 'https://evil.example' });
        assert(bad.status !== 101, `evil origin must not upgrade, got ${bad.status}`);
        assertEqual(bad.status, 403, 'evil WS upgrade status');
        if (bad.socket) bad.socket.destroy();

        const conn = await openAuthorizedWs({
            token: aliceMsgToken,
            conversationId: precheckCid,
            origin: H5_ORIGIN,
        });
        conn.close(1000);
        conn.destroy();
        return 'evil origin rejected (403); 127.0.0.1:5173 upgraded (101) + ready';
    });

    // Invite max_uses=1 concurrency & idempotency live against real CAMS + Engine.
    let raceCid = '';
    await runCheck('Invite max_uses=1 live redemption race + idempotent retry', async () => {
        const created = await httpJson(`${CAMS_BASE}/api/messaging/groups`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${auth.alice.access_token}` },
            body: {
                name: 'E2E Race Group',
                description: 'invite race check',
                client_key: `e2e-race-${randomBytes(3).toString('hex')}`,
            },
        });
        assertEqual(created.status, 201, 'race group create status');
        raceCid = created.json.conversation_id;

        const inviteRes = await httpJson(`${CAMS_BASE}/api/messaging/groups/${raceCid}/invites`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${auth.alice.access_token}` },
            body: { max_uses: 1 },
        });
        assertEqual(inviteRes.status, 200, 'create max_uses=1 invite status');
        assertEqual(inviteRes.json.max_uses, 1, 'max_uses');
        assert(/^[23456789ABCDEFGHJKMNPQRSTUVWXYZ]{12}$/.test(inviteRes.json.code), `bad invite code ${inviteRes.json.code}`);
        const code = inviteRes.json.code;

        const bobRedeem = await httpJson(`${CAMS_BASE}/api/messaging/invites/${code}/redeem`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${auth.bob.access_token}` },
        });
        assertEqual(bobRedeem.status, 200, 'Bob redeem status');
        assertEqual(bobRedeem.json.conversation_id, raceCid, 'Bob redeem conversation_id');
        assertEqual(bobRedeem.json.already_member, false, 'Bob redeem already_member');
        assertEqual(bobRedeem.json.name, 'E2E Race Group', 'Bob redeem name');

        const charlieRedeem = await httpJson(`${CAMS_BASE}/api/messaging/invites/${code}/redeem`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${auth.charlie.access_token}` },
        });
        assertEqual(charlieRedeem.status, 409, 'Charlie redeem must be 409');

        const bobRetry = await httpJson(`${CAMS_BASE}/api/messaging/invites/${code}/redeem`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${auth.bob.access_token}` },
        });
        assertEqual(bobRetry.status, 200, 'Bob retry status');
        assertEqual(bobRetry.json.already_member, true, 'Bob retry already_member');
        assertEqual(bobRetry.json.conversation_id, raceCid, 'Bob retry conversation_id');

        const detail = await httpJson(`${CAMS_BASE}/api/messaging/groups/${raceCid}`, {
            headers: { Authorization: `Bearer ${auth.alice.access_token}` },
        });
        assertEqual(detail.status, 200, 'group detail status');
        assertEqual(detail.json.active_invite?.use_count, 1, 'invite use_count');
        return `Bob 200 (false) -> Charlie 409 -> Bob retry 200 (already_member=true), code=${code}`;
    });

    await runCheck('Delete temporary precheck + race groups via Core before UI flow', async () => {
        for (const cid of [precheckCid, raceCid]) {
            const res = await httpJson(`${CAMS_BASE}/api/messaging/groups/${cid}`, {
                method: 'DELETE',
                headers: { Authorization: `Bearer ${auth.alice.access_token}` },
            });
            assertEqual(res.status, 204, `delete ${cid} status`);
        }
        const inbox = await httpJson(`${ENGINE_HTTP}/v1/conversations`, {
            headers: { Authorization: `Bearer ${aliceMsgToken}` },
        });
        assertEqual(inbox.status, 200, 'Alice engine inbox status');
        assertEqual(inbox.json.conversations.length, 0, 'Alice inbox should be empty before UI flow');
        return 'both temp groups deleted; Alice Engine inbox empty';
    });

    // -----------------------------------------------------------------------
    // 3. Real headless Chrome UI E2E
    // -----------------------------------------------------------------------
    section('3. Real headless Chrome UI E2E + screenshots (390x844 @ DPR 2)');

    await runCheck('Start H5 Vite dev server and headless Chrome CDP', async () => {
        await startVite();
        await startChrome();
        return 'Vite on 127.0.0.1:5173, Chrome headless CDP connected';
    });

    // Alice + Bob contexts authenticated with real CAMS login tokens.
    let aliceTab;
    let bobTab;
    await runCheck('Open Alice and Bob inboxes in isolated browser contexts', async () => {
        const alice = await openAuthenticatedPage(state.cdp, undefined, 'alice', auth.alice, H5_URL);
        const bob = await openAuthenticatedPage(state.cdp, undefined, 'bob', auth.bob, H5_URL);
        aliceTab = alice.page;
        bobTab = bob.page;
        for (const tab of [aliceTab, bobTab]) {
            tab.setPhase('initial-inbox');
            await tab.waitForText('Messages');
        }
        return 'Alice + Bob isolated localStorage contexts at 390x844 DPR 2';
    });

    // 01 inbox
    await runCheck('01 inbox loads live from Engine + Core', async () => {
        await aliceTab.waitForSelector('.empty-state', 10000);
        await aliceTab.waitForText('No messages yet');
        await aliceTab.screenshot('01-inbox-alice.png');
        return 'empty inbox rendered from live Engine API';
    });

    // 02 New message sheet + search Bob + click Bob
    let dmCid = '';
    await runCheck('02 New message sheet searches Bob with org and opens DM room', async () => {
        aliceTab.setPhase('new-dm');
        await aliceTab.click('.new-message-btn');
        await aliceTab.waitForSelector('.dm-search-input');
        await aliceTab.fill('.dm-search-input', 'Bob');
        await aliceTab.waitForSelector('.dm-result-row');
        const rowDebug = await aliceTab.evaluate(`[...document.querySelectorAll('.dm-result-row')].map((r) => (r.innerText || '').replace(/\\s+/g, ' ').trim())`);
        logInfo(`DM search rows: ${JSON.stringify(rowDebug)}`);
        await aliceTab.waitForExpression(
            `(() => { const row = document.querySelector('.dm-result-row'); return row && (row.innerText || '').includes('Bob Wu') && (row.innerText || '').includes('Campusly E2E Club'); })()`,
            'Bob Wu + org in search results',
            10000,
        );
        await aliceTab.screenshot('02-new-dm-sheet.png');
        await aliceTab.click('.dm-result-row');
        await waitForRoomLoaded(aliceTab, 'Bob Wu');
        dmCid = await getConversationIdFromHash(aliceTab);
        assert(UUID4_RE.test(dmCid), `DM conversation id invalid: ${dmCid}`);
        return `dmCid=${dmCid}, Bob Wu (Campusly E2E Club) shown`;
    });

    // 03 DM live send, read clears, recall live tombstone
    let dmRecalledAnchor = '';
    await runCheck('03 DM live send, Bob read clears unread, Alice recalls within 30s, Bob sees tombstone live', async () => {
        aliceTab.setPhase('dm-live');
        bobTab.setPhase('dm-live');
        const hello = 'Hi Bob! Ready for the F7.2b study session?';
        await sendMessageInRoom(aliceTab, hello);
        await aliceTab.waitForBubbleText(hello);

        // Bob's inbox refresh via full reload while Core is up.
        await bobTab.reload();
        await bobTab.waitForSelector('.inbox-page', 20000);
        await waitForInboxLoaded(bobTab);
        await bobTab.waitForSelector('.conversation-row');
        await bobTab.clickRowByChildText('.conversation-row', '.conversation-title', 'Alice Lin');
        await waitForRoomLoaded(bobTab, 'Alice Lin');
        await bobTab.waitForBubbleText(hello);

        // Engine inbox for Bob unread clears to 0 via ReadSeqSyncer flush.
        await waitFor(
            async () => {
                const bobTok = await mintMessagingToken(auth.bob);
                const inbox = await httpJson(`${ENGINE_HTTP}/v1/conversations`, {
                    headers: { Authorization: `Bearer ${bobTok.json.token}` },
                });
                const dm = inbox.json?.conversations?.find((c) => c.id === dmCid);
                return dm && dm.unread_count === 0 && dm.read_seq === dm.last_seq;
            },
            'Bob DM unread_count clears to 0',
            { timeoutMs: 15000, intervalMs: 300 },
        );

        const oops = 'Oops secret draft';
        await sendMessageInRoom(aliceTab, oops);
        await bobTab.waitForBubbleText(oops);
        dmRecalledAnchor = await recallMessageInPage(aliceTab, oops);
        await bobTab.waitForRecalledInAnchor(dmRecalledAnchor, 15000);
        await bobTab.waitForNoToast(4000);
        await bobTab.screenshot('03-dm-room-live.png');
        return `DM ${dmCid} live message + recall tombstone in Bob room, unread=0`;
    });

    // Navigate Alice back to inbox then create group.
    let groupCid = '';
    const groupName = 'F7.2b Live Study Group';
    const groupDescription = 'Live integration test group';
    await runCheck('04 create-group page hides activity linking in api mode and creates live group', async () => {
        aliceTab.setPhase('create-group');
        await clickFirstBackButton(aliceTab);
        await waitForInboxLoaded(aliceTab);
        await aliceTab.waitForSelector('.conversation-row');
        await aliceTab.click('.new-group-btn');
        await aliceTab.waitForSelector('.create-page');
        await aliceTab.waitForText('New group');
        const hasActivityLinking = await aliceTab.evaluate(
            `Boolean(document.querySelector('.activity-option')) || (document.body.innerText || '').includes('Link activities')`,
        );
        assert(!hasActivityLinking, 'activity linking must be hidden in api mode');
        await aliceTab.fill('.text-input', groupName);
        await aliceTab.fill('.text-area', groupDescription);
        await aliceTab.waitForExpression(
            `(() => { const btn = document.querySelector('.create-btn'); return btn && !btn.disabled && (btn.innerText || '').includes('Create group'); })()`,
            'Create group button enabled',
            5000,
        );
        await aliceTab.screenshot('04-create-group.png');
        await aliceTab.click('.create-btn');
        await waitForRoomLoaded(aliceTab, groupName);
        groupCid = await getConversationIdFromHash(aliceTab);
        assert(UUID4_RE.test(groupCid), `group cid invalid: ${groupCid}`);
        return `cid=${groupCid}, activity linking hidden`;
    });

    // 05 sequence part A: group info manager read-only + rotate invite max_uses=2.
    let inviteCode = '';
    await runCheck('05a Group info read-only name/description and manager invite rotate max_uses=2', async () => {
        aliceTab.setPhase('group-info-manager');
        await aliceTab.click('.more-btn');
        await aliceTab.waitForSelector('.info-page');
        await aliceTab.waitForExpression(
            `(() => { const name = document.querySelector('.hero-name'); const desc = document.querySelector('.hero-description'); return name && (name.innerText || '').includes(${JSON.stringify(groupName)}) && desc && (desc.innerText || '').includes(${JSON.stringify(groupDescription)}); })()`,
            'group info hero name + description',
            10000,
        );
        const editableCount = await aliceTab.evaluate(
            `document.querySelectorAll('.info-page input, .info-page textarea, .info-page [contenteditable="true"]').length`,
        );
        assertEqual(editableCount, 0, 'group name/description must be read-only (no inputs/textareas)');

        await aliceTab.click('.invite-btn');
        await aliceTab.waitForSelector('.invite-code-value');
        const firstCode = await aliceTab.evaluate(
            `(document.querySelector('.invite-code-value').innerText || '').trim()`,
        );
        assert(/^[23456789ABCDEFGHJKMNPQRSTUVWXYZ]{12}$/.test(firstCode), `initial invite code invalid: ${firstCode}`);
        const initialMeta = await aliceTab.evaluate(
            `(document.querySelector('.invite-code-meta').innerText || '').trim()`,
        );
        assert(initialMeta.includes('unlimited'), `expected unlimited default invite, got ${initialMeta}`);

        await aliceTab.fill('.invite-manage-input', '2');
        await aliceTab.click('.invite-generate-btn');
        await aliceTab.waitForExpression(
            `(() => {
                const codeEl = document.querySelector('.invite-code-value');
                const metaEl = document.querySelector('.invite-code-meta');
                if (!codeEl || !metaEl) return false;
                const code = (codeEl.innerText || '').trim();
                const meta = (metaEl.innerText || '').trim();
                return code.length === 12 && code !== ${JSON.stringify(firstCode)} && meta.includes('0 of 2 uses');
            })()`,
            'rotated invite code with 0 of 2 uses',
            10000,
        );
        inviteCode = await aliceTab.evaluate(
            `(document.querySelector('.invite-code-value').innerText || '').trim()`,
        );
        const previewApi = await httpJson(`${CAMS_BASE}/api/messaging/invites/${inviteCode}`, {
            headers: { Authorization: `Bearer ${auth.bob.access_token}` },
        });
        logInfo(`invite preview API: ${previewApi.status} ${JSON.stringify(previewApi.json)}`);
        assertEqual(previewApi.status, 200, 'preview API status');
        assertEqual(previewApi.json.group_name, groupName, 'preview API group_name');
        assertEqual(previewApi.json.member_count, 1, 'preview API member_count');
        assert(
            Array.isArray(previewApi.json.manager_names) && previewApi.json.manager_names.includes('Alice Lin'),
            `preview API manager_names missing Alice Lin: ${JSON.stringify(previewApi.json.manager_names)}`,
        );
        // Close the invite sheet to continue.
        await aliceTab.evaluate(`(() => { const btn = document.querySelector('.chat-sheet__close'); if (btn) btn.click(); return true; })()`);
        await aliceTab.waitForNoSelector('.chat-sheet__close', 5000);
        return `invite ${inviteCode} max_uses=2, name/description read-only`;
    });

    // 06 Bob join preview + redeem
    await runCheck('06 Bob join preview page live + Join group lands in live room', async () => {
        bobTab.setPhase('join-preview');
        const joinUrl = `${H5_ORIGIN}/#/modules/chat/pages/join?token=${encodeURIComponent(inviteCode)}`;
        await bobTab.navigate(joinUrl);
        await bobTab.waitForSelector('.join-card', 20000);
        await bobTab.waitForText(groupName, 15000);
        await bobTab.waitForExpression(
            `(() => {
                const name = document.querySelector('.join-name');
                const desc = document.querySelector('.join-description');
                const leaders = document.querySelector('.join-leaders-value');
                const label = document.querySelector('.join-leaders-label');
                const btn = document.querySelector('.join-btn');
                const text = (el) => (el ? (el.innerText || el.textContent || '') : '');
                return name && text(name).includes(${JSON.stringify(groupName)}) &&
                    desc && text(desc).includes(${JSON.stringify(groupDescription)}) &&
                    leaders && text(leaders).includes('Alice Lin') &&
                    label && (label.textContent || '').trim() === 'Led by' &&
                    btn && !btn.disabled;
            })()`,
            'join preview loaded with Led by Alice Lin',
            10000,
        );
        const previewText = await bobTab.evaluate(`document.body.innerText`);
        assert(!previewText.includes('Demo invite links'), 'demo hints must be hidden in api mode');
        assert(!previewText.includes('0 activities'), 'api-mode join preview must not show 0 activities statistic');
        await bobTab.screenshot('06-join-preview-redeem.png');
        await bobTab.click('.join-btn');
        await waitForRoomLoaded(bobTab, groupName);
        const bobGroupCid = await getConversationIdFromHash(bobTab);
        assertEqual(bobGroupCid, groupCid, 'Bob joined conversation id');
        return `preview + redeem -> room ${groupCid}`;
    });

    // 05 sequence part B: refresh group info after Bob joined, promote Bob, verify invite use count 1 of 2, capture 05.
    await runCheck('05b Promote Bob to leader in group-info and verify active invite shows 1 of 2 uses', async () => {
        aliceTab.setPhase('group-info-manager');
        // Return to room then reopen fresh group-info page.
        await clickFirstBackButton(aliceTab);
        await waitForRoomLoaded(aliceTab, groupName);
        await aliceTab.click('.more-btn');
        await aliceTab.waitForSelector('.info-page');
        await aliceTab.waitForExpression(
            `(() => [...document.querySelectorAll('.member-row')].some((row) => (row.innerText || '').includes('Bob Wu')))()`,
            'Bob Wu member row after join',
            15000,
        );
        const beforeLeaderBadge = await aliceTab.evaluate(
            `(() => { const rows = [...document.querySelectorAll('.member-row')]; const bob = rows.find((r) => (r.innerText || '').includes('Bob Wu')); return Boolean(bob && bob.querySelector('.leader-badge')); })()`,
        );
        assert(!beforeLeaderBadge, 'Bob should be member before promotion');
        await aliceTab.clickByText('.section-action', 'Add leader');
        await aliceTab.waitForSelector('.leader-picker-row');
        await aliceTab.clickRowByChildText('.leader-picker-row', '.leader-picker-name', 'Bob Wu');
        await aliceTab.waitForExpression(
            `(() => { const rows = [...document.querySelectorAll('.member-row')]; const bob = rows.find((r) => (r.innerText || '').includes('Bob Wu')); return Boolean(bob && bob.querySelector('.leader-badge')); })()`,
            'Bob Wu promoted to Leader',
            15000,
        );
        const memberCount = await aliceTab.evaluate(`document.querySelectorAll('.member-row').length`);
        assertEqual(memberCount, 2, 'group-info member rows count');

        // Verify active invite remains visible with use_count=1 of 2.
        await aliceTab.click('.invite-btn');
        await aliceTab.waitForSelector('.invite-code-value');
        await aliceTab.waitForExpression(
            `(() => { const code = (document.querySelector('.invite-code-value')?.innerText || '').trim(); const meta = (document.querySelector('.invite-code-meta')?.innerText || '').trim(); return code === ${JSON.stringify(inviteCode)} && meta.includes('1 of 2 uses'); })()`,
            'invite code with 1 of 2 uses',
            10000,
        );
        await aliceTab.waitForNoToast(4000);
        await aliceTab.waitForExpression(
            `(() => { const rows = [...document.querySelectorAll('.member-row')]; const bob = rows.find((r) => (r.innerText || '').includes('Bob Wu')); return Boolean(bob && bob.querySelector('.leader-badge')); })()`,
            'Bob leader badge settled',
            5000,
        );
        await aliceTab.screenshot('05-group-info-manager.png');
        // Extra screenshot of group info members page without sheet.
        await aliceTab.evaluate(`(() => { const btn = document.querySelector('.chat-sheet__close'); if (btn) btn.click(); return true; })()`);
        await aliceTab.waitForNoSelector('.chat-sheet__close', 5000);
        await aliceTab.waitForNoToast(4000);
        await aliceTab.screenshot('05b-group-info-members.png');
        return 'Bob is Leader; members=2; invite 1 of 2 uses';
    });

    // 07 group live messages, reply, mention, recall tombstone
    let groupRecallAnchor = '';
    await runCheck('07 Group room live messages, reply quote, @mention highlight, recall tombstone', async () => {
        aliceTab.setPhase('group-live');
        bobTab.setPhase('group-live');
        await clickFirstBackButton(aliceTab);
        await waitForRoomLoaded(aliceTab, groupName);

        const kickoff = 'Kickoff at 19:00 everyone';
        await sendMessageInRoom(aliceTab, kickoff);
        await bobTab.waitForBubbleText(kickoff);

        // Bob replies to Alice's message.
        await longPressAndSelectAction(bobTab, kickoff, 'Reply');
        await bobTab.waitForSelector('.reply-bar');
        await sendMessageInRoom(bobTab, 'Count me in!');
        await aliceTab.waitForBubbleText('Count me in!');
        await aliceTab.waitForExpression(
            `(() => [...document.querySelectorAll('.message-anchor')].some((a) => { const bubble = a.querySelector('.bubble-text'); const quoted = a.querySelector('.quoted-text'); return bubble && (bubble.innerText || '').includes('Count me in!') && quoted && (quoted.innerText || '').includes(${JSON.stringify(kickoff)}); }))()`,
            'Alice sees quoted reply from Bob',
            15000,
        );

        // Alice replies to Bob with an @mention.
        await longPressAndSelectAction(aliceTab, 'Count me in!', 'Reply');
        await aliceTab.waitForSelector('.reply-bar');
        const mentionMsg = '@Bob Wu bring your notes please';
        await sendMessageInRoom(aliceTab, mentionMsg);
        await bobTab.waitForBubbleText('bring your notes please');
        await bobTab.waitForExpression(
            `(() => [...document.querySelectorAll('.message-anchor')].some((a) => { const bubble = a.querySelector('.bubble-text'); const quoted = a.querySelector('.quoted-text'); const mention = a.querySelector('.mention-text'); return bubble && (bubble.innerText || '').includes('bring your notes please') && quoted && (quoted.innerText || '').includes('Count me in!') && mention && (mention.innerText || '').includes('@Bob Wu'); }))()`,
            'Bob sees reply quote + highlighted @Bob Wu mention',
            15000,
        );

        // Alice sends then recalls a message.
        const temp = 'Temporary mistake to recall in group';
        await sendMessageInRoom(aliceTab, temp);
        await bobTab.waitForBubbleText(temp);
        groupRecallAnchor = await recallMessageInPage(aliceTab, temp);
        await bobTab.waitForRecalledInAnchor(groupRecallAnchor, 15000);
        await bobTab.waitForNoToast(4000);
        await aliceTab.waitForNoToast(4000);
        // Ensure Bob's viewport shows the full recent thread including quote, mention, tombstone.
        await bobTab.evaluate(`(() => { const scroller = document.querySelector('.message-scroll .uni-scroll-view') || document.querySelector('.message-scroll'); if (scroller) scroller.scrollTop = scroller.scrollHeight; return scroller ? scroller.scrollTop : -1; })()`);
        await bobTab.waitForExpression(
            `(() => { const text = document.body.innerText; return text.includes('Kickoff at 19:00 everyone') && text.includes('bring your notes please') && text.includes('Message recalled') && Boolean(document.querySelector('.mention-text')); })()`,
            'group thread visible in Bob room',
            5000,
        );
        await bobTab.screenshot('07-group-room-live-recall.png');
        return `reply quote + @mention + tombstone (anchor ${groupRecallAnchor}) in Bob room`;
    });

    // Read receipts settle before outage.
    await runCheck('Read receipts settle to unread=0 for Alice and Bob before outage', async () => {
        const aliceTok = await mintMessagingToken(auth.alice);
        const bobTok = await mintMessagingToken(auth.bob);
        await waitFor(
            async () => {
                const [aInbox, bInbox] = await Promise.all([
                    httpJson(`${ENGINE_HTTP}/v1/conversations`, {
                        headers: { Authorization: `Bearer ${aliceTok.json.token}` },
                    }),
                    httpJson(`${ENGINE_HTTP}/v1/conversations`, {
                        headers: { Authorization: `Bearer ${bobTok.json.token}` },
                    }),
                ]);
                const aGroup = aInbox.json?.conversations?.find((c) => c.id === groupCid);
                const bGroup = bInbox.json?.conversations?.find((c) => c.id === groupCid);
                const aDm = aInbox.json?.conversations?.find((c) => c.id === dmCid);
                const bDm = bInbox.json?.conversations?.find((c) => c.id === dmCid);
                return (
                    aGroup && aGroup.unread_count === 0 && aGroup.read_seq === aGroup.last_seq &&
                    bGroup && bGroup.unread_count === 0 && bGroup.read_seq === bGroup.last_seq &&
                    aDm && aDm.unread_count === 0 &&
                    bDm && bDm.unread_count === 0
                );
            },
            'Alice/Bob read_seq === last_seq on DM + group',
            { timeoutMs: 20000, intervalMs: 300 },
        );
        return 'markRead flushed for both members';
    });

    // -----------------------------------------------------------------------
    // 08 Core outage continuity
    // -----------------------------------------------------------------------
    await runCheck('08 Core outage: stop CAMS, verify continuity in both tabs, navigate to cached inbox, restart CAMS', async () => {
        aliceTab.setPhase('outage');
        bobTab.setPhase('outage');
        const outageStart = { uncaughtAlice: aliceTab.uncaught.length, uncaughtBob: bobTab.uncaught.length };

        // Capture fresh messaging JWTs for read-receipt polling after Core goes down.
        const aliceAvailTok = (await mintMessagingToken(auth.alice)).json.token;
        const bobAvailTok = (await mintMessagingToken(auth.bob)).json.token;

        camsComposeExpectOk(['stop', 'backend'], { timeoutMs: 60000 });
        await waitFor(
            async () => {
                try {
                    const res = await fetch(`${CAMS_BASE}/api/messaging/token`, {
                        method: 'POST',
                        signal: AbortSignal.timeout(1500),
                    });
                    return false; // any HTTP answer means still up
                } catch {
                    return true;
                }
            },
            'CAMS backend port 18000 refusing connection',
            { timeoutMs: 15000, intervalMs: 250 },
        );
        let tokenRefused = false;
        try {
            await fetch(`${CAMS_BASE}/api/messaging/token`, { method: 'POST', signal: AbortSignal.timeout(1500) });
        } catch {
            tokenRefused = true;
        }
        assert(tokenRefused, 'expected /api/messaging/token to refuse connection during outage');

        // Alice sends; Bob receives live via WS while Core is down.
        await sendMessageInRoom(aliceTab, 'Offline message from Alice');
        await bobTab.waitForBubbleText('Offline message from Alice', 15000);

        // Bob sends; Alice receives live.
        await sendMessageInRoom(bobTab, 'Offline reply from Bob');
        await aliceTab.waitForBubbleText('Offline reply from Bob', 15000);

        // Alice sends + recalls within 30s; Bob sees tombstone live via message.redacted.v1.
        const offlineOops = 'Offline recall candidate';
        await sendMessageInRoom(aliceTab, offlineOops);
        await bobTab.waitForBubbleText(offlineOops, 15000);
        const offlineRecallAnchor = await recallMessageInPage(aliceTab, offlineOops);
        await bobTab.waitForRecalledInAnchor(offlineRecallAnchor, 15000);

        // Final offline message proves inbox listing refreshes from Engine while Core is down.
        await sendMessageInRoom(bobTab, 'Offline final note from Bob');
        await aliceTab.waitForBubbleText('Offline final note from Bob', 15000);

        // markRead still works directly to Engine.
        await waitFor(
            async () => {
                const [aInbox, bInbox] = await Promise.all([
                    httpJson(`${ENGINE_HTTP}/v1/conversations`, {
                        headers: { Authorization: `Bearer ${aliceAvailTok}` },
                    }),
                    httpJson(`${ENGINE_HTTP}/v1/conversations`, {
                        headers: { Authorization: `Bearer ${bobAvailTok}` },
                    }),
                ]);
                const aGroup = aInbox.json?.conversations?.find((c) => c.id === groupCid);
                const bGroup = bInbox.json?.conversations?.find((c) => c.id === groupCid);
                return (
                    aGroup && aGroup.unread_count === 0 && aGroup.read_seq === aGroup.last_seq &&
                    bGroup && bGroup.unread_count === 0 && bGroup.read_seq === bGroup.last_seq
                );
            },
            'markRead success during Core outage (Alice + Bob)',
            { timeoutMs: 15000, intervalMs: 300 },
        );

        // Extra screenshot: live room while Core is down (messages + tombstones).
        await bobTab.waitForNoToast(2000);
        await bobTab.screenshot('08b-core-outage-room.png');

        // Navigate back to inbox.vue (SPA route navigation, same JS runtime) in BOTH tabs
        // with cached names preserved, and verify Alice's group room WebSocket closes on exit
        // (confirming balanced ref-counting even after multiple onShow round-trips to group-info).
        const aliceEngineWsIds = aliceTab.wsEvents
            .filter((e) => e.type === 'created' && e.url.includes(':28096') && e.requestId)
            .map((e) => e.requestId);
        const aliceActiveWsId = aliceEngineWsIds[aliceEngineWsIds.length - 1] || '';
        await aliceTab.navigate(H5_URL);
        await waitForInboxLoaded(aliceTab);
        if (aliceActiveWsId) {
            await waitFor(
                () =>
                    aliceTab.wsEvents.some(
                        (e) => e.type === 'closed' && e.requestId === aliceActiveWsId,
                    ),
                `Alice room WS ${aliceActiveWsId} closed after leaving room to inbox`,
                { timeoutMs: 10000, intervalMs: 150 },
            );
        }
        await aliceTab.waitForExpression(
            `(() => {
                const rows = [...document.querySelectorAll('.conversation-row')];
                const titles = rows.map((r) => (r.querySelector('.conversation-title')?.innerText || '').trim());
                const groupRow = rows.find((r) => (r.querySelector('.conversation-title')?.innerText || '').trim() === ${JSON.stringify(groupName)});
                const preview = groupRow ? (groupRow.querySelector('.conversation-preview')?.innerText || '') : '';
                return titles.includes(${JSON.stringify(groupName)}) && titles.includes('Bob Wu') && preview.includes('Offline final note from Bob') && !titles.includes('Group') && !titles.includes('Member') && !titles.includes('Direct message');
            })()`,
            'Alice inbox cached group/peer names + fresh preview during outage',
            15000,
        );
        await bobTab.navigate(H5_URL);
        await waitForInboxLoaded(bobTab);
        await bobTab.waitForExpression(
            `(() => {
                const rows = [...document.querySelectorAll('.conversation-row')];
                const titles = rows.map((r) => (r.querySelector('.conversation-title')?.innerText || '').trim());
                const groupRow = rows.find((r) => (r.querySelector('.conversation-title')?.innerText || '').trim() === ${JSON.stringify(groupName)});
                const preview = groupRow ? (groupRow.querySelector('.conversation-preview')?.innerText || '') : '';
                return titles.includes(${JSON.stringify(groupName)}) && titles.includes('Alice Lin') && preview.includes('Offline final note from Bob') && !titles.includes('Group') && !titles.includes('Member') && !titles.includes('Direct message');
            })()`,
            'Bob inbox cached group/peer names + fresh preview during outage',
            15000,
        );
        const bobPreview = await bobTab.evaluate(
            `(() => [...document.querySelectorAll('.conversation-row')].map((r) => (r.innerText || '').replace(/\\s+/g, ' ').trim()))()`,
        );
        logInfo(`Bob inbox rows during outage: ${JSON.stringify(bobPreview)}`);
        await bobTab.screenshot('08-core-outage-continuity.png');

        // Uncaught JS exceptions must not increase during outage; network failures only against Core :18000.
        const newAliceUncaught = aliceTab.uncaught.slice(outageStart.uncaughtAlice);
        const newBobUncaught = bobTab.uncaught.slice(outageStart.uncaughtBob);
        assert(newAliceUncaught.length === 0, `Alice uncaught during outage: ${JSON.stringify(newAliceUncaught)}`);
        assert(newBobUncaught.length === 0, `Bob uncaught during outage: ${JSON.stringify(newBobUncaught)}`);
        const unexpectedFailures = [...aliceTab.networkFailures, ...bobTab.networkFailures].filter(
            (f) => f.phase === 'outage' && !f.url.startsWith(CAMS_BASE) && !f.url.startsWith('http://127.0.0.1:18000'),
        );
        assert(
            unexpectedFailures.length === 0,
            `unexpected network failures during outage: ${JSON.stringify(unexpectedFailures)}`,
        );

        // Restart CAMS backend and verify token endpoint works again.
        camsComposeExpectOk(['start', 'backend'], { timeoutMs: 60000 });
        await waitFor(
            async () => {
                try {
                    const res = await fetch(`${CAMS_BASE}/`, { signal: AbortSignal.timeout(2000) });
                    return res.ok;
                } catch {
                    return false;
                }
            },
            'CAMS backend restarted',
            { timeoutMs: 60000, intervalMs: 400 },
        );
        const afterToken = await mintMessagingToken(auth.alice);
        assert(afterToken.status === 200 && afterToken.json.token, 'token endpoint did not recover');
        assert(decodeJwt(afterToken.json.token).payload.sub === aliceId, 'recovered token sub mismatch');
        return 'send/recv/recall/markRead + in-session cached inbox navigation work offline; CAMS token recovered';
    });

    // -----------------------------------------------------------------------
    // 09 Deletion and logout isolation
    // -----------------------------------------------------------------------
    await runCheck('09a Non-manager delete returns 403; manager Alice deletes group via Core; Bob live socket closes 4403 and room disappears from inbox', async () => {
        aliceTab.setPhase('delete-group');
        bobTab.setPhase('delete-group');

        // Add Charlie as a non-manager member through the still-active max_uses=2 invite.
        const charlieRedeem = await httpJson(`${CAMS_BASE}/api/messaging/invites/${inviteCode}/redeem`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${auth.charlie.access_token}` },
        });
        assertEqual(charlieRedeem.status, 200, 'Charlie second use of max_uses=2 invite');
        assertEqual(charlieRedeem.json.conversation_id, groupCid, 'Charlie joined live group');
        assertEqual(charlieRedeem.json.already_member, false, 'Charlie already_member');

        const nonManagerDelete = await httpJson(`${CAMS_BASE}/api/messaging/groups/${groupCid}`, {
            method: 'DELETE',
            headers: { Authorization: `Bearer ${auth.charlie.access_token}` },
        });
        assertEqual(nonManagerDelete.status, 403, 'non-manager delete status');
        assert(
            String(nonManagerDelete.json?.message || '').includes('Only group managers'),
            `unexpected 403 body: ${nonManagerDelete.text}`,
        );

        // Bob opens the group room so his live browser WebSocket is active.
        // Snapshot WS events before entering so we verify closure of THIS specific socket.
        bobTab.setPhase('delete-group-bob-room');
        const wsCreatedBaseline = bobTab.wsEvents.filter((e) => e.type === 'created').length;
        await bobTab.clickRowByChildText('.conversation-row', '.conversation-title', groupName);
        await waitForRoomLoaded(bobTab, groupName);
        let targetBobWsRequestId = '';
        await waitFor(
            () => {
                const created = bobTab.wsEvents
                    .filter((e) => e.type === 'created')
                    .slice(wsCreatedBaseline)
                    .find((e) => e.url.includes(':28096') && e.requestId);
                if (!created) return false;
                targetBobWsRequestId = created.requestId;
                return true;
            },
            'Bob browser WS created for group room',
            { timeoutMs: 10000, intervalMs: 100 },
        );
        logInfo(`Bob active group room WS requestId=${targetBobWsRequestId}`);

        // Also open a raw Bob WS over Engine (allowed Origin) to observe exact 4403 close code.
        const bobMsgToken = (await mintMessagingToken(auth.bob)).json.token;
        const bobRawWs = await openAuthorizedWs({
            token: bobMsgToken,
            conversationId: groupCid,
            origin: H5_ORIGIN,
        });

        // Cold inbox reload for Alice must not show "0 members" for an unopened
        // group room while Core is back up (inbox member count cache is cold).
        aliceTab.setPhase('delete-group-alice');
        await aliceTab.reload();
        await aliceTab.waitForSelector('.inbox-page', 20000);
        await waitForInboxLoaded(aliceTab);
        await aliceTab.waitForExpression(
            `(() => {
                const rows = [...document.querySelectorAll('.conversation-row')];
                const groupRow = rows.find((r) => (r.querySelector('.conversation-title')?.innerText || '').trim() === ${JSON.stringify(groupName)});
                if (!groupRow) return false;
                const meta = (groupRow.querySelector('.conversation-meta')?.innerText || '').trim();
                return meta === 'Group chat' && !meta.includes('0 members');
            })()`,
            'cold inbox group row shows Group chat (no 0 members)',
            15000,
        );

        // Alice opens the group room, then group info, then deletes.
        await aliceTab.clickRowByChildText('.conversation-row', '.conversation-title', groupName);
        await waitForRoomLoaded(aliceTab, groupName);
        await aliceTab.click('.more-btn');
        await aliceTab.waitForSelector('.info-page');
        await aliceTab.waitForSelector('.danger-label--delete');
        await aliceTab.evaluate(`(() => { const label = document.querySelector('.danger-label--delete'); const row = label.closest('.danger-row'); row.click(); return true; })()`);
        await aliceTab.waitForSelector('.uni-modal');
        await aliceTab.waitForText('Delete this group?');
        await aliceTab.click('.uni-modal__btn_primary');

        // Raw Bob WS must close with code 4403.
        let closeFrame = null;
        const closeDeadline = Date.now() + 25000;
        while (Date.now() < closeDeadline) {
            const frame = await bobRawWs.nextFrame(Math.max(1000, closeDeadline - Date.now()));
            if (frame.type === 'close') {
                closeFrame = frame;
                break;
            }
            if (frame.type === 'closed') break;
        }
        bobRawWs.destroy();
        assert(closeFrame && closeFrame.type === 'close', `Bob raw WS did not receive close frame (got ${JSON.stringify(closeFrame)})`);
        assertEqual(closeFrame.code, 4403, 'Bob raw WS close code');
        assertEqual(closeFrame.reason, 'not authorized', 'Bob raw WS close reason');

        // Bob's exact live browser WebSocket for this group room must close too,
        // and the terminal banner (M3) must surface in Bob's room UI.
        await waitFor(
            () =>
                bobTab.wsEvents.some(
                    (e) => e.type === 'closed' && e.requestId === targetBobWsRequestId,
                ),
            `Bob browser WS ${targetBobWsRequestId} closed after group deletion`,
            { timeoutMs: 25000, intervalMs: 200 },
        );
        await bobTab.waitForExpression(
            `(() => {
                const banner = document.querySelector('.degraded-banner');
                const text = (banner?.innerText || banner?.textContent || '').trim();
                return Boolean(banner && text.length > 0 && !text.includes('syncing via polling'));
            })()`,
            'Bob terminal room-error banner shown after group deletion',
            10000,
        );
        const bobTerminalText = await bobTab.evaluate(
            `(document.querySelector('.degraded-banner')?.innerText || '').trim()`,
        );
        logInfo(`Bob terminal banner after group delete: ${JSON.stringify(bobTerminalText)}`);

        // Alice lands in inbox with the group gone.
        await waitForInboxLoaded(aliceTab);
        await aliceTab.waitForExpression(
            `(() => { const titles = [...document.querySelectorAll('.conversation-title')].map((el) => (el.innerText || el.textContent || '').trim()); return !titles.includes(${JSON.stringify(groupName)}) && titles.includes('Bob Wu'); })()`,
            'Alice inbox group removed (DM remains)',
            15000,
        );

        // Bob navigates back to inbox; group must disappear while DM remains.
        await bobTab.navigate(H5_URL);
        await waitForInboxLoaded(bobTab);
        await bobTab.waitForExpression(
            `(() => { const titles = [...document.querySelectorAll('.conversation-title')].map((el) => (el.innerText || el.textContent || '').trim()); return !titles.includes(${JSON.stringify(groupName)}) && titles.includes('Alice Lin'); })()`,
            'Bob inbox group removed (DM remains)',
            15000,
        );
        await bobTab.screenshot('09a-group-deleted-bob-inbox.png');

        // Core group detail now 404; Engine inbox no group for Alice/Bob.
        const detailAfter = await httpJson(`${CAMS_BASE}/api/messaging/groups/${groupCid}`, {
            headers: { Authorization: `Bearer ${auth.alice.access_token}` },
        });
        assertEqual(detailAfter.status, 404, 'deleted group detail status');
        assert(
            bobTab.wsEvents.some(
                (e) => e.type === 'closed' && e.requestId === targetBobWsRequestId,
            ),
            `Bob browser WS ${targetBobWsRequestId} close not observed`,
        );
        return 'Charlie 403; Alice 204; Bob raw WS 4403 ("not authorized"); Bob exact browser WS closed + terminal banner; group gone from inboxes';
    });

    await runCheck('09b Logout sweeps Alice messaging storage; Charlie login in same context sees zero Alice rooms/cursors/cache', async () => {
        aliceTab.setPhase('logout-isolation');
        const beforeStorage = await getStorageDump(aliceTab);
        const aliceCursorBefore = Object.keys(beforeStorage).filter((k) => k.startsWith(`msg:v1:${aliceId}:`));
        const aliceCacheKey = `cams.chat.cache.v1:${aliceId}`;
        assert(aliceCursorBefore.length > 0, `expected Alice cursor keys before logout, got ${JSON.stringify(Object.keys(beforeStorage))}`);
        assert(Object.prototype.hasOwnProperty.call(beforeStorage, aliceCacheKey), `expected ${aliceCacheKey} before logout`);
        assert(Object.prototype.hasOwnProperty.call(beforeStorage, 'cams.auth.tokens'), 'expected auth session before logout');

        // Trigger the real app logout path (auth store) in Alice's browser context.
        const logoutResult = await aliceTab.evaluate(`(async () => {
            const resources = performance.getEntriesByType('resource').map((e) => e.name);
            const url = resources.find((n) => n.includes('/src/app/store/auth.store.ts')) || '/src/app/store/auth.store.ts';
            const mod = await import(url);
            const store = mod.useAuthStore();
            store.logout();
            return { url, storageKeys: Object.keys(localStorage) };
        })()`);
        logInfo(`logout via ${logoutResult.url}`);

        await aliceTab.waitForExpression(
            `!localStorage.getItem('cams.auth.tokens')`,
            'auth tokens cleared after logout',
            5000,
        );
        const afterLogoutStorage = await getStorageDump(aliceTab);
        const leftoverCursors = Object.keys(afterLogoutStorage).filter((k) => k.startsWith(`msg:v1:${aliceId}:`));
        assert(leftoverCursors.length === 0, `Alice cursor keys survived logout: ${JSON.stringify(leftoverCursors)}`);
        assert(!Object.prototype.hasOwnProperty.call(afterLogoutStorage, aliceCacheKey), 'Alice chat cache key survived logout');

        // Log Charlie in through the real login form in the SAME browser context.
        bobTab.setPhase('post-delete');
        const loginUrl = `${H5_ORIGIN}/#/modules/auth/pages/login?returnUrl=${encodeURIComponent('/modules/chat/pages/inbox')}`;
        await aliceTab.navigate(loginUrl);
        await loginViaForm(aliceTab, users.charlie.studentId, USER_PASSWORD);
        await aliceTab.waitForExpression(`location.hash.includes('/modules/chat/pages/inbox')`, 'redirect to inbox after Charlie login', 20000);
        await waitForInboxLoaded(aliceTab);
        await aliceTab.waitForSelector('.empty-state', 15000);
        const charlieInboxText = await aliceTab.evaluate(`document.body.innerText`);
        assert(charlieInboxText.includes('No messages yet'), 'Charlie inbox should be empty');
        assert(!charlieInboxText.includes(groupName), 'Charlie must not see Alice group title');
        assert(!charlieInboxText.includes('Alice Lin'), 'Charlie must not see Alice DM');
        assert(!charlieInboxText.includes('Bob Wu'), 'Charlie must not see Bob DM');

        const charlieStorage = await getStorageDump(aliceTab);
        const aliceLeaks = Object.keys(charlieStorage).filter(
            (k) => k.startsWith(`msg:v1:${aliceId}:`) || k === aliceCacheKey,
        );
        assert(aliceLeaks.length === 0, `Alice storage leaked into Charlie context: ${JSON.stringify(aliceLeaks)}`);
        for (const value of Object.values(charlieStorage)) {
            if (typeof value === 'string' && value.includes(groupName)) {
                throw new Error('Alice cached group title leaked into Charlie storage');
            }
        }
        const charlieTokenEntry = charlieStorage['cams.auth.tokens'];
        if (charlieTokenEntry) {
            const parsed = JSON.parse(charlieTokenEntry);
            const accessToken = parsed?.data?.accessToken || parsed?.accessToken;
            if (accessToken) {
                const charliePayload = decodeJwt(accessToken).payload;
                assertEqual(charliePayload.sub, charlieId, 'active session must be Charlie');
            }
        }
        await aliceTab.screenshot('09-group-delete-and-logout-isolation.png');
        return `swept ${aliceCursorBefore.length} cursor key(s) + cache; Charlie inbox empty, no leaks`;
    });

    // -----------------------------------------------------------------------
    // 4. Browser error audit
    // -----------------------------------------------------------------------
    section('4. Browser console/network audit');
    await runCheck('Zero uncaught JS exceptions across all pages and phases', async () => {
        const allUncaught = state.pageDrivers.flatMap((p) => p.uncaught.map((u) => ({ page: p.name, ...u })));
        assert(allUncaught.length === 0, `uncaught exceptions: ${JSON.stringify(allUncaught, null, 2)}`);
        return `${state.pageDrivers.length} page contexts watched`;
    });
    await runCheck('Unexpected browser HTTP, console, and network errors audit', async () => {
        const httpErrors = state.pageDrivers.flatMap((p) =>
            p.httpErrors.map((e) => ({ page: p.name, ...e })),
        );
        const unexpectedHttp = httpErrors.filter(
            (e) => !(e.phase === 'outage' && e.url.startsWith(CAMS_BASE)),
        );
        const consoleErrors = state.pageDrivers.flatMap((p) =>
            [...p.consoleErrors, ...p.logErrors].map((e) => ({ page: p.name, ...e })),
        );
        const unexpectedConsoleErrors = consoleErrors.filter(
            (e) =>
                !(e.phase === 'outage' && (e.text || '').includes('127.0.0.1:18000')) &&
                !/webpushr/i.test(`${e.text || ''} ${e.url || ''}`),
        );
        const warningsCount = state.pageDrivers.reduce(
            (sum, p) => sum + p.consoleWarnings.length,
            0,
        );
        const nonCoreFailures = state.pageDrivers.flatMap((p) =>
            p.networkFailures
                .filter(
                    (f) =>
                        !f.canceled &&
                        !(f.phase === 'outage' && f.url.startsWith(CAMS_BASE)) &&
                        !(f.errorText || '').includes('ERR_BLOCKED_BY_CLIENT') &&
                        !/webpushr/i.test(f.url || ''),
                )
                .map((f) => ({ page: p.name, ...f })),
        );
        assert(
            unexpectedHttp.length === 0,
            `unexpected browser HTTP errors: ${JSON.stringify(unexpectedHttp, null, 2)}`,
        );
        assert(
            unexpectedConsoleErrors.length === 0,
            `unexpected browser console/log errors: ${JSON.stringify(unexpectedConsoleErrors, null, 2)}`,
        );
        assert(
            nonCoreFailures.length === 0,
            `unexpected network loading failures: ${JSON.stringify(nonCoreFailures, null, 2)}`,
        );
        return `unexpected HTTP 0 (${httpErrors.length} total), unexpected console/log errors 0 (${warningsCount} warnings), unexpected network failures 0`;
    });
}

// ---------------------------------------------------------------------------
// Entrypoint with guaranteed cleanup and signal handling
// ---------------------------------------------------------------------------
let terminatingSignal = null;
for (const sig of ['SIGINT', 'SIGTERM']) {
    process.on(sig, () => {
        if (terminatingSignal) return;
        terminatingSignal = sig;
        console.error(`\nReceived ${sig}; running cleanup before exit...`);
        void cleanup().finally(() => {
            process.exit(sig === 'SIGINT' ? 130 : 143);
        });
    });
}

let exitCode = 0;
try {
    await main();
} catch (err) {
    state.failure = err;
    exitCode = 1;
    console.error(`\nE2E FAILED: ${err?.stack || err}`);
} finally {
    console.log('\nCleaning up (Docker Compose projects, Vite, Chrome, temp files)...');
    await cleanup();
}

const passed = checks.filter((c) => c.status === 'pass');
const failed = checks.filter((c) => c.status === 'fail');
console.log(`\n${'='.repeat(78)}`);
console.log(`F7.2b LOCAL E2E SUMMARY: ${passed.length} passed, ${failed.length} failed`);
console.log(`${'='.repeat(78)}`);
for (const c of checks) {
    if (c.status === 'pass') console.log(`  PASS  ${c.name}${c.detail ? ` — ${c.detail}` : ''}`);
    else console.log(`  FAIL  ${c.name} — ${c.error}`);
}
if (state.screenshots.length) {
    console.log(`\nScreenshots (${state.screenshots.length}):`);
    for (const p of state.screenshots) console.log(`  ${p}`);
}
if (state.cleanupErrors.length > 0) {
    exitCode = 1;
}
if (failed.length > 0 || state.failure) exitCode = 1;
process.exit(exitCode);
