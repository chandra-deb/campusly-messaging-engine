"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.createFetchHttpTransport = createFetchHttpTransport;
exports.createBrowserWebSocketTransport = createBrowserWebSocketTransport;
exports.fromAbortSignal = fromAbortSignal;
exports.createCryptoClientKey = createCryptoClientKey;
const errors_js_1 = require("./errors.js");
function mergeHeaders(defaults, requestHeaders) {
    const out = {};
    const names = [];
    const baseKeys = Object.keys(defaults);
    for (let i = 0; i < baseKeys.length; i += 1) {
        const key = baseKeys[i];
        if (key === undefined) {
            continue;
        }
        const value = defaults[key];
        if (value !== undefined) {
            out[key] = value;
            names.push(key);
        }
    }
    const reqKeys = Object.keys(requestHeaders);
    for (let i = 0; i < reqKeys.length; i += 1) {
        const key = reqKeys[i];
        if (key === undefined) {
            continue;
        }
        const value = requestHeaders[key];
        if (value === undefined) {
            continue;
        }
        const lower = key.toLowerCase();
        for (let j = 0; j < names.length; j += 1) {
            const existing = names[j];
            if (existing !== undefined && existing.toLowerCase() === lower) {
                delete out[existing];
                names[j] = undefined;
            }
        }
        out[key] = value;
        names.push(key);
    }
    return out;
}
function readResponseHeaders(headers) {
    const out = {};
    if (headers !== null && typeof headers === "object" && typeof headers.forEach === "function") {
        headers.forEach((value, name) => {
            out[String(name).toLowerCase()] = String(value);
        });
        return out;
    }
    if (headers !== null && typeof headers === "object") {
        const keys = Object.keys(headers);
        for (let i = 0; i < keys.length; i += 1) {
            const key = keys[i];
            if (key !== undefined) {
                const record = headers;
                out[key.toLowerCase()] = String(record[key]);
            }
        }
    }
    return out;
}
function createFetchHttpTransport(opts) {
    const options = opts === undefined ? {} : opts;
    const fetchImpl = options.fetch === undefined
        ? typeof fetch === "function"
            ? fetch
            : undefined
        : options.fetch;
    const defaultHeaders = options.defaultHeaders === undefined ? {} : Object.assign({}, options.defaultHeaders);
    const timeoutMs = options.timeoutMs === undefined ? 10000 : options.timeoutMs;
    return {
        async request(req) {
            if (req.signal !== undefined && req.signal.cancelled) {
                throw new errors_js_1.TransportError("cancelled");
            }
            if (fetchImpl === undefined) {
                throw new errors_js_1.TransportError("network", new Error("fetch is unavailable"));
            }
            let controller = null;
            let abortKind = "network";
            let timerArmed = false;
            let timerHandle = null;
            let unsubscribe = null;
            const hasAbort = timeoutMs > 0 || req.signal !== undefined;
            let abortReject = null;
            const abortPromise = new Promise((_resolve, reject) => {
                abortReject = reject;
            });
            if (hasAbort && typeof AbortController !== "undefined") {
                controller = new AbortController();
            }
            if (req.signal !== undefined) {
                unsubscribe = req.signal.onCancel(() => {
                    abortKind = "cancelled";
                    if (controller !== null) {
                        try {
                            controller.abort();
                        }
                        catch {
                            // ignore abort errors
                        }
                    }
                    if (abortReject !== null) {
                        abortReject(new errors_js_1.TransportError("cancelled"));
                    }
                });
            }
            if (timeoutMs > 0) {
                timerArmed = true;
                timerHandle = setTimeout(() => {
                    timerArmed = false;
                    abortKind = "timeout";
                    if (controller !== null) {
                        try {
                            controller.abort();
                        }
                        catch {
                            // ignore abort errors
                        }
                    }
                    if (abortReject !== null) {
                        abortReject(new errors_js_1.TransportError("timeout"));
                    }
                }, timeoutMs);
            }
            const init = {
                method: req.method,
                headers: mergeHeaders(defaultHeaders, req.headers),
                body: req.body === null ? undefined : req.body,
                credentials: "omit",
                cache: "no-store",
                redirect: "error",
                mode: "cors",
            };
            if (controller !== null) {
                init.signal = controller.signal;
            }
            try {
                let response;
                try {
                    const fetchPromise = fetchImpl(req.url, init);
                    response = hasAbort
                        ? await Promise.race([fetchPromise, abortPromise])
                        : await fetchPromise;
                }
                catch (error) {
                    if (error instanceof errors_js_1.TransportError) {
                        throw error;
                    }
                    if (abortKind === "timeout") {
                        throw new errors_js_1.TransportError("timeout", error);
                    }
                    if (abortKind === "cancelled") {
                        throw new errors_js_1.TransportError("cancelled", error);
                    }
                    throw new errors_js_1.TransportError("network", error);
                }
                let bodyText;
                try {
                    const textPromise = response.text();
                    bodyText = hasAbort
                        ? await Promise.race([textPromise, abortPromise])
                        : await textPromise;
                }
                catch (error) {
                    if (error instanceof errors_js_1.TransportError) {
                        throw error;
                    }
                    if (abortKind === "timeout") {
                        throw new errors_js_1.TransportError("timeout", error);
                    }
                    if (abortKind === "cancelled") {
                        throw new errors_js_1.TransportError("cancelled", error);
                    }
                    throw new errors_js_1.TransportError("network", error);
                }
                return {
                    status: response.status,
                    headers: readResponseHeaders(response.headers),
                    body: bodyText,
                };
            }
            finally {
                if (timerArmed) {
                    clearTimeout(timerHandle);
                    timerArmed = false;
                }
                if (unsubscribe !== null) {
                    unsubscribe();
                }
            }
        },
    };
}
function createBrowserWebSocketTransport(opts) {
    const options = opts === undefined ? {} : opts;
    const ctor = options.WebSocket === undefined
        ? typeof WebSocket === "function"
            ? WebSocket
            : undefined
        : options.WebSocket;
    return {
        connect(url, handlers) {
            if (ctor === undefined) {
                throw new errors_js_1.TransportError("network", new Error("WebSocket is unavailable"));
            }
            const socket = new ctor(url);
            let opened = false;
            let finished = false;
            const finishClose = (code, reason) => {
                if (finished) {
                    return;
                }
                finished = true;
                handlers.onClose({ code, reason, opened });
            };
            socket.onopen = () => {
                if (finished) {
                    return;
                }
                opened = true;
                handlers.onOpen();
            };
            socket.onmessage = (event) => {
                if (finished) {
                    return;
                }
                const data = event === null || event === undefined ? undefined : event.data;
                if (typeof data === "string") {
                    handlers.onText(data);
                }
                else {
                    handlers.onNonText();
                }
            };
            socket.onerror = () => {
                if (finished) {
                    return;
                }
                finishClose(1006, "");
            };
            socket.onclose = (event) => {
                if (finished) {
                    return;
                }
                let code = 1006;
                let reason = "";
                if (event !== null && event !== undefined && typeof event === "object") {
                    const rawCode = event.code;
                    if (typeof rawCode === "number" && rawCode !== 0) {
                        code = rawCode;
                    }
                    if (typeof event.reason === "string") {
                        reason = event.reason;
                    }
                }
                finishClose(code, reason);
            };
            return {
                send(data) {
                    socket.send(data);
                },
                close(code, reason) {
                    try {
                        if (code === undefined) {
                            socket.close();
                        }
                        else {
                            socket.close(code, reason === undefined ? "" : reason);
                        }
                    }
                    catch {
                        // ignore close errors
                    }
                },
            };
        },
    };
}
function fromAbortSignal(abortSignal) {
    let cancelled = abortSignal.aborted === true;
    let cancelReason = abortSignal.reason;
    const listeners = [];
    const notify = () => {
        const pending = listeners.slice();
        listeners.length = 0;
        for (let i = 0; i < pending.length; i += 1) {
            const listener = pending[i];
            if (listener !== undefined) {
                try {
                    listener();
                }
                catch {
                    // ignore listener errors
                }
            }
        }
    };
    const abortListener = () => {
        if (cancelled) {
            return;
        }
        cancelled = true;
        cancelReason = abortSignal.reason;
        notify();
    };
    if (!cancelled && typeof abortSignal.addEventListener === "function") {
        abortSignal.addEventListener("abort", abortListener, { once: true });
    }
    const signal = {
        get cancelled() {
            if (!cancelled && abortSignal.aborted === true) {
                cancelled = true;
                cancelReason = abortSignal.reason;
                notify();
            }
            return cancelled;
        },
        get reason() {
            if (!cancelled && abortSignal.aborted === true) {
                cancelled = true;
                cancelReason = abortSignal.reason;
                notify();
            }
            return cancelReason;
        },
        onCancel(listener) {
            if (cancelled || abortSignal.aborted === true) {
                cancelled = true;
                listener();
                return () => undefined;
            }
            listeners.push(listener);
            let active = true;
            return () => {
                if (!active) {
                    return;
                }
                active = false;
                const index = listeners.indexOf(listener);
                if (index >= 0) {
                    listeners.splice(index, 1);
                }
            };
        },
    };
    return signal;
}
const CRYPTO_KEY_ALPHABET = "abcdefghijklmnopqrstuvwxyz0123456789";
function sanitizeCryptoPrefix(value, maxLength) {
    let out = "";
    for (let i = 0; i < value.length && out.length < maxLength; i += 1) {
        const ch = value.charAt(i);
        const code = value.charCodeAt(i);
        const allowed = (code >= 48 && code <= 57) ||
            (code >= 65 && code <= 90) ||
            (code >= 97 && code <= 122) ||
            ch === "." ||
            ch === "_" ||
            ch === "-";
        out += allowed ? ch : "-";
    }
    return out;
}
function toHex(bytes) {
    const digits = "0123456789abcdef";
    let out = "";
    for (let i = 0; i < bytes.length; i += 1) {
        const byte = bytes[i];
        if (byte === undefined) {
            continue;
        }
        out += digits.charAt(byte >> 4) + digits.charAt(byte & 15);
    }
    return out;
}
function createCryptoClientKey(prefix) {
    const randomPart = (() => {
        if (typeof crypto !== "undefined" && crypto !== null && typeof crypto.getRandomValues === "function") {
            const bytes = new Uint8Array(16);
            crypto.getRandomValues(bytes);
            return toHex(bytes);
        }
        let fallback = "";
        for (let i = 0; i < 32; i += 1) {
            const idx = Math.floor(Math.random() * CRYPTO_KEY_ALPHABET.length);
            fallback += CRYPTO_KEY_ALPHABET.charAt(idx);
        }
        return fallback;
    })();
    const wall = Date.now();
    const safeWall = wall >= 0 ? wall : 0;
    const suffix = safeWall.toString(36) + "-" + randomPart;
    const rawPrefix = prefix === undefined || prefix === "" ? "key" : prefix;
    const maxPrefixLength = 128 - suffix.length - 1;
    const cleaned = sanitizeCryptoPrefix(rawPrefix, maxPrefixLength > 0 ? maxPrefixLength : 1);
    const prefixOut = cleaned === "" ? "k" : cleaned;
    if (suffix.length >= 127) {
        return suffix.substring(0, 128);
    }
    return prefixOut + "-" + suffix;
}
