"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.validateMetadata = validateMetadata;
exports.validateMetadataRawJson = validateMetadataRawJson;
exports.canonicalizeMetadata = canonicalizeMetadata;
const encoding_js_1 = require("./encoding.js");
const errors_js_1 = require("./errors.js");
const MAX_METADATA_DEPTH = 6;
const MAX_METADATA_KEYS = 64;
const MAX_METADATA_KEY_BYTES = 64;
const MAX_METADATA_ARRAY = 64;
const MAX_METADATA_NODES = 128;
const MAX_METADATA_BYTES = 4096;
const MAX_SAFE_INTEGER = 9007199254740991;
function fail(reason) {
    throw new Error(reason);
}
function validateStringValue(value) {
    if (value.indexOf("\u0000") >= 0) {
        fail("NUL is not allowed in metadata");
    }
    if ((0, encoding_js_1.hasLoneSurrogate)(value)) {
        fail("lone UTF-16 surrogate is not allowed in metadata");
    }
}
function isPlainObjectValue(value) {
    const proto = Object.getPrototypeOf(value);
    if (proto === null) {
        return true;
    }
    return Object.getPrototypeOf(proto) === null;
}
function checkNodeBudget(state) {
    state.nodes += 1;
    if (state.nodes > MAX_METADATA_NODES) {
        fail("metadata exceeds maximum node count");
    }
}
function checkObjectKey(state, key) {
    if (typeof key !== "string" || key.length === 0) {
        fail("metadata keys must be non-empty strings");
    }
    validateStringValue(key);
    const keyBytes = (0, encoding_js_1.utf8ByteLength)(key);
    if (keyBytes < 1 || keyBytes > MAX_METADATA_KEY_BYTES) {
        fail("metadata key exceeds byte bound");
    }
    state.keys += 1;
    if (state.keys > MAX_METADATA_KEYS) {
        fail("metadata exceeds maximum key count");
    }
}
function isCanonicalIntegerToken(token) {
    if (token.length === 0) {
        return false;
    }
    let index = 0;
    if (token.charAt(0) === "-") {
        index = 1;
    }
    if (index >= token.length) {
        return false;
    }
    const first = token.charCodeAt(index);
    if (first === 48) {
        return index + 1 === token.length;
    }
    if (first < 49 || first > 57) {
        return false;
    }
    for (let i = index + 1; i < token.length; i += 1) {
        const code = token.charCodeAt(i);
        if (code < 48 || code > 57) {
            return false;
        }
    }
    return true;
}
function exceedsSafeMagnitude(digits) {
    const limit = "9007199254740991";
    if (digits.length > limit.length) {
        return true;
    }
    if (digits.length < limit.length) {
        return false;
    }
    return digits > limit;
}
function canonicalIntegerToken(token, state) {
    if (!isCanonicalIntegerToken(token)) {
        fail("metadata numbers must be canonical integers");
    }
    const negative = token.charAt(0) === "-";
    const digits = negative ? token.substring(1) : token;
    if (exceedsSafeMagnitude(digits)) {
        fail("metadata integer exceeds the safe integer bound");
    }
    checkNodeBudget(state);
    if (digits === "0") {
        return { kind: "integer", canonical: "0" };
    }
    return { kind: "integer", canonical: token };
}
function convertJsValue(value, depth, state, isTopLevel) {
    checkNodeBudget(state);
    if (value === null) {
        if (isTopLevel) {
            fail("metadata must be a JSON object");
        }
        return { kind: "null" };
    }
    const valueType = typeof value;
    if (valueType === "boolean") {
        return { kind: "boolean", value: value };
    }
    if (valueType === "string") {
        const str = value;
        validateStringValue(str);
        return { kind: "string", value: str };
    }
    if (valueType === "number") {
        const num = value;
        if (!Number.isFinite(num) || !Number.isInteger(num) || !Number.isSafeInteger(num)) {
            fail("metadata numbers must be safe integers");
        }
        if (num < -MAX_SAFE_INTEGER || num > MAX_SAFE_INTEGER) {
            fail("metadata integer exceeds the safe integer bound");
        }
        const canonical = num === 0 ? "0" : String(num);
        return { kind: "integer", canonical };
    }
    if (valueType !== "object") {
        fail("metadata contains a non-JSON value");
    }
    if (Array.isArray(value)) {
        if (depth + 1 > MAX_METADATA_DEPTH) {
            fail("metadata exceeds maximum depth");
        }
        if (value.length > MAX_METADATA_ARRAY) {
            fail("metadata array exceeds maximum length");
        }
        const items = [];
        for (let i = 0; i < value.length; i += 1) {
            const item = value[i];
            if (item === undefined) {
                fail("metadata arrays cannot contain undefined");
            }
            items.push(convertJsValue(item, depth + 1, state, false));
        }
        return { kind: "array", items };
    }
    if (!isPlainObjectValue(value)) {
        fail("metadata must contain only plain objects");
    }
    if (isTopLevel && depth !== 0) {
        fail("metadata must be a JSON object");
    }
    if (depth + 1 > MAX_METADATA_DEPTH) {
        fail("metadata exceeds maximum depth");
    }
    const record = value;
    const keys = Object.keys(record);
    if (keys.length === 0 && isTopLevel) {
        return { kind: "object", entries: [] };
    }
    const entries = [];
    for (let i = 0; i < keys.length; i += 1) {
        const key = keys[i];
        if (key === undefined) {
            continue;
        }
        checkObjectKey(state, key);
        const entryValue = record[key];
        if (entryValue === undefined) {
            fail("metadata objects cannot contain undefined");
        }
        entries.push({ key, value: convertJsValue(entryValue, depth + 1, state, false) });
    }
    return { kind: "object", entries };
}
function isHex4(value) {
    if (value.length !== 4) {
        return false;
    }
    for (let i = 0; i < 4; i += 1) {
        const code = value.charCodeAt(i);
        const ok = (code >= 48 && code <= 57) ||
            (code >= 65 && code <= 70) ||
            (code >= 97 && code <= 102);
        if (!ok) {
            return false;
        }
    }
    return true;
}
function rawSkipWhitespace(state) {
    const text = state.text;
    while (state.pos < text.length) {
        const code = text.charCodeAt(state.pos);
        if (code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d) {
            state.pos += 1;
        }
        else {
            break;
        }
    }
}
function rawParseString(state) {
    const text = state.text;
    if (state.pos >= text.length || text.charCodeAt(state.pos) !== 0x22) {
        fail("expected JSON string");
    }
    state.pos += 1;
    let out = "";
    while (state.pos < text.length) {
        const code = text.charCodeAt(state.pos);
        if (code === 0x22) {
            state.pos += 1;
            return out;
        }
        if (code === 0x5c) {
            state.pos += 1;
            if (state.pos >= text.length) {
                fail("unterminated JSON escape");
            }
            const esc = text.charAt(state.pos);
            state.pos += 1;
            if (esc === '"') {
                out += '"';
            }
            else if (esc === "\\") {
                out += "\\";
            }
            else if (esc === "/") {
                out += "/";
            }
            else if (esc === "b") {
                out += "\b";
            }
            else if (esc === "f") {
                out += "\f";
            }
            else if (esc === "n") {
                out += "\n";
            }
            else if (esc === "r") {
                out += "\r";
            }
            else if (esc === "t") {
                out += "\t";
            }
            else if (esc === "u") {
                if (state.pos + 4 > text.length) {
                    fail("truncated unicode escape");
                }
                const hex = text.substring(state.pos, state.pos + 4);
                if (!isHex4(hex)) {
                    fail("invalid unicode escape");
                }
                state.pos += 4;
                const unit = parseInt(hex, 16);
                if (unit === 0) {
                    fail("NUL is not allowed in metadata");
                }
                if (unit >= 0xd800 && unit <= 0xdbff) {
                    if (state.pos + 6 > text.length ||
                        text.charAt(state.pos) !== "\\" ||
                        text.charAt(state.pos + 1) !== "u") {
                        fail("unpaired high surrogate escape");
                    }
                    const lowHex = text.substring(state.pos + 2, state.pos + 6);
                    if (!isHex4(lowHex)) {
                        fail("invalid low surrogate escape");
                    }
                    state.pos += 6;
                    const low = parseInt(lowHex, 16);
                    if (low < 0xdc00 || low > 0xdfff) {
                        fail("unpaired high surrogate escape");
                    }
                    out += String.fromCharCode(unit, low);
                }
                else if (unit >= 0xdc00 && unit <= 0xdfff) {
                    fail("unpaired low surrogate escape");
                }
                else {
                    out += String.fromCharCode(unit);
                }
            }
            else {
                fail("invalid JSON escape");
            }
            continue;
        }
        if (code < 0x20) {
            fail("unescaped control character in JSON string");
        }
        if (code >= 0xd800 && code <= 0xdbff) {
            const next = state.pos + 1 < text.length ? text.charCodeAt(state.pos + 1) : 0;
            if (next < 0xdc00 || next > 0xdfff) {
                fail("lone high surrogate in JSON string");
            }
            out += String.fromCharCode(code, next);
            state.pos += 2;
            continue;
        }
        if (code >= 0xdc00 && code <= 0xdfff) {
            fail("lone low surrogate in JSON string");
        }
        out += text.charAt(state.pos);
        state.pos += 1;
    }
    fail("unterminated JSON string");
}
function rawParseNumberToken(state) {
    const text = state.text;
    const start = state.pos;
    if (text.charCodeAt(state.pos) === 0x2d) {
        state.pos += 1;
    }
    if (state.pos >= text.length) {
        fail("invalid JSON number");
    }
    const first = text.charCodeAt(state.pos);
    if (first === 0x30) {
        state.pos += 1;
        if (state.pos < text.length) {
            const code = text.charCodeAt(state.pos);
            if (code >= 48 && code <= 57) {
                fail("leading zero in JSON number");
            }
        }
    }
    else if (first >= 0x31 && first <= 0x39) {
        state.pos += 1;
        while (state.pos < text.length) {
            const code = text.charCodeAt(state.pos);
            if (code >= 48 && code <= 57) {
                state.pos += 1;
            }
            else {
                break;
            }
        }
    }
    else {
        fail("invalid JSON number");
    }
    if (state.pos < text.length && text.charCodeAt(state.pos) === 0x2e) {
        state.pos += 1;
        if (state.pos >= text.length) {
            fail("invalid JSON fraction");
        }
        const code = text.charCodeAt(state.pos);
        if (code < 48 || code > 57) {
            fail("invalid JSON fraction");
        }
        while (state.pos < text.length) {
            const c = text.charCodeAt(state.pos);
            if (c >= 48 && c <= 57) {
                state.pos += 1;
            }
            else {
                break;
            }
        }
    }
    if (state.pos < text.length) {
        const exp = text.charCodeAt(state.pos);
        if (exp === 0x65 || exp === 0x45) {
            state.pos += 1;
            if (state.pos < text.length) {
                const sign = text.charCodeAt(state.pos);
                if (sign === 0x2b || sign === 0x2d) {
                    state.pos += 1;
                }
            }
            if (state.pos >= text.length) {
                fail("invalid JSON exponent");
            }
            const code = text.charCodeAt(state.pos);
            if (code < 48 || code > 57) {
                fail("invalid JSON exponent");
            }
            while (state.pos < text.length) {
                const c = text.charCodeAt(state.pos);
                if (c >= 48 && c <= 57) {
                    state.pos += 1;
                }
                else {
                    break;
                }
            }
        }
    }
    return text.substring(start, state.pos);
}
function rawParseValue(state, depth, isTopLevel) {
    if (depth !== 0) {
        checkNodeBudget(state.budget);
    }
    else {
        checkNodeBudget(state.budget);
    }
    rawSkipWhitespace(state);
    if (state.pos >= state.text.length) {
        fail("unexpected end of JSON");
    }
    const code = state.text.charCodeAt(state.pos);
    if (code === 0x7b) {
        if (depth + 1 > MAX_METADATA_DEPTH) {
            fail("metadata exceeds maximum depth");
        }
        state.pos += 1;
        const entries = [];
        const seen = Object.create(null);
        rawSkipWhitespace(state);
        if (state.pos < state.text.length && state.text.charCodeAt(state.pos) === 0x7d) {
            state.pos += 1;
            return { kind: "object", entries };
        }
        while (true) {
            rawSkipWhitespace(state);
            if (state.pos >= state.text.length || state.text.charCodeAt(state.pos) !== 0x22) {
                fail("expected JSON object key");
            }
            const key = rawParseString(state);
            if (seen[key] === true) {
                fail("duplicate key in metadata");
            }
            seen[key] = true;
            checkObjectKey(state.budget, key);
            rawSkipWhitespace(state);
            if (state.pos >= state.text.length || state.text.charCodeAt(state.pos) !== 0x3a) {
                fail("expected ':' after JSON object key");
            }
            state.pos += 1;
            const value = rawParseValue(state, depth + 1, false);
            entries.push({ key, value });
            rawSkipWhitespace(state);
            if (state.pos >= state.text.length) {
                fail("unterminated JSON object");
            }
            const sep = state.text.charCodeAt(state.pos);
            if (sep === 0x2c) {
                state.pos += 1;
                continue;
            }
            if (sep === 0x7d) {
                state.pos += 1;
                return { kind: "object", entries };
            }
            fail("expected ',' or '}' in JSON object");
        }
    }
    if (code === 0x5b) {
        if (depth + 1 > MAX_METADATA_DEPTH) {
            fail("metadata exceeds maximum depth");
        }
        state.pos += 1;
        const items = [];
        rawSkipWhitespace(state);
        if (state.pos < state.text.length && state.text.charCodeAt(state.pos) === 0x5d) {
            state.pos += 1;
            return { kind: "array", items };
        }
        while (true) {
            if (items.length >= MAX_METADATA_ARRAY) {
                fail("metadata array exceeds maximum length");
            }
            items.push(rawParseValue(state, depth + 1, false));
            rawSkipWhitespace(state);
            if (state.pos >= state.text.length) {
                fail("unterminated JSON array");
            }
            const sep = state.text.charCodeAt(state.pos);
            if (sep === 0x2c) {
                state.pos += 1;
                continue;
            }
            if (sep === 0x5d) {
                state.pos += 1;
                return { kind: "array", items };
            }
            fail("expected ',' or ']' in JSON array");
        }
    }
    if (code === 0x22) {
        const value = rawParseString(state);
        validateStringValue(value);
        return { kind: "string", value };
    }
    if (code === 0x74) {
        if (state.text.substring(state.pos, state.pos + 4) !== "true") {
            fail("invalid JSON literal");
        }
        state.pos += 4;
        return { kind: "boolean", value: true };
    }
    if (code === 0x66) {
        if (state.text.substring(state.pos, state.pos + 5) !== "false") {
            fail("invalid JSON literal");
        }
        state.pos += 5;
        return { kind: "boolean", value: false };
    }
    if (code === 0x6e) {
        if (isTopLevel) {
            fail("metadata must be a JSON object");
        }
        if (state.text.substring(state.pos, state.pos + 4) !== "null") {
            fail("invalid JSON literal");
        }
        state.pos += 4;
        return { kind: "null" };
    }
    if (code === 0x2d || (code >= 48 && code <= 57)) {
        const token = rawParseNumberToken(state);
        const node = canonicalIntegerToken(token, { keys: 0, nodes: 0 });
        // We already counted this node in rawParseValue; account only its syntax.
        void node;
        return { kind: "integer", canonical: canonicalTokenForMetadata(token) };
    }
    fail("unexpected JSON token");
}
function canonicalTokenForMetadata(token) {
    if (!isCanonicalIntegerToken(token)) {
        fail("metadata numbers must be canonical integers");
    }
    const negative = token.charAt(0) === "-";
    const digits = negative ? token.substring(1) : token;
    if (exceedsSafeMagnitude(digits)) {
        fail("metadata integer exceeds the safe integer bound");
    }
    if (digits === "0") {
        return "0";
    }
    return token;
}
function nextCodePoint(value, index) {
    const first = value.charCodeAt(index);
    if (first >= 0xd800 && first <= 0xdbff && index + 1 < value.length) {
        const second = value.charCodeAt(index + 1);
        if (second >= 0xdc00 && second <= 0xdfff) {
            return {
                point: 0x10000 + ((first - 0xd800) << 10) + (second - 0xdc00),
                next: index + 2,
            };
        }
    }
    return { point: first, next: index + 1 };
}
function compareUtf8Strings(a, b) {
    let ia = 0;
    let ib = 0;
    while (ia < a.length && ib < b.length) {
        const pa = nextCodePoint(a, ia);
        const pb = nextCodePoint(b, ib);
        if (pa.point !== pb.point) {
            return pa.point < pb.point ? -1 : 1;
        }
        ia = pa.next;
        ib = pb.next;
    }
    if (ia < a.length) {
        return 1;
    }
    if (ib < b.length) {
        return -1;
    }
    return 0;
}
function appendCanonicalString(out, value) {
    const digits = "0123456789abcdef";
    let result = out + '"';
    for (let i = 0; i < value.length; i += 1) {
        const code = value.charCodeAt(i);
        if (code === 0x22) {
            result += '\\"';
        }
        else if (code === 0x5c) {
            result += "\\\\";
        }
        else if (code === 0x08) {
            result += "\\b";
        }
        else if (code === 0x0c) {
            result += "\\f";
        }
        else if (code === 0x0a) {
            result += "\\n";
        }
        else if (code === 0x0d) {
            result += "\\r";
        }
        else if (code === 0x09) {
            result += "\\t";
        }
        else if (code < 0x20) {
            result += "\\u00" + digits.charAt(code >> 4) + digits.charAt(code & 0x0f);
        }
        else {
            result += value.charAt(i);
        }
    }
    return result + '"';
}
function renderCanonical(node) {
    if (node.kind === "object") {
        const sorted = node.entries.slice();
        sorted.sort((left, right) => compareUtf8Strings(left.key, right.key));
        let out = "{";
        for (let i = 0; i < sorted.length; i += 1) {
            const entry = sorted[i];
            if (entry === undefined) {
                continue;
            }
            if (i > 0) {
                out += ",";
            }
            out = appendCanonicalString(out, entry.key);
            out += ":";
            out += renderCanonical(entry.value);
        }
        return out + "}";
    }
    if (node.kind === "array") {
        let out = "[";
        for (let i = 0; i < node.items.length; i += 1) {
            const item = node.items[i];
            if (item === undefined) {
                continue;
            }
            if (i > 0) {
                out += ",";
            }
            out += renderCanonical(item);
        }
        return out + "]";
    }
    if (node.kind === "string") {
        return appendCanonicalString("", node.value);
    }
    if (node.kind === "integer") {
        return node.canonical;
    }
    if (node.kind === "boolean") {
        return node.value ? "true" : "false";
    }
    return "null";
}
function finishMetadata(value) {
    if (value.kind !== "object") {
        return { ok: false, reason: "metadata must be a JSON object" };
    }
    const canonicalJson = renderCanonical(value);
    const byteLength = (0, encoding_js_1.utf8ByteLength)(canonicalJson);
    if (byteLength > MAX_METADATA_BYTES) {
        return { ok: false, reason: "metadata exceeds maximum canonical byte length" };
    }
    return { ok: true, canonicalJson, byteLength };
}
function validateMetadata(value) {
    try {
        if (value === null || typeof value !== "object" || Array.isArray(value)) {
            return { ok: false, reason: "metadata must be a JSON object" };
        }
        if (!isPlainObjectValue(value)) {
            return { ok: false, reason: "metadata must be a plain object" };
        }
        const state = { keys: 0, nodes: 0 };
        const node = convertJsValue(value, 0, state, true);
        return finishMetadata(node);
    }
    catch (error) {
        const reason = error instanceof Error ? error.message : "invalid metadata";
        return { ok: false, reason };
    }
}
function validateRawUnicodeEscapes(raw) {
    for (let i = 0; i < raw.length; i += 1) {
        if (raw.charAt(i) !== "\\") {
            continue;
        }
        if (i + 1 < raw.length && raw.charAt(i + 1) === "u" && i + 6 <= raw.length) {
            const hex = raw.substring(i + 2, i + 6);
            if (!isHex4(hex)) {
                // Let the JSON parser report malformed escapes.
                i += 1;
                continue;
            }
            const unit = parseInt(hex, 16);
            if (unit === 0 || (unit >= 0xdc00 && unit <= 0xdfff)) {
                return false;
            }
            if (unit >= 0xd800 && unit <= 0xdbff) {
                if (i + 12 > raw.length ||
                    raw.charAt(i + 6) !== "\\" ||
                    raw.charAt(i + 7) !== "u") {
                    return false;
                }
                const lowHex = raw.substring(i + 8, i + 12);
                if (!isHex4(lowHex)) {
                    return false;
                }
                const low = parseInt(lowHex, 16);
                if (low < 0xdc00 || low > 0xdfff) {
                    return false;
                }
                i += 11;
                continue;
            }
            i += 5;
            continue;
        }
        // Skip the escaped character (which may itself be a backslash).
        i += 1;
    }
    return true;
}
function validateMetadataRawJson(rawJson) {
    try {
        if (typeof rawJson !== "string") {
            return { ok: false, reason: "metadata JSON must be a string" };
        }
        if (rawJson.length === 0) {
            return { ok: false, reason: "metadata JSON is empty" };
        }
        if (rawJson.indexOf("\u0000") >= 0) {
            return { ok: false, reason: "NUL is not allowed in metadata" };
        }
        if ((0, encoding_js_1.hasLoneSurrogate)(rawJson)) {
            return { ok: false, reason: "lone UTF-16 surrogate is not allowed in metadata" };
        }
        if (!validateRawUnicodeEscapes(rawJson)) {
            return { ok: false, reason: "invalid unicode escape in metadata" };
        }
        rawSkipWhitespaceRaw(rawJson);
        const state = {
            text: rawJson,
            pos: 0,
            budget: { keys: 0, nodes: 0 },
        };
        rawSkipWhitespace(state);
        if (state.pos >= rawJson.length || rawJson.charCodeAt(state.pos) !== 0x7b) {
            return { ok: false, reason: "metadata must be a JSON object" };
        }
        const node = rawParseValue(state, 0, true);
        rawSkipWhitespace(state);
        if (state.pos !== rawJson.length) {
            return { ok: false, reason: "trailing content after metadata JSON" };
        }
        return finishMetadata(node);
    }
    catch (error) {
        const reason = error instanceof Error ? error.message : "invalid metadata";
        return { ok: false, reason };
    }
}
function rawSkipWhitespaceRaw(text) {
    for (let i = 0; i < text.length; i += 1) {
        const code = text.charCodeAt(i);
        if (code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d) {
            continue;
        }
        break;
    }
}
function canonicalizeMetadata(value) {
    const result = validateMetadata(value);
    if (!result.ok) {
        throw new errors_js_1.ValidationError(result.reason);
    }
    return result.canonicalJson;
}
