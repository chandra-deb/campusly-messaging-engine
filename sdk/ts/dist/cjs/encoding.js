"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.utf8ByteLength = utf8ByteLength;
exports.isValidMessageText = isValidMessageText;
exports.hasLoneSurrogate = hasLoneSurrogate;
exports.encodeUtf8 = encodeUtf8;
exports.decodeUtf8Strict = decodeUtf8Strict;
exports.decodeBase64Url = decodeBase64Url;
exports.encodePathSegment = encodePathSegment;
exports.encodeQueryValue = encodeQueryValue;
exports.parseJsonWithCode = parseJsonWithCode;
exports.parseStrictJson = parseStrictJson;
const errors_js_1 = require("./errors.js");
const MAX_SAFE_INTEGER_DIGITS = "9007199254740991";
function utf8ByteLength(value) {
    let bytes = 0;
    let i = 0;
    while (i < value.length) {
        const code = value.charCodeAt(i);
        if (code < 0x80) {
            bytes += 1;
            i += 1;
            continue;
        }
        if (code < 0x800) {
            bytes += 2;
            i += 1;
            continue;
        }
        if (code >= 0xd800 && code <= 0xdbff) {
            const next = i + 1 < value.length ? value.charCodeAt(i + 1) : 0;
            if (next >= 0xdc00 && next <= 0xdfff) {
                bytes += 4;
                i += 2;
                continue;
            }
            // A lone UTF-16 surrogate becomes U+FFFD (3 bytes) in UTF-8.
            bytes += 3;
            i += 1;
            continue;
        }
        if (code >= 0xdc00 && code <= 0xdfff) {
            bytes += 3;
            i += 1;
            continue;
        }
        bytes += 3;
        i += 1;
    }
    return bytes;
}
function isGoUnicodeSpace(code) {
    if (code === 0x09 ||
        code === 0x0a ||
        code === 0x0b ||
        code === 0x0c ||
        code === 0x0d ||
        code === 0x20 ||
        code === 0x85 ||
        code === 0xa0 ||
        code === 0x1680 ||
        code === 0x2028 ||
        code === 0x2029 ||
        code === 0x202f ||
        code === 0x205f ||
        code === 0x3000) {
        return true;
    }
    return code >= 0x2000 && code <= 0x200a;
}
function isValidMessageText(value) {
    // Matches Go strings.TrimSpace (unicode.IsSpace) blank-text rejection:
    // U+0085 (NEL) is whitespace, while U+FEFF (BOM) is not.
    if (typeof value !== "string" || value.length === 0) {
        return false;
    }
    if (value.indexOf("\u0000") >= 0) {
        return false;
    }
    const bytes = utf8ByteLength(value);
    if (bytes < 1 || bytes > 8192) {
        return false;
    }
    for (let i = 0; i < value.length; i += 1) {
        if (!isGoUnicodeSpace(value.charCodeAt(i))) {
            return true;
        }
    }
    return false;
}
function hasLoneSurrogate(value) {
    for (let i = 0; i < value.length; i += 1) {
        const code = value.charCodeAt(i);
        if (code >= 0xd800 && code <= 0xdbff) {
            const next = i + 1 < value.length ? value.charCodeAt(i + 1) : 0;
            if (next >= 0xdc00 && next <= 0xdfff) {
                i += 1;
                continue;
            }
            return true;
        }
        if (code >= 0xdc00 && code <= 0xdfff) {
            return true;
        }
    }
    return false;
}
function encodeUtf8(value) {
    const out = [];
    let i = 0;
    while (i < value.length) {
        const code = value.charCodeAt(i);
        if (code < 0x80) {
            out.push(code);
            i += 1;
            continue;
        }
        if (code < 0x800) {
            out.push(0xc0 | (code >> 6), 0x80 | (code & 0x3f));
            i += 1;
            continue;
        }
        if (code >= 0xd800 && code <= 0xdbff) {
            const next = i + 1 < value.length ? value.charCodeAt(i + 1) : 0;
            if (next >= 0xdc00 && next <= 0xdfff) {
                const point = 0x10000 + ((code - 0xd800) << 10) + (next - 0xdc00);
                out.push(0xf0 | (point >> 18), 0x80 | ((point >> 12) & 0x3f), 0x80 | ((point >> 6) & 0x3f), 0x80 | (point & 0x3f));
                i += 2;
                continue;
            }
            out.push(0xef, 0xbf, 0xbd);
            i += 1;
            continue;
        }
        if (code >= 0xdc00 && code <= 0xdfff) {
            out.push(0xef, 0xbf, 0xbd);
            i += 1;
            continue;
        }
        out.push(0xe0 | (code >> 12), 0x80 | ((code >> 6) & 0x3f), 0x80 | (code & 0x3f));
        i += 1;
    }
    return out;
}
function decodeUtf8Strict(bytes) {
    let out = "";
    let i = 0;
    while (i < bytes.length) {
        const b0 = bytes[i];
        if (b0 === undefined) {
            return null;
        }
        if (b0 < 0x80) {
            out += String.fromCharCode(b0);
            i += 1;
            continue;
        }
        if (b0 >= 0xc2 && b0 <= 0xdf) {
            if (i + 1 >= bytes.length) {
                return null;
            }
            const b1 = bytes[i + 1];
            if (b1 === undefined || (b1 & 0xc0) !== 0x80) {
                return null;
            }
            out += String.fromCharCode(((b0 & 0x1f) << 6) | (b1 & 0x3f));
            i += 2;
            continue;
        }
        if (b0 >= 0xe0 && b0 <= 0xef) {
            if (i + 2 >= bytes.length) {
                return null;
            }
            const b1 = bytes[i + 1];
            const b2 = bytes[i + 2];
            if (b1 === undefined ||
                b2 === undefined ||
                (b1 & 0xc0) !== 0x80 ||
                (b2 & 0xc0) !== 0x80) {
                return null;
            }
            if (b0 === 0xe0 && b1 < 0xa0) {
                return null;
            }
            if (b0 === 0xed && b1 >= 0xa0) {
                return null;
            }
            out += String.fromCharCode(((b0 & 0x0f) << 12) | ((b1 & 0x3f) << 6) | (b2 & 0x3f));
            i += 3;
            continue;
        }
        if (b0 >= 0xf0 && b0 <= 0xf4) {
            if (i + 3 >= bytes.length) {
                return null;
            }
            const b1 = bytes[i + 1];
            const b2 = bytes[i + 2];
            const b3 = bytes[i + 3];
            if (b1 === undefined ||
                b2 === undefined ||
                b3 === undefined ||
                (b1 & 0xc0) !== 0x80 ||
                (b2 & 0xc0) !== 0x80 ||
                (b3 & 0xc0) !== 0x80) {
                return null;
            }
            if (b0 === 0xf0 && b1 < 0x90) {
                return null;
            }
            if (b0 === 0xf4 && b1 >= 0x90) {
                return null;
            }
            const point = ((b0 & 0x07) << 18) |
                ((b1 & 0x3f) << 12) |
                ((b2 & 0x3f) << 6) |
                (b3 & 0x3f);
            out += String.fromCharCode(0xd800 + ((point - 0x10000) >> 10));
            out += String.fromCharCode(0xdc00 + ((point - 0x10000) & 0x3ff));
            i += 4;
            continue;
        }
        return null;
    }
    return out;
}
function base64UrlValue(code) {
    if (code >= 65 && code <= 90) {
        return code - 65;
    }
    if (code >= 97 && code <= 122) {
        return code - 97 + 26;
    }
    if (code >= 48 && code <= 57) {
        return code - 48 + 52;
    }
    if (code === 45) {
        return 62;
    }
    if (code === 95) {
        return 63;
    }
    return -1;
}
function decodeBase64Url(segment) {
    if (segment.length === 0 || segment.length % 4 === 1) {
        return null;
    }
    const out = [];
    let buffer = 0;
    let bits = 0;
    for (let i = 0; i < segment.length; i += 1) {
        const value = base64UrlValue(segment.charCodeAt(i));
        if (value < 0) {
            return null;
        }
        buffer = (buffer << 6) | value;
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            out.push((buffer >> bits) & 0xff);
        }
    }
    if (bits > 0) {
        const mask = (1 << bits) - 1;
        if ((buffer & mask) !== 0) {
            return null;
        }
    }
    return out;
}
function encodePathSegment(value) {
    const encoded = encodeURIComponent(value);
    let out = "";
    for (let i = 0; i < encoded.length; i += 1) {
        const ch = encoded.charAt(i);
        if (ch === "!") {
            out += "%21";
        }
        else if (ch === "'") {
            out += "%27";
        }
        else if (ch === "(") {
            out += "%28";
        }
        else if (ch === ")") {
            out += "%29";
        }
        else if (ch === "*") {
            out += "%2A";
        }
        else {
            out += ch;
        }
    }
    return out;
}
function encodeQueryValue(value) {
    return encodePathSegment(value);
}
function isDigitCode(code) {
    return code >= 48 && code <= 57;
}
function exceedsSafeIntegerMagnitude(digits) {
    let start = 0;
    while (start < digits.length - 1 && digits.charAt(start) === "0") {
        start += 1;
    }
    const normalized = digits.substring(start);
    if (normalized.length > MAX_SAFE_INTEGER_DIGITS.length) {
        return true;
    }
    if (normalized.length < MAX_SAFE_INTEGER_DIGITS.length) {
        return false;
    }
    return normalized > MAX_SAFE_INTEGER_DIGITS;
}
function jsonFail(state, message) {
    throw new errors_js_1.ProtocolError(state.errorCode, message);
}
function skipJsonWhitespace(state) {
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
function parseJsonString(state) {
    const text = state.text;
    if (text.charCodeAt(state.pos) !== 0x22) {
        jsonFail(state, "expected JSON string");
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
                jsonFail(state, "unterminated JSON escape");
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
                    jsonFail(state, "truncated unicode escape");
                }
                const hex = text.substring(state.pos, state.pos + 4);
                if (!isHex4(hex)) {
                    jsonFail(state, "invalid unicode escape");
                }
                state.pos += 4;
                const unit = parseInt(hex, 16);
                if (unit >= 0xd800 && unit <= 0xdbff) {
                    if (state.pos + 2 > text.length || text.charAt(state.pos) !== "\\" || text.charAt(state.pos + 1) !== "u") {
                        jsonFail(state, "unpaired high surrogate escape");
                    }
                    state.pos += 2;
                    if (state.pos + 4 > text.length) {
                        jsonFail(state, "truncated low surrogate escape");
                    }
                    const lowHex = text.substring(state.pos, state.pos + 4);
                    if (!isHex4(lowHex)) {
                        jsonFail(state, "invalid low surrogate escape");
                    }
                    state.pos += 4;
                    const low = parseInt(lowHex, 16);
                    if (low < 0xdc00 || low > 0xdfff) {
                        jsonFail(state, "unpaired high surrogate escape");
                    }
                    out += String.fromCharCode(unit, low);
                }
                else if (unit >= 0xdc00 && unit <= 0xdfff) {
                    jsonFail(state, "unpaired low surrogate escape");
                }
                else {
                    out += String.fromCharCode(unit);
                }
            }
            else {
                jsonFail(state, "invalid JSON escape");
            }
            continue;
        }
        if (code < 0x20) {
            jsonFail(state, "unescaped control character in JSON string");
        }
        if (code >= 0xd800 && code <= 0xdbff) {
            const next = state.pos + 1 < text.length ? text.charCodeAt(state.pos + 1) : 0;
            if (next < 0xdc00 || next > 0xdfff) {
                jsonFail(state, "lone high surrogate in JSON string");
            }
            out += String.fromCharCode(code, next);
            state.pos += 2;
            continue;
        }
        if (code >= 0xdc00 && code <= 0xdfff) {
            jsonFail(state, "lone low surrogate in JSON string");
        }
        out += text.charAt(state.pos);
        state.pos += 1;
    }
    jsonFail(state, "unterminated JSON string");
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
function parseJsonNumber(state) {
    const text = state.text;
    const start = state.pos;
    if (text.charCodeAt(state.pos) === 0x2d) {
        state.pos += 1;
    }
    if (state.pos >= text.length) {
        jsonFail(state, "invalid JSON number");
    }
    const first = text.charCodeAt(state.pos);
    if (first === 0x30) {
        state.pos += 1;
        if (state.pos < text.length && isDigitCode(text.charCodeAt(state.pos))) {
            jsonFail(state, "leading zero in JSON number");
        }
    }
    else if (first >= 0x31 && first <= 0x39) {
        state.pos += 1;
        while (state.pos < text.length && isDigitCode(text.charCodeAt(state.pos))) {
            state.pos += 1;
        }
    }
    else {
        jsonFail(state, "invalid JSON number");
    }
    let isInteger = true;
    if (state.pos < text.length && text.charCodeAt(state.pos) === 0x2e) {
        isInteger = false;
        state.pos += 1;
        if (state.pos >= text.length || !isDigitCode(text.charCodeAt(state.pos))) {
            jsonFail(state, "invalid JSON fraction");
        }
        while (state.pos < text.length && isDigitCode(text.charCodeAt(state.pos))) {
            state.pos += 1;
        }
    }
    if (state.pos < text.length) {
        const expCode = text.charCodeAt(state.pos);
        if (expCode === 0x65 || expCode === 0x45) {
            isInteger = false;
            state.pos += 1;
            if (state.pos < text.length) {
                const sign = text.charCodeAt(state.pos);
                if (sign === 0x2b || sign === 0x2d) {
                    state.pos += 1;
                }
            }
            if (state.pos >= text.length || !isDigitCode(text.charCodeAt(state.pos))) {
                jsonFail(state, "invalid JSON exponent");
            }
            while (state.pos < text.length && isDigitCode(text.charCodeAt(state.pos))) {
                state.pos += 1;
            }
        }
    }
    const token = text.substring(start, state.pos);
    if (!isInteger) {
        jsonFail(state, "fractional or exponent JSON number is not an integer token");
    }
    const negative = token.charAt(0) === "-";
    const digits = negative ? token.substring(1) : token;
    if (exceedsSafeIntegerMagnitude(digits)) {
        throw new errors_js_1.ProtocolError("unsafe_integer", "JSON integer exceeds the safe integer range");
    }
    const n = Number(token);
    if (!Number.isSafeInteger(n)) {
        throw new errors_js_1.ProtocolError("unsafe_integer", "JSON integer exceeds the safe integer range");
    }
    return n === 0 ? 0 : n;
}
function parseJsonValue(state) {
    skipJsonWhitespace(state);
    if (state.pos >= state.text.length) {
        jsonFail(state, "unexpected end of JSON");
    }
    const code = state.text.charCodeAt(state.pos);
    if (code === 0x7b) {
        return parseJsonObject(state);
    }
    if (code === 0x5b) {
        return parseJsonArray(state);
    }
    if (code === 0x22) {
        return parseJsonString(state);
    }
    if (code === 0x74) {
        return parseJsonLiteral(state, "true", true);
    }
    if (code === 0x66) {
        return parseJsonLiteral(state, "false", false);
    }
    if (code === 0x6e) {
        return parseJsonLiteral(state, "null", null);
    }
    if (code === 0x2d || isDigitCode(code)) {
        return parseJsonNumber(state);
    }
    jsonFail(state, "unexpected JSON token");
}
function parseJsonLiteral(state, literal, value) {
    if (state.text.substring(state.pos, state.pos + literal.length) !== literal) {
        jsonFail(state, "invalid JSON literal");
    }
    state.pos += literal.length;
    return value;
}
function parseJsonObject(state) {
    state.depth += 1;
    if (state.depth > 128) {
        jsonFail(state, "JSON nesting depth exceeded");
    }
    state.pos += 1;
    const out = {};
    skipJsonWhitespace(state);
    if (state.pos < state.text.length && state.text.charCodeAt(state.pos) === 0x7d) {
        state.pos += 1;
        state.depth -= 1;
        return out;
    }
    while (true) {
        skipJsonWhitespace(state);
        if (state.pos >= state.text.length || state.text.charCodeAt(state.pos) !== 0x22) {
            jsonFail(state, "expected JSON object key");
        }
        const key = parseJsonString(state);
        if (Object.prototype.hasOwnProperty.call(out, key)) {
            jsonFail(state, "duplicate JSON object key");
        }
        skipJsonWhitespace(state);
        if (state.pos >= state.text.length || state.text.charCodeAt(state.pos) !== 0x3a) {
            jsonFail(state, "expected ':' after JSON object key");
        }
        state.pos += 1;
        const value = parseJsonValue(state);
        Object.defineProperty(out, key, {
            value,
            enumerable: true,
            configurable: true,
            writable: true,
        });
        skipJsonWhitespace(state);
        if (state.pos >= state.text.length) {
            jsonFail(state, "unterminated JSON object");
        }
        const sep = state.text.charCodeAt(state.pos);
        if (sep === 0x2c) {
            state.pos += 1;
            continue;
        }
        if (sep === 0x7d) {
            state.pos += 1;
            state.depth -= 1;
            return out;
        }
        jsonFail(state, "expected ',' or '}' in JSON object");
    }
}
function parseJsonArray(state) {
    state.depth += 1;
    if (state.depth > 128) {
        jsonFail(state, "JSON nesting depth exceeded");
    }
    state.pos += 1;
    const out = [];
    skipJsonWhitespace(state);
    if (state.pos < state.text.length && state.text.charCodeAt(state.pos) === 0x5d) {
        state.pos += 1;
        state.depth -= 1;
        return out;
    }
    while (true) {
        const value = parseJsonValue(state);
        out.push(value);
        skipJsonWhitespace(state);
        if (state.pos >= state.text.length) {
            jsonFail(state, "unterminated JSON array");
        }
        const sep = state.text.charCodeAt(state.pos);
        if (sep === 0x2c) {
            state.pos += 1;
            continue;
        }
        if (sep === 0x5d) {
            state.pos += 1;
            state.depth -= 1;
            return out;
        }
        jsonFail(state, "expected ',' or ']' in JSON array");
    }
}
/** @internal */
function parseJsonWithCode(text, errorCode) {
    if (typeof text !== "string") {
        throw new errors_js_1.ProtocolError(errorCode, "JSON text must be a string");
    }
    if (hasLoneSurrogate(text)) {
        throw new errors_js_1.ProtocolError(errorCode, "JSON text contains a lone UTF-16 surrogate");
    }
    const state = {
        text,
        errorCode,
        pos: 0,
        depth: 0,
    };
    const value = parseJsonValue(state);
    skipJsonWhitespace(state);
    if (state.pos !== state.text.length) {
        jsonFail(state, "trailing content after JSON value");
    }
    return value;
}
function parseStrictJson(text) {
    return parseJsonWithCode(text, "invalid_response");
}
