"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.decodeUntrustedJwtClaims = decodeUntrustedJwtClaims;
const encoding_js_1 = require("./encoding.js");
const errors_js_1 = require("./errors.js");
function decodeSegment(segment, label) {
    const bytes = (0, encoding_js_1.decodeBase64Url)(segment);
    if (bytes === null) {
        throw new errors_js_1.TokenShapeError(`token ${label} is not valid base64url`);
    }
    const text = (0, encoding_js_1.decodeUtf8Strict)(bytes);
    if (text === null) {
        throw new errors_js_1.TokenShapeError(`token ${label} is not valid UTF-8`);
    }
    let parsed;
    try {
        parsed = (0, encoding_js_1.parseJsonWithCode)(text, "invalid_frame");
    }
    catch (error) {
        throw new errors_js_1.TokenShapeError(`token ${label} is not valid strict JSON`);
    }
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
        throw new errors_js_1.TokenShapeError(`token ${label} must be a JSON object`);
    }
    return parsed;
}
function isPlainString(value) {
    return typeof value === "string" && value.length > 0;
}
function decodeUntrustedJwtClaims(token) {
    if (typeof token !== "string" || token.length === 0) {
        throw new errors_js_1.TokenShapeError("token must be a non-empty string");
    }
    const segments = token.split(".");
    if (segments.length !== 3) {
        throw new errors_js_1.TokenShapeError("token must have three JWT segments");
    }
    const headerSegment = segments[0];
    const payloadSegment = segments[1];
    const signatureSegment = segments[2];
    if (headerSegment === undefined || payloadSegment === undefined || signatureSegment === undefined) {
        throw new errors_js_1.TokenShapeError("token must have three JWT segments");
    }
    if (signatureSegment.length === 0) {
        throw new errors_js_1.TokenShapeError("token signature segment is empty");
    }
    if ((0, encoding_js_1.decodeBase64Url)(signatureSegment) === null) {
        throw new errors_js_1.TokenShapeError("token signature is not valid base64url");
    }
    const header = decodeSegment(headerSegment, "header");
    const payload = decodeSegment(payloadSegment, "payload");
    if (header.alg !== "EdDSA") {
        throw new errors_js_1.TokenShapeError("token header alg must be EdDSA");
    }
    if (header.typ !== "messaging+jwt") {
        throw new errors_js_1.TokenShapeError("token header typ must be messaging+jwt");
    }
    if (header.kid !== undefined && typeof header.kid !== "string") {
        throw new errors_js_1.TokenShapeError("token header kid must be a string");
    }
    const iat = payload.iat;
    const exp = payload.exp;
    if (typeof iat !== "number" || !Number.isSafeInteger(iat)) {
        throw new errors_js_1.TokenShapeError("token iat must be a safe integer");
    }
    if (typeof exp !== "number" || !Number.isSafeInteger(exp)) {
        throw new errors_js_1.TokenShapeError("token exp must be a safe integer");
    }
    if (exp <= iat || exp - iat > 600) {
        throw new errors_js_1.TokenShapeError("token lifetime must be between 1 and 600 seconds");
    }
    const sub = payload.sub;
    if (!isPlainString(sub)) {
        throw new errors_js_1.TokenShapeError("token sub must be a non-empty string");
    }
    let iss;
    let app;
    let kind;
    let scope;
    if (payload.iss !== undefined) {
        if (!isPlainString(payload.iss)) {
            throw new errors_js_1.TokenShapeError("token iss must be a non-empty string");
        }
        iss = payload.iss;
    }
    if (payload.app !== undefined) {
        if (!isPlainString(payload.app)) {
            throw new errors_js_1.TokenShapeError("token app must be a non-empty string");
        }
        app = payload.app;
    }
    if (payload.kind !== undefined) {
        if (payload.kind !== "human" && payload.kind !== "agent" && payload.kind !== "service") {
            throw new errors_js_1.TokenShapeError("token kind must be human, agent, or service");
        }
        kind = payload.kind;
    }
    if (payload.scope !== undefined) {
        if (typeof payload.scope !== "string") {
            throw new errors_js_1.TokenShapeError("token scope must be a string");
        }
        scope = payload.scope;
    }
    const typedPayload = payload;
    const typedHeader = header;
    const result = {
        header: typedHeader,
        payload: typedPayload,
        claims: typedPayload,
        alg: "EdDSA",
        typ: "messaging+jwt",
        sub,
        iat,
        exp,
    };
    if (iss !== undefined) {
        result.iss = iss;
    }
    if (app !== undefined) {
        result.app = app;
    }
    if (kind !== undefined) {
        result.kind = kind;
    }
    if (scope !== undefined) {
        result.scope = scope;
    }
    return result;
}
