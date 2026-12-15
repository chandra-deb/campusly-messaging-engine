import { decodeBase64Url, decodeUtf8Strict, parseJsonWithCode } from "./encoding.js";
import { TokenShapeError } from "./errors.js";

export interface UntrustedJwtHeader {
  readonly alg: "EdDSA";
  readonly typ: "messaging+jwt";
  readonly kid?: string | undefined;
  [key: string]: unknown;
}

export interface UntrustedJwtPayload {
  readonly sub: string;
  readonly iat: number;
  readonly exp: number;
  readonly iss?: string | undefined;
  readonly app?: string | undefined;
  readonly kind?: "human" | "agent" | "service" | undefined;
  readonly scope?: string | undefined;
  [key: string]: unknown;
}

export interface UntrustedJwtClaims {
  readonly header: UntrustedJwtHeader;
  readonly payload: UntrustedJwtPayload;
  readonly claims: UntrustedJwtPayload;
  readonly alg: "EdDSA";
  readonly typ: "messaging+jwt";
  readonly sub: string;
  readonly iat: number;
  readonly exp: number;
  readonly iss?: string | undefined;
  readonly app?: string | undefined;
  readonly kind?: "human" | "agent" | "service" | undefined;
  readonly scope?: string | undefined;
}

function decodeSegment(segment: string, label: string): Record<string, unknown> {
  const bytes = decodeBase64Url(segment);
  if (bytes === null) {
    throw new TokenShapeError(`token ${label} is not valid base64url`);
  }
  const text = decodeUtf8Strict(bytes);
  if (text === null) {
    throw new TokenShapeError(`token ${label} is not valid UTF-8`);
  }
  let parsed: unknown;
  try {
    parsed = parseJsonWithCode(text, "invalid_frame");
  } catch (error) {
    throw new TokenShapeError(`token ${label} is not valid strict JSON`);
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new TokenShapeError(`token ${label} must be a JSON object`);
  }
  return parsed as Record<string, unknown>;
}

function isPlainString(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

export function decodeUntrustedJwtClaims(token: string): UntrustedJwtClaims {
  if (typeof token !== "string" || token.length === 0) {
    throw new TokenShapeError("token must be a non-empty string");
  }
  const segments = token.split(".");
  if (segments.length !== 3) {
    throw new TokenShapeError("token must have three JWT segments");
  }
  const headerSegment = segments[0];
  const payloadSegment = segments[1];
  const signatureSegment = segments[2];
  if (headerSegment === undefined || payloadSegment === undefined || signatureSegment === undefined) {
    throw new TokenShapeError("token must have three JWT segments");
  }
  if (signatureSegment.length === 0) {
    throw new TokenShapeError("token signature segment is empty");
  }
  if (decodeBase64Url(signatureSegment) === null) {
    throw new TokenShapeError("token signature is not valid base64url");
  }
  const header = decodeSegment(headerSegment, "header");
  const payload = decodeSegment(payloadSegment, "payload");
  if (header.alg !== "EdDSA") {
    throw new TokenShapeError("token header alg must be EdDSA");
  }
  if (header.typ !== "messaging+jwt") {
    throw new TokenShapeError("token header typ must be messaging+jwt");
  }
  if (header.kid !== undefined && typeof header.kid !== "string") {
    throw new TokenShapeError("token header kid must be a string");
  }
  const iat = payload.iat;
  const exp = payload.exp;
  if (typeof iat !== "number" || !Number.isSafeInteger(iat)) {
    throw new TokenShapeError("token iat must be a safe integer");
  }
  if (typeof exp !== "number" || !Number.isSafeInteger(exp)) {
    throw new TokenShapeError("token exp must be a safe integer");
  }
  if (exp <= iat || exp - iat > 600) {
    throw new TokenShapeError("token lifetime must be between 1 and 600 seconds");
  }
  const sub = payload.sub;
  if (!isPlainString(sub)) {
    throw new TokenShapeError("token sub must be a non-empty string");
  }
  let iss: string | undefined;
  let app: string | undefined;
  let kind: "human" | "agent" | "service" | undefined;
  let scope: string | undefined;
  if (payload.iss !== undefined) {
    if (!isPlainString(payload.iss)) {
      throw new TokenShapeError("token iss must be a non-empty string");
    }
    iss = payload.iss;
  }
  if (payload.app !== undefined) {
    if (!isPlainString(payload.app)) {
      throw new TokenShapeError("token app must be a non-empty string");
    }
    app = payload.app;
  }
  if (payload.kind !== undefined) {
    if (payload.kind !== "human" && payload.kind !== "agent" && payload.kind !== "service") {
      throw new TokenShapeError("token kind must be human, agent, or service");
    }
    kind = payload.kind;
  }
  if (payload.scope !== undefined) {
    if (typeof payload.scope !== "string") {
      throw new TokenShapeError("token scope must be a string");
    }
    scope = payload.scope;
  }
  const typedPayload = payload as UntrustedJwtPayload;
  const typedHeader = header as UntrustedJwtHeader;
  const result: UntrustedJwtClaims = {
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
    (result as { iss?: string }).iss = iss;
  }
  if (app !== undefined) {
    (result as { app?: string }).app = app;
  }
  if (kind !== undefined) {
    (result as { kind?: "human" | "agent" | "service" }).kind = kind;
  }
  if (scope !== undefined) {
    (result as { scope?: string }).scope = scope;
  }
  return result;
}
