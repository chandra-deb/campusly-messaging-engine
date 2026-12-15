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
export declare function decodeUntrustedJwtClaims(token: string): UntrustedJwtClaims;
