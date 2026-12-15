export declare function utf8ByteLength(value: string): number;
export declare function isValidMessageText(value: string): boolean;
export declare function hasLoneSurrogate(value: string): boolean;
export declare function encodeUtf8(value: string): number[];
export declare function decodeUtf8Strict(bytes: number[]): string | null;
export declare function decodeBase64Url(segment: string): number[] | null;
export declare function encodePathSegment(value: string): string;
export declare function encodeQueryValue(value: string): string;
export declare function parseStrictJson(text: string): unknown;
