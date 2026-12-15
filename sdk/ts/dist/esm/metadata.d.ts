export type MetadataValidationResult = {
    readonly ok: true;
    readonly canonicalJson: string;
    readonly byteLength: number;
} | {
    readonly ok: false;
    readonly reason: string;
};
export declare function validateMetadata(value: unknown): MetadataValidationResult;
export declare function validateMetadataRawJson(rawJson: string): MetadataValidationResult;
export declare function canonicalizeMetadata(value: unknown): string;
