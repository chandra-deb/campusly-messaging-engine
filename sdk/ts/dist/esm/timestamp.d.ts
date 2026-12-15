export interface ParsedTimestamp {
    readonly epochSeconds: number;
    readonly micros: number;
    readonly epochMs: number;
    readonly epochUs: number | null;
}
export declare function parseRfc3339Micros(value: string): ParsedTimestamp | null;
export declare function compareTimestamps(a: ParsedTimestamp, b: ParsedTimestamp): number;
export declare function isWithinWindowMicros(candidate: ParsedTimestamp, anchor: ParsedTimestamp, windowMicros: number): boolean;
