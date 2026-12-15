import { ValidationError } from "./errors.js";
export function cursorStorageKey(scope, conversationId) {
    return "msg:v1:" + scope + ":" + conversationId;
}
export class MemoryCursorStore {
    constructor() {
        this.values = new Map();
    }
    load(key) {
        const value = this.values.get(key);
        return Promise.resolve(value === undefined ? null : value);
    }
    save(key, seq) {
        this.values.set(key, seq);
        return Promise.resolve();
    }
    remove(key) {
        this.values.delete(key);
        return Promise.resolve();
    }
}
function parseStoredCursor(raw) {
    if (raw === "") {
        return null;
    }
    if (raw.length > 16) {
        throw new ValidationError("stored cursor is corrupt");
    }
    let index = 0;
    if (raw.charAt(0) === "0") {
        if (raw.length !== 1) {
            throw new ValidationError("stored cursor is corrupt");
        }
        return 0;
    }
    for (let i = 0; i < raw.length; i += 1) {
        const code = raw.charCodeAt(i);
        if (code < 48 || code > 57) {
            throw new ValidationError("stored cursor is corrupt");
        }
    }
    if (raw.charAt(index) === "0") {
        throw new ValidationError("stored cursor is corrupt");
    }
    const value = Number(raw);
    if (!Number.isSafeInteger(value) || value < 1) {
        throw new ValidationError("stored cursor is corrupt or exceeds safe integer range");
    }
    return value;
}
export class WebStorageCursorStore {
    constructor(storage) {
        this.storage = storage;
    }
    load(key) {
        try {
            const raw = this.storage.getItem(key);
            if (raw === null || raw === undefined) {
                return Promise.resolve(null);
            }
            if (typeof raw !== "string") {
                return Promise.reject(new ValidationError("stored cursor is corrupt"));
            }
            const parsed = parseStoredCursor(raw);
            return Promise.resolve(parsed);
        }
        catch (error) {
            return Promise.reject(error instanceof Error ? error : new ValidationError("stored cursor is corrupt"));
        }
    }
    save(key, seq) {
        try {
            if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 0) {
                return Promise.reject(new ValidationError("cursor sequence must be a non-negative safe integer"));
            }
            this.storage.setItem(key, String(seq));
            return Promise.resolve();
        }
        catch (error) {
            return Promise.reject(error instanceof Error ? error : new ValidationError("cursor save failed"));
        }
    }
    remove(key) {
        try {
            this.storage.removeItem(key);
            return Promise.resolve();
        }
        catch (error) {
            return Promise.reject(error instanceof Error ? error : new ValidationError("cursor removal failed"));
        }
    }
}
