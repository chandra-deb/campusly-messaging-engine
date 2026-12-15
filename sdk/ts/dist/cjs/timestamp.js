"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.parseRfc3339Micros = parseRfc3339Micros;
exports.compareTimestamps = compareTimestamps;
exports.isWithinWindowMicros = isWithinWindowMicros;
function isDigit(code) {
    return code >= 48 && code <= 57;
}
function digitAt(value, index) {
    const code = value.charCodeAt(index);
    return isDigit(code) ? code - 48 : -1;
}
function parseFixedDigits(value, start, count) {
    let out = 0;
    for (let i = 0; i < count; i += 1) {
        const digit = digitAt(value, start + i);
        if (digit < 0) {
            return -1;
        }
        out = out * 10 + digit;
    }
    return out;
}
function isLeapYear(year) {
    return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
}
function daysInMonth(year, month) {
    if (month === 2) {
        return isLeapYear(year) ? 29 : 28;
    }
    if (month === 4 || month === 6 || month === 9 || month === 11) {
        return 30;
    }
    return 31;
}
function daysFromCivil(year, month, day) {
    const y = month <= 2 ? year - 1 : year;
    const era = Math.floor(y / 400);
    const yoe = y - era * 400;
    const mp = month + (month > 2 ? -3 : 9);
    const doy = Math.floor((153 * mp + 2) / 5) + day - 1;
    const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy;
    return era * 146097 + doe - 719468;
}
function parseRfc3339Micros(value) {
    if (typeof value !== "string" || value.length !== 27) {
        return null;
    }
    if (value.charAt(4) !== "-" ||
        value.charAt(7) !== "-" ||
        value.charAt(10) !== "T" ||
        value.charAt(13) !== ":" ||
        value.charAt(16) !== ":" ||
        value.charAt(19) !== "." ||
        value.charAt(26) !== "Z") {
        return null;
    }
    const year = parseFixedDigits(value, 0, 4);
    const month = parseFixedDigits(value, 5, 2);
    const day = parseFixedDigits(value, 8, 2);
    const hour = parseFixedDigits(value, 11, 2);
    const minute = parseFixedDigits(value, 14, 2);
    const second = parseFixedDigits(value, 17, 2);
    const micros = parseFixedDigits(value, 20, 6);
    if (year < 1 ||
        month < 1 ||
        month > 12 ||
        day < 1 ||
        day > daysInMonth(year, month) ||
        hour < 0 ||
        hour > 23 ||
        minute < 0 ||
        minute > 59 ||
        second < 0 ||
        second > 59 ||
        micros < 0) {
        return null;
    }
    const days = daysFromCivil(year, month, day);
    const epochSeconds = days * 86400 + hour * 3600 + minute * 60 + second;
    const epochMs = epochSeconds * 1000 + Math.floor(micros / 1000);
    const epochUsRaw = epochSeconds * 1000000 + micros;
    const epochUs = Number.isSafeInteger(epochUsRaw) ? epochUsRaw : null;
    return {
        epochSeconds,
        micros,
        epochMs,
        epochUs,
    };
}
function compareTimestamps(a, b) {
    if (a.epochSeconds < b.epochSeconds) {
        return -1;
    }
    if (a.epochSeconds > b.epochSeconds) {
        return 1;
    }
    if (a.micros < b.micros) {
        return -1;
    }
    if (a.micros > b.micros) {
        return 1;
    }
    return 0;
}
function isWithinWindowMicros(candidate, anchor, windowMicros) {
    if (candidate.epochSeconds === anchor.epochSeconds) {
        const delta = candidate.micros >= anchor.micros ? candidate.micros - anchor.micros : anchor.micros - candidate.micros;
        return delta <= windowMicros;
    }
    const candidateNewer = candidate.epochSeconds > anchor.epochSeconds;
    const newer = candidateNewer ? candidate : anchor;
    const older = candidateNewer ? anchor : candidate;
    const deltaSeconds = newer.epochSeconds - older.epochSeconds;
    const maxSeconds = Math.floor(windowMicros / 1000000) + 1;
    if (deltaSeconds > maxSeconds) {
        return false;
    }
    const deltaUs = deltaSeconds * 1000000 - older.micros + newer.micros;
    return deltaUs <= windowMicros;
}
