import type { Cursor } from "../types/domain";
import { compareHederaTimestamps } from "./timestamp";

export function compareCursor(a: Cursor, b: Cursor): number {
	const timestampComparison = compareHederaTimestamps(a.timestamp, b.timestamp);
	if (timestampComparison !== 0) return timestampComparison;
	// A timestamp-only boundary precedes every actual log at that timestamp.
	const aIndex = a.index ?? -1;
	const bIndex = b.index ?? -1;
	if (aIndex < bIndex) return -1;
	if (aIndex > bIndex) return 1;
	return 0;
}

export function maxCursor(a: Cursor, b: Cursor): Cursor {
	return compareCursor(a, b) >= 0 ? a : b;
}
