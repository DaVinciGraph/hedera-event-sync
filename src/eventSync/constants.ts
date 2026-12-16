export const DEFAULTS = {
	pollIntervalSeconds: 30,
	batchSize: 100,
	maxPagesPerCycle: 10,
	maxQueuedProcessesPerQuery: 10_000,
	nextPageDelayMs: 0,
	nextProcessDelayMs: 0,
	holdPeriod: "daily",
} as const;

/** Internal buffer for advancing through empty portions of bounded topic-log windows. */
export const EMPTY_WINDOW_SAFETY_SECONDS = 2 * 60 * 60;
