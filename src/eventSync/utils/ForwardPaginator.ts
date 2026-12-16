import type { NextPageFn } from "@davincigraph/hedera-rest-client";
import { EMPTY_WINDOW_SAFETY_SECONDS } from "../constants";
import { compareHederaTimestamps, currentHederaTimestamp } from "./timestamp";

type Page<P> = { next: NextPageFn<P>; syncWindowEnd?: string };
type Window<P> = {
	start: string;
	index?: number;
	bounded?: {
		end: string;
		safeAdvance: string;
		advanceTo: (timestamp: string) => void;
	};
	continuation?: P;
	actualEnd?: string;
};

/** Retains forward continuation state, with fixed catch-up targets only for bounded reads. */
export class ForwardPaginator<P extends Page<P>> {
	private window?: Window<P>;
	private passTarget?: string;
	private passSafeAdvance?: string;
	private nextStart?: string;

	/** A restart must reread this boundary until every page in its window commits. */
	getReadFloor(): string | undefined {
		return this.window?.start;
	}

	hasPendingWork(): boolean {
		return this.window !== undefined || this.passTarget !== undefined;
	}

	async run(options: {
		signal: AbortSignal;
		maxPages: number;
		start: string;
		startIndex?: number;
		bounded?: {
			target: string;
			advanceTo: (timestamp: string) => void;
		};
		fetch: (start: string, end?: string, index?: number) => Promise<P | null>;
		consume: (page: P, lowerBound: string) => Promise<boolean>;
	}): Promise<void> {
		const { signal } = options;
		if (signal.aborted) return;
		if (!this.window) {
			const start = this.nextStart ?? options.start;
			// The index belongs to one exact timestamp. Freeze the full lower
			// cursor for retries; never carry an older index into a later window.
			const index = compareHederaTimestamps(start, options.start) === 0 ? options.startIndex : undefined;
			if (options.bounded) {
				const end = this.passTarget ?? options.bounded.target;
				if (compareHederaTimestamps(start, end) > 0) {
					this.finishPass();
					return;
				}
				this.passTarget = end;
				// Freeze before the pass's first request, retaining this cutoff through
				// retries and adjacent capped windows that can start beyond the cursor.
				// The requested range itself always extends to the full pass target.
				this.passSafeAdvance ??= currentHederaTimestamp(EMPTY_WINDOW_SAFETY_SECONDS);
				this.window = { start, index, bounded: { end, safeAdvance: this.passSafeAdvance, advanceTo: options.bounded.advanceTo } };
			} else {
				// Open-ended reads move only through records accepted by consume.
				this.window = { start, index };
			}
		}

		const window = this.window;
		let complete = false;
		for (let pagesRead = 0; pagesRead < options.maxPages && !signal.aborted; pagesRead++) {
			const page = window.continuation
				? await window.continuation.next({ signal })
				: await options.fetch(window.start, window.bounded?.end, window.index);
			if (signal.aborted) return;
			if (!page) {
				complete = true;
				break;
			}
			const actualEnd = !window.continuation ? page.syncWindowEnd : window.actualEnd;
			if (!await options.consume(page, window.start) || signal.aborted) return;
			// An interrupted or failed page must be fetched again from its last
			// committed anchor, using the same request and eligibility boundaries.
			window.continuation = page;
			window.actualEnd = actualEnd === undefined || !window.bounded ? undefined
				: compareHederaTimestamps(actualEnd, window.bounded.end) < 0 ? actualEnd : window.bounded.end;
			if (page.next.url() === null) {
				complete = true;
				break;
			}
		}
		if (!complete || signal.aborted) return;

		if (window.bounded && window.actualEnd !== undefined) {
			const advance = compareHederaTimestamps(window.actualEnd, window.bounded.safeAdvance) < 0
				? window.actualEnd : window.bounded.safeAdvance;
			window.bounded.advanceTo(advance);
		}
		this.window = undefined;
		if (window.bounded && window.actualEnd !== undefined
			&& compareHederaTimestamps(window.actualEnd, window.bounded.end) < 0
			&& compareHederaTimestamps(window.actualEnd, window.start) > 0) {
			// A provider cap can split a pass into windows. Coverage, rather than
			// the conservative cursor, determines progress toward the frozen target.
			this.nextStart = window.actualEnd;
		} else {
			// Resume normal polling once coverage reaches the target or no
			// bounded coverage is available to continue this pass.
			this.finishPass();
		}
	}

	private finishPass(): void {
		this.passTarget = undefined;
		this.passSafeAdvance = undefined;
		this.nextStart = undefined;
	}
}
