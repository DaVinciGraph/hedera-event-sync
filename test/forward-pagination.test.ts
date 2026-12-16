import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { HederaRestClient, type RequestOptions } from "@davincigraph/hedera-rest-client";
import { keccak256, toBytes } from "viem";
import { LogsReadJob } from "../src/eventSync/core/jobs/LogsReadJob";
import { TransactionsReadJob } from "../src/eventSync/core/jobs/TransactionsReadJob";
import { ProcessStore } from "../src/eventSync/core/queue/ProcessStore";
import type { StagedProcess } from "../src/eventSync/core/queue/types";
import { HandlerRegistry } from "../src/eventSync/handlers/HandlerRegistry";
import type { SyncHooks } from "../src/eventSync/hooks/SyncHooks";
import type { RuntimeQueryConfig } from "../src/eventSync/types/config";
import type { SyncContractLog, SyncContractLogsPage, SyncTransaction, SyncTransactionsPage } from "../src/eventSync/types/mirror";
import { RestClient } from "../src/eventSync/rest/RestClient";
import { EMPTY_WINDOW_SAFETY_SECONDS } from "../src/eventSync/constants";

const boundedKinds = ["Single-Contract-Logs-With-Topics", "Multi-Contract-Logs"] as const;
const openKinds = ["Single-Contract-Logs", "Transactions"] as const;
type Kind = typeof boundedKinds[number] | typeof openKinds[number];
const address = `0x${"1".repeat(40)}`;
const topic = keccak256(toBytes("Ping()"));
const abi = [{ type: "event", name: "Ping", anonymous: false, inputs: [] }] as const;
const ts = (seconds: number) => `${seconds}.000000000`;

class TestLogsReadJob extends LogsReadJob {
	runCycle(signal = new AbortController().signal) { return this.cycle(signal); }
	target = ts(300);
	delays: number[] = [];
	protected override readTargetTimestamp() { return this.target; }
	protected override async waitWithAbort(ms: number) {
		this.delays.push(ms);
		await new Promise<void>((resolve) => setImmediate(resolve));
	}
}

class TestTransactionsReadJob extends TransactionsReadJob {
	runCycle(signal = new AbortController().signal) { return this.cycle(signal); }
	target = ts(300);
	delays: number[] = [];
	protected override readTargetTimestamp() { return this.target; }
	protected override async waitWithAbort(ms: number) {
		this.delays.push(ms);
		await new Promise<void>((resolve) => setImmediate(resolve));
	}
}

function config(kind: Kind): RuntimeQueryConfig {
	const common = {
		id: 1,
		title: "forward pagination",
		read: {
			fetch: { network: "testnet", restProvider: "public", pollIntervalSeconds: 1, batchSize: 1, maxPagesPerCycle: 1, nextDelayMs: 0 },
			pauseAfterConsecutiveFailures: 3,
			status: { name: "RUNNING" },
		},
		process: {
			pauseAfterConsecutiveFailures: 3, maxQueuedProcesses: 100,
			holdPeriod: "none", nextDelayMs: 0, status: { name: "RUNNING" },
		},
	} as const;
	if (kind === "Transactions") {
		return { ...common, type: kind,
			params: { accountId: "0.0.123", timestamp: ts(0), index: 0, result: "success" },
			process: { ...common.process, skipTransactionTypes: [], unhandledTransactionPolicy: "error" },
		};
	}
	if (kind === "Multi-Contract-Logs") {
		return { ...common, type: kind, abi, params: { timestamp: ts(0), index: 0, topics: [topic] },
			process: { ...common.process, skipEventNames: [] },
		};
	}
	return { ...common, type: "Single-Contract-Logs", abi, contract: { address },
		params: { timestamp: ts(0), index: 0, ...(kind === "Single-Contract-Logs-With-Topics" ? { topics: [undefined, [topic]] as const } : {}) },
		process: { ...common.process, skipEventNames: [] },
	};
}

type Request = { start: number; end?: number; after?: number };

/** Simulates live range queries and strict timestamp continuation anchors. */
function fixture(kind: Kind, options: { rest?: RestClient; hooks?: SyncHooks; windowMetadata?: boolean; unexpectedWindowEnd?: number; maxPages?: number; windowSeconds?: number; start?: number; afterCommit?: () => void } = {}) {
	const visible = new Set([100, 200]);
	const requests: Request[] = [];
	let requestFailure: Error | undefined;
	const makePage = async (request: Request, signal?: AbortSignal): Promise<SyncContractLogsPage | SyncTransactionsPage> => {
		requests.push({ ...request });
		if (signal?.aborted) throw new Error("cancelled request");
		if (requestFailure) {
			const error = requestFailure;
			requestFailure = undefined;
			throw error;
		}
		const actualEnd = Math.min(request.end ?? Infinity, request.start + (options.windowSeconds ?? Infinity));
		const remaining = [...visible].filter((value) => value >= request.start && value <= actualEnd && (request.after === undefined || value > request.after)).sort((a, b) => a - b);
		const values = remaining.slice(0, 1);
		const hasNext = remaining.length > 1;
		const nextRequest = { ...request, end: request.end === undefined ? undefined : actualEnd, after: values[0] };
		const next = Object.assign(
			async (nextOptions?: RequestOptions) => hasNext ? makePage(nextRequest, nextOptions?.signal) : null,
			{ url: () => hasNext ? `https://mirror.example/next?after=${values[0]}` : null }
		);
		const common = {
			links: { next: next.url() }, next,
			...(request.after === undefined && options.windowMetadata !== false && Number.isFinite(actualEnd) ? { syncWindowEnd: ts(actualEnd) } : {}),
			...(options.unexpectedWindowEnd === undefined ? {} : { syncWindowEnd: ts(options.unexpectedWindowEnd) }),
		};
		if (kind === "Transactions") {
			return { ...common, transactions: values.map((value): SyncTransaction => ({
				name: "CRYPTOTRANSFER", consensus_timestamp: ts(value), nonce: 0,
				nft_transfers: [], token_transfers: [], transfers: [],
			})) } as SyncTransactionsPage;
		}
		return { ...common, logs: values.map((value): SyncContractLog => ({
			address, data: "0x", index: 1, timestamp: ts(value), topics: [topic],
		})) } as SyncContractLogsPage;
	};
	const fetch = ({ timestampGte, timestampLte, signal }: { timestampGte: string; timestampLte?: string; signal?: AbortSignal }) =>
		makePage({ start: Number(timestampGte), end: timestampLte === undefined ? undefined : Number(timestampLte) }, signal);
	const rest = options.rest ?? { client: {} as HederaRestClient, fetchContractLogs: fetch, fetchGlobalLogs: fetch, fetchTransactions: fetch };
	const registry = new HandlerRegistry();
	registry.registerLog("Ping", { normalize: () => ({}), handle() {} });
	registry.registerTransaction("CRYPTOTRANSFER", { handle() {} });
	const store = new ProcessStore();
	const processed: number[] = [];
	const pruneFloors: string[] = [];
	const commit = async (items: readonly StagedProcess[]) => {
		const created = store.createProcesses(items.map((item) => item.process));
		processed.push(...created.map((item) => Number(item.pointerTS)));
		// Retention may delete records immediately; boundary retry deduplication must survive it.
		for (const item of created) store.delete(item.id);
		options.afterCommit?.();
		return created;
	};
	const query = config(kind);
	if (options.maxPages !== undefined) query.read.fetch.maxPagesPerCycle = options.maxPages;
	if (options.start !== undefined) query.params.timestamp = ts(options.start);
	const prune = (floor: string) => { pruneFloors.push(floor); store.pruneSourceKeysBefore(query.id, floor); };
	const job = query.type === "Transactions"
		? new TestTransactionsReadJob(query, rest as never, registry, commit, prune, () => 0, 100, options.hooks ?? {})
		: new TestLogsReadJob(query, rest as never, registry, commit, prune, () => 0, 100, options.hooks ?? {});
	const cycle = async (signal?: AbortSignal) => {
		const before = requests.length;
		try { return await job.runCycle(signal); }
		finally { assert.ok(requests.length - before <= query.read.fetch.maxPagesPerCycle!, "every cycle respects its request budget"); }
	};
	return { job, query, visible, requests, processed, pruneFloors, cycle, failNextRequest(error: Error) { requestFailure = error; } };
}

describe("reader request ranges through the REST client", () => {
	const rest = () => new RestClient(new HederaRestClient({
		defaultProvider: "public", provider: { public: { testnet: { url: "https://mirror.example" } } },
	}));
	it("catches up a month-old global topic query across a ten-day gap after a paginated first week", async (t) => {
		const day = 24 * 60 * 60;
		const target = 30 * day;
		t.mock.method(Date, "now", () => target * 1000);
		const records = [1, 3, 6, 16, 20, 24, 29].map((value) => value * day);
		const requests: Array<{ timestamps: string[]; count: number }> = [];
		t.mock.method(globalThis, "fetch", async (input: string | URL | Request) => {
			const url = new URL(input instanceof Request ? input.url : input);
			const timestamps = url.searchParams.getAll("timestamp");
			const lower = timestamps.find((value) => value.startsWith("gte:") || value.startsWith("gt:"))!;
			const upper = timestamps.find((value) => value.startsWith("lte:"))!;
			assert.ok(lower && upper, "every topic request retains both timestamp bounds");
			const remaining = records.filter((value) =>
				(lower.startsWith("gte:") ? value >= Number(lower.slice(4)) : value > Number(lower.slice(3)))
				&& value <= Number(upper.slice(4)));
			const values = remaining.slice(0, 1);
			requests.push({ timestamps, count: values.length });
			const next = new URL(url);
			next.searchParams.delete("timestamp");
			next.searchParams.append("timestamp", `gt:${ts(values[0])}`);
			next.searchParams.append("timestamp", upper);
			return Response.json({
				logs: values.map((value) => ({ address, timestamp: ts(value), index: 1, data: "0x", topics: [topic] })),
				links: { next: remaining.length > 1 ? next.pathname + next.search : null },
			});
		});
		const f = fixture("Multi-Contract-Logs", { rest: rest() });
		f.job.target = ts(target);
		for (let page = 0; page < 3; page++) await f.cycle();
		assert.deepEqual(f.processed, records.slice(0, 3));
		assert.equal(f.job.hasPendingWork(), true);
		await f.cycle();
		assert.equal(requests[3].count, 0, "the entire second week contains no logs");
		assert.deepEqual(requests[3].timestamps, ["gte:604799.999999999", "lte:1209599.999999998"]);
		assert.equal(f.job.hasPendingWork(), true, "an empty historical week must not end catch-up");
		for (let cycle = 0; cycle < 10 && f.job.hasPendingWork(); cycle++) await f.cycle();
		assert.deepEqual(f.processed, records, "later logs beyond the ten-day gap are all ingested once");
		assert.equal(requests.length, 8);
		assert.ok(requests.at(-1)!.timestamps.includes(`lte:${ts(target)}`));
		assert.equal(f.job.getCursor().timestamp, ts(target - EMPTY_WINDOW_SAFETY_SECONDS));
		assert.equal(f.job.hasPendingWork(), false, "catch-up ends only after reaching its frozen present-time target");
	});
	for (const kind of openKinds) {
		it(`${kind}: omits upper bounds and follows a continuation through an empty page`, async (t) => {
			const requests: URL[] = [];
			t.mock.method(globalThis, "fetch", async (input: string | URL | Request) => {
				const url = new URL(input instanceof Request ? input.url : input);
				requests.push(url);
				const page = Number(url.searchParams.get("page") ?? "1");
				const values = requests.length > 3 || page === 2 ? [] : [page === 1 ? 100 : 200];
				const next = new URL(url);
				next.searchParams.set("page", String(page + 1));
				return Response.json({
					...(kind === "Transactions"
						? { transactions: values.map((value) => ({ name: "CRYPTOTRANSFER", consensus_timestamp: ts(value), nonce: 0 })) }
						: { logs: values.map((value) => ({ address, timestamp: ts(value), index: 1, data: "0x", topics: [topic] })) }),
					links: { next: requests.length < 3 ? next.pathname + next.search : null },
				});
			});
			const f = fixture(kind, { rest: rest() });
			await f.cycle();
			await f.cycle();
			assert.equal(f.job.hasPendingWork(), true, "an empty intermediate page still has a continuation");
			await f.cycle();
			assert.equal(f.job.hasPendingWork(), false);
			assert.deepEqual(f.processed, [100, 200]);
			await f.cycle();
			assert.equal(requests.length, 4);
			assert.deepEqual(requests.map((url) => url.searchParams.getAll("timestamp")), [
				[`gte:${ts(0)}`], [`gte:${ts(0)}`], [`gte:${ts(0)}`], [`gte:${ts(200)}`],
			]);
			assert.equal(f.job.getCursor().timestamp, ts(200));
		});
	}
	for (const kind of boundedKinds) {
		it(`${kind}: drains empty seven-day windows with the internal two-hour margin`, async (t) => {
			t.mock.method(Date, "now", () => 1_209_610_000);
			const requests: URL[] = [];
			t.mock.method(globalThis, "fetch", async (input: string | URL | Request) => {
				requests.push(new URL(input instanceof Request ? input.url : input));
				return Response.json({ logs: [], links: { next: null } });
			});
			const f = fixture(kind, { rest: rest() });
			f.job.target = ts(1_209_610);
			await f.cycle();
			assert.equal(f.job.hasPendingWork(), true);
			assert.equal(f.job.getCursor().timestamp, "604799.999999999");
			f.job.target = ts(2_000_000);
			await f.cycle();
			assert.equal(f.job.hasPendingWork(), true);
			await f.cycle();
			assert.equal(f.job.hasPendingWork(), false);
			assert.deepEqual(requests.map((url) => url.searchParams.getAll("timestamp")), [
				["gte:0.000000000", "lte:604799.999999999"],
				["gte:604799.999999999", "lte:1209599.999999998"],
				["gte:1209599.999999998", "lte:1209610.000000000"],
			]);
			assert.equal(f.job.getCursor().timestamp, ts(1_209_610 - EMPTY_WINDOW_SAFETY_SECONDS));
			assert.ok(requests.every((url) => url.searchParams.has(kind === "Multi-Contract-Logs" ? "topic0" : "topic1")));
		});
	}
});

describe("open-ended forward pagination", () => {
	for (const kind of openKinds) {
		it(`${kind}: drains beyond the page budget without an upper timestamp or synthetic advancement`, async (t) => {
			t.mock.method(Date, "now", () => 300_000);
			const f = fixture(kind, { unexpectedWindowEnd: 300 });
			await f.cycle();
			assert.deepEqual(f.processed, [100]);
			assert.equal(f.job.hasPendingWork(), true);
			assert.equal(f.job.getReadFloor(), ts(0));
			assert.equal(f.pruneFloors.at(-1), ts(0));
			await f.cycle();
			assert.deepEqual(f.requests, [{ start: 0, end: undefined }, { start: 0, end: undefined, after: 100 }]);
			assert.deepEqual(f.processed, [100, 200]);
			assert.deepEqual(f.job.getCursor(), { timestamp: ts(200), index: kind === "Transactions" ? 0 : 1 });
			assert.equal(f.job.hasPendingWork(), false);
			assert.equal(f.job.getReadFloor(), undefined);
			assert.equal(f.pruneFloors.at(-1), ts(200));
			await f.cycle();
			assert.deepEqual(f.requests.at(-1), { start: 200, end: undefined });
			assert.deepEqual(f.processed, [100, 200], "inclusive boundary is deduplicated after retention");
		});

		it(`${kind}: keeps an empty cursor across polls and discovers a record years after it`, async (t) => {
			t.mock.method(Date, "now", () => 1_000_000_000_000);
			const f = fixture(kind, { start: 100, unexpectedWindowEnd: 999_999_999 });
			f.visible.clear();
			await f.cycle();
			await f.cycle();
			assert.deepEqual(f.job.getCursor(), { timestamp: ts(100), index: 0 });
			assert.equal(f.job.hasPendingWork(), false);
			assert.equal(f.job.getReadFloor(), undefined);
			f.visible.add(100 + 3 * 365 * 24 * 60 * 60);
			await f.cycle();
			assert.deepEqual(f.requests, Array.from({ length: 3 }, () => ({ start: 100, end: undefined })));
			assert.deepEqual(f.processed, [...f.visible]);
			assert.equal(f.job.getCursor().timestamp, ts([...f.visible][0]));
		});

		it(`${kind}: retries a failed first request and continuation without losing its boundary`, async () => {
			const f = fixture(kind);
			f.failNextRequest(new Error("initial fetch failed"));
			await assert.rejects(f.cycle(), /initial fetch failed/);
			assert.equal(f.job.getReadFloor(), ts(0));
			assert.equal(f.job.hasPendingWork(), true);
			await f.cycle();
			assert.deepEqual(f.requests[1], f.requests[0]);
			f.failNextRequest(new Error("continuation failed"));
			await assert.rejects(f.cycle(), /continuation failed/);
			assert.equal(f.job.getReadFloor(), ts(0));
			await f.cycle();
			assert.deepEqual(f.requests[3], f.requests[2]);
			assert.deepEqual(f.processed, [100, 200]);
			assert.equal(f.job.getCursor().timestamp, ts(200));
			assert.equal(f.job.hasPendingWork(), false);
		});

		it(`${kind}: retries an aborted continuation without skipping its records`, async () => {
			let abortPage: AbortController | undefined;
			const f = fixture(kind, { hooks: { onReadPage() { abortPage?.abort(); } } });
			await f.cycle();
			abortPage = new AbortController();
			await f.cycle(abortPage.signal);
			assert.deepEqual(f.processed, [100]);
			assert.equal(f.job.getReadFloor(), ts(0));
			abortPage = undefined;
			await f.cycle();
			assert.deepEqual(f.requests[2], f.requests[1]);
			assert.deepEqual(f.processed, [100, 200]);
			assert.equal(f.job.getReadFloor(), undefined);
		});

		it(`${kind}: safely retries an ambiguously committed page`, async () => {
			let abortCommit: AbortController | undefined = new AbortController();
			const f = fixture(kind, { afterCommit() { abortCommit?.abort(); } });
			await f.cycle(abortCommit.signal);
			assert.deepEqual(f.processed, [100]);
			assert.equal(f.job.getCursor().timestamp, ts(0));
			assert.equal(f.job.hasPendingWork(), true);
			abortCommit = undefined;
			await f.cycle();
			assert.deepEqual(f.requests[1], f.requests[0]);
			await f.cycle();
			assert.deepEqual(f.processed, [100, 200]);
			assert.equal(f.job.getCursor().timestamp, ts(200));
			assert.equal(f.job.hasPendingWork(), false);
		});

		it(`${kind}: continues immediately and evaluates read.until after pagination drains`, async () => {
			const f = fixture(kind);
			f.query.read.fetch.pollIntervalSeconds = 300;
			const predicateCalls: number[] = [];
			let delaysBeforeDrain: number[] = [];
			f.query.read.until = (cursor) => {
				predicateCalls.push(Number(cursor.timestamp));
				delaysBeforeDrain = [...f.job.delays];
				return true;
			};
			const loop = f.job.runForever();
			try {
				for (let tick = 0; tick < 100 && f.job.getStatus().name !== "PAUSED"; tick++) {
					await new Promise<void>((resolve) => setImmediate(resolve));
				}
				assert.equal(f.job.getStatus().name, "PAUSED");
				assert.deepEqual(predicateCalls, [200]);
				assert.deepEqual(f.processed, [100, 200]);
				assert.equal(f.requests.length, 2);
				assert.ok(delaysBeforeDrain.includes(1), "pending pages use the immediate continuation delay");
				assert.ok(delaysBeforeDrain.every((delay) => delay < 270_000), "no polling delay before draining");
			} finally {
				f.job.abort("test complete");
				await loop;
			}
		});
	}

	it("treats empty single-contract topic positions as an open-ended query", async () => {
		const f = fixture("Single-Contract-Logs", { maxPages: 10 });
		if (f.query.type !== "Single-Contract-Logs") throw new Error("unexpected query kind");
		f.query.params.topics = [undefined, []];
		await f.cycle();
		assert.ok(f.requests.every((request) => request.end === undefined));
		assert.deepEqual(f.processed, [100, 200]);
		assert.deepEqual(f.job.getCursor(), { timestamp: ts(200), index: 1 });
	});
});

describe("bounded forward pagination", () => {
	for (const kind of boundedKinds) {
		it(`${kind}: spends its page budget on forward continuation without replay requests`, async (t) => {
			t.mock.method(Date, "now", () => (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			const f = fixture(kind);
			await f.cycle();
			assert.deepEqual(f.processed, [100]);
			assert.equal(f.job.getReadFloor(), ts(0));
			assert.equal(f.job.hasPendingWork(), true);
			assert.equal(f.pruneFloors.at(-1), ts(0));
			await f.cycle();
			assert.deepEqual(f.requests, [{ start: 0, end: 300 }, { start: 0, end: 300, after: 100 }]);
			assert.deepEqual(f.processed, [100, 200]);
			assert.equal(f.job.getCursor().timestamp, ts(270));
			assert.equal(f.job.getReadFloor(), undefined);
			assert.equal(f.job.hasPendingWork(), false);
			assert.equal(f.pruneFloors.at(-1), ts(270));
			await f.cycle();
			assert.deepEqual(f.requests.at(-1), { start: 270, end: 300 });
			assert.equal(f.job.hasPendingWork(), false, "the recent empty tail finishes each pass");
			assert.deepEqual(f.processed, [100, 200]);
		});

		it(`${kind}: advances empty historical capped windows and retains its initial pass target`, async (t) => {
			t.mock.method(Date, "now", () => (970 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			const f = fixture(kind, { windowSeconds: 100 });
			f.visible.clear();
			await f.cycle();
			assert.equal(f.job.getCursor().timestamp, ts(100));
			assert.equal(f.job.getReadFloor(), undefined);
			assert.equal(f.job.hasPendingWork(), true);
			f.job.target = ts(500);
			await f.cycle();
			assert.equal(f.job.getCursor().timestamp, ts(200));
			assert.equal(f.job.hasPendingWork(), true);
			await f.cycle();
			assert.deepEqual(f.requests, [
				{ start: 0, end: 300 }, { start: 100, end: 300 }, { start: 200, end: 300 },
			]);
			assert.equal(f.job.getCursor().timestamp, ts(300));
			assert.equal(f.job.hasPendingWork(), false);
		});

		it(`${kind}: stops catch-up when coverage reaches the target even if the cursor trails it`, async (t) => {
			t.mock.method(Date, "now", () => (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			const f = fixture(kind, { windowSeconds: 290 });
			f.visible.clear();
			await f.cycle();
			assert.equal(f.job.getCursor().timestamp, ts(270));
			assert.equal(f.job.hasPendingWork(), true);
			await f.cycle();
			assert.deepEqual(f.requests, [{ start: 0, end: 300 }, { start: 290, end: 300 }]);
			assert.equal(f.job.getCursor().timestamp, ts(270));
			assert.equal(f.job.hasPendingWork(), false);
		});

		it(`${kind}: retains the pass cutoff across delayed adjacent capped windows`, async (t) => {
			let now = (70 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000;
			t.mock.method(Date, "now", () => now);
			const f = fixture(kind, { windowSeconds: 80 });
			f.visible.clear();
			f.job.target = ts(100);
			await f.cycle();
			assert.equal(f.job.getCursor().timestamp, ts(70));
			assert.equal(f.job.hasPendingWork(), true);
			now = (110 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000;
			await f.cycle();
			assert.deepEqual(f.requests, [{ start: 0, end: 100 }, { start: 80, end: 100 }]);
			assert.equal(f.job.getCursor().timestamp, ts(70), "later windows cannot advance through an earlier conservative tail");
			assert.equal(f.job.hasPendingWork(), false);
			await f.cycle();
			assert.deepEqual(f.requests.at(-1), { start: 70, end: 100 });
			assert.equal(f.job.getCursor().timestamp, ts(100), "the next pass rereads the tail with a fresh cutoff");
		});

		it(`${kind}: freezes the empty-range cutoff before the first page and across delayed continuation`, async (t) => {
			let now = (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000;
			t.mock.method(Date, "now", () => now);
			const f = fixture(kind, { hooks: { onReadPage() { now = (570 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000; } } });
			await f.cycle();
			await f.cycle();
			assert.equal(f.job.getCursor().timestamp, ts(270));
			assert.equal(f.job.hasPendingWork(), false);
		});

		it(`${kind}: keeps its committed continuation and earliest unfinished boundary after failure`, async (t) => {
			let now = (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000;
			t.mock.method(Date, "now", () => now);
			const f = fixture(kind);
			await f.cycle();
			f.failNextRequest(new Error("temporary mirror failure"));
			await assert.rejects(f.cycle(), /temporary mirror failure/);
			assert.equal(f.job.getReadFloor(), ts(0));
			assert.equal(f.job.hasPendingWork(), true);
			assert.deepEqual(f.processed, [100]);
			now = (570 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000;
			await f.cycle();
			assert.deepEqual(f.requests[2], f.requests[1]);
			assert.deepEqual(f.processed, [100, 200]);
			assert.equal(f.job.getCursor().timestamp, ts(270));
			assert.equal(f.job.getReadFloor(), undefined);
		});

		it(`${kind}: freezes the window and cutoff even if the initial request fails`, async (t) => {
			let now = (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000;
			t.mock.method(Date, "now", () => now);
			const f = fixture(kind, { maxPages: 10 });
			f.failNextRequest(new Error("initial request failed"));
			await assert.rejects(f.cycle(), /initial request failed/);
			assert.equal(f.job.getReadFloor(), ts(0));
			now = (570 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000;
			f.job.target = ts(600);
			await f.cycle();
			assert.deepEqual(f.requests[1], f.requests[0]);
			assert.equal(f.job.getCursor().timestamp, ts(270));
			assert.equal(f.job.hasPendingWork(), false);
		});

		it(`${kind}: retries an aborted continuation page before releasing its read floor`, async (t) => {
			t.mock.method(Date, "now", () => (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			let abortPage: AbortController | undefined;
			const f = fixture(kind, { hooks: { onReadPage() { abortPage?.abort(); } } });
			await f.cycle();
			abortPage = new AbortController();
			await f.cycle(abortPage.signal);
			assert.equal(f.job.getReadFloor(), ts(0));
			assert.deepEqual(f.processed, [100]);
			abortPage = undefined;
			await f.cycle();
			assert.deepEqual(f.requests[2], f.requests[1]);
			assert.deepEqual(f.processed, [100, 200]);
			assert.equal(f.job.getReadFloor(), undefined);
		});

		it(`${kind}: advances to a recent actual item without subtracting its safety margin`, async (t) => {
			t.mock.method(Date, "now", () => (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			const f = fixture(kind, { maxPages: 10 });
			f.visible.add(295);
			await f.cycle();
			assert.deepEqual(f.job.getCursor(), { timestamp: ts(295), index: 1 });
			assert.equal(f.job.hasPendingWork(), false);
			await f.cycle();
			assert.deepEqual(f.requests.at(-1), { start: 295, end: 300 });
			assert.deepEqual(f.processed, [100, 200, 295], "inclusive boundary deduplication survives retention");
		});

		it(`${kind}: safely retries an ambiguously committed page after cancellation`, async (t) => {
			t.mock.method(Date, "now", () => (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			let abortCommit: AbortController | undefined = new AbortController();
			const f = fixture(kind, { afterCommit() { abortCommit?.abort(); } });
			await f.cycle(abortCommit.signal);
			assert.deepEqual(f.processed, [100]);
			assert.equal(f.job.getCursor().timestamp, ts(0));
			assert.equal(f.job.getReadFloor(), ts(0));
			abortCommit = undefined;
			await f.cycle();
			assert.deepEqual(f.requests[1], f.requests[0]);
			await f.cycle();
			assert.deepEqual(f.processed, [100, 200]);
			assert.equal(f.job.getReadFloor(), undefined);
		});

		it(`${kind}: bounds an empty recent or future window by request start minus two hours`, async (t) => {
			t.mock.method(Date, "now", () => (255 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			const f = fixture(kind);
			f.visible.clear();
			f.job.target = ts(900);
			await f.cycle();
			assert.deepEqual(f.requests, [{ start: 0, end: 900 }]);
			assert.equal(f.job.getCursor().timestamp, ts(255));
			assert.equal(f.job.hasPendingWork(), false);
		});

		it(`${kind}: never rewinds an existing cursor newer than the empty-window cutoff`, async (t) => {
			t.mock.method(Date, "now", () => (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			const f = fixture(kind, { start: 295 });
			f.visible.clear();
			await f.cycle();
			assert.deepEqual(f.job.getCursor(), { timestamp: ts(295), index: 0 });
			assert.equal(f.job.hasPendingWork(), false);
		});

		it(`${kind}: waits normally when the initial cursor is in the future`, async (t) => {
			t.mock.method(Date, "now", () => (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			const f = fixture(kind, { start: 400 });
			await f.cycle();
			assert.deepEqual(f.requests, []);
			assert.equal(f.job.getCursor().timestamp, ts(400));
			assert.equal(f.job.getReadFloor(), undefined);
			assert.equal(f.job.hasPendingWork(), false);
		});

		it(`${kind}: finishes pages without window metadata at the last actual record`, async (t) => {
			t.mock.method(Date, "now", () => (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			const f = fixture(kind, { windowMetadata: false, maxPages: 10 });
			await f.cycle();
			assert.equal(f.job.getCursor().timestamp, ts(200));
			assert.equal(f.job.hasPendingWork(), false);
			await f.cycle();
			assert.equal(f.job.getCursor().timestamp, ts(200));
			assert.deepEqual(f.processed, [100, 200]);
		});

		it(`${kind}: evaluates read.until after the pending forward window finishes`, async (t) => {
			t.mock.method(Date, "now", () => (270 + EMPTY_WINDOW_SAFETY_SECONDS) * 1000);
			const f = fixture(kind);
			const predicateCalls: number[] = [];
			f.query.read.until = (cursor) => { predicateCalls.push(Number(cursor.timestamp)); return true; };
			const loop = f.job.runForever();
			try {
				for (let tick = 0; tick < 100 && f.job.getStatus().name !== "PAUSED"; tick++) {
					await new Promise<void>((resolve) => setImmediate(resolve));
				}
				assert.equal(f.job.getStatus().name, "PAUSED");
				assert.deepEqual(predicateCalls, [270]);
				assert.deepEqual(f.processed, [100, 200]);
				assert.equal(f.requests.length, 2);
				assert.equal(f.job.getReadFloor(), undefined);
			} finally {
				f.job.abort("test complete");
				await loop;
			}
		});

		it(`${kind}: counts consecutive until failures across deferred pagination cycles`, async () => {
			const failures: number[] = [];
			const f = fixture(kind, { hooks: {
				onReadFailure(_query, error, count) {
					assert.match((error as Error).message, /predicate unavailable/);
					failures.push(count);
				},
			} });
			f.query.read.pauseAfterConsecutiveFailures = 2;
			f.query.read.until = () => { throw new Error("predicate unavailable"); };
			const loop = f.job.runForever();
			try {
				for (let tick = 0; tick < 100 && f.job.getStatus().name !== "PAUSED"; tick++) {
					await new Promise<void>((resolve) => setImmediate(resolve));
				}
				assert.equal(f.job.getStatus().name, "PAUSED");
				assert.deepEqual(failures, [1, 2]);
				assert.deepEqual(f.processed, [100, 200]);
			} finally {
				f.job.abort("test complete");
				await loop;
			}
		});

		it(`${kind}: recovers between fetch failures while until is deferred`, async () => {
			const failures: number[] = [];
			const thresholds: number[] = [];
			let continuationFailureScheduled = false;
			const f = fixture(kind, { hooks: {
				onReadCycleCompleted(_query, result) {
					if (result.success && !continuationFailureScheduled) {
						continuationFailureScheduled = true;
						f.failNextRequest(new Error("continuation fetch failed"));
					}
				},
				onReadFailure(_query, _error, count) { failures.push(count); },
				onReadConsecutiveFailuresReached(_query, count) { thresholds.push(count); },
			} });
			f.query.read.pauseAfterConsecutiveFailures = 2;
			f.query.read.until = () => false;
			f.failNextRequest(new Error("initial fetch failed"));
			const loop = f.job.runForever();
			try {
				for (let tick = 0; tick < 100 && !f.processed.includes(200) && f.job.getStatus().name !== "PAUSED"; tick++) {
					await new Promise<void>((resolve) => setImmediate(resolve));
				}
				assert.deepEqual(failures, [1, 1]);
				assert.deepEqual(thresholds, []);
				assert.deepEqual(f.processed, [100, 200]);
				assert.equal(f.job.getStatus().name, "RUNNING");
			} finally {
				f.job.abort("test complete");
				await loop;
			}
		});
	}
});

