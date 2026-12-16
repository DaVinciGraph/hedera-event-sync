import assert from "node:assert/strict";
import { describe, it, type TestContext } from "node:test";
import { HederaRestClient } from "@davincigraph/hedera-rest-client";
import { keccak256, toBytes } from "viem";
import { HederaEventSync } from "../src/eventSync/core/HederaEventSync";
import { LogsReadJob } from "../src/eventSync/core/jobs/LogsReadJob";
import { ProcessStore } from "../src/eventSync/core/queue/ProcessStore";
import type { StagedProcess } from "../src/eventSync/core/queue/types";
import { HandlerRegistry } from "../src/eventSync/handlers/HandlerRegistry";
import { RestClient } from "../src/eventSync/rest/RestClient";
import type { RuntimeQueryConfig } from "../src/eventSync/types/config";
import type { Cursor } from "../src/eventSync/types/domain";
import type { SyncContractLog } from "../src/eventSync/types/mirror";
import { parseHederaTimestampNs } from "../src/eventSync/utils/timestamp";

const kinds = ["open single", "topic single", "multi"] as const;
type Kind = typeof kinds[number];
type LogsQuery = Exclude<RuntimeQueryConfig, { type: "Transactions" }>;
const address = `0x${"1".repeat(40)}`;
const topic = keccak256(toBytes("Ping()"));
const abi = [{ type: "event", name: "Ping", anonymous: false, inputs: [] }] as const;
const ts = (seconds: number) => `${seconds}.000000000`;
const log = (timestamp: string, index: number): SyncContractLog => ({
	address, timestamp, index, data: "0x", topics: [topic],
} as SyncContractLog);

function config(kind: Kind, cursor: Cursor): LogsQuery {
	const common = {
		id: 1, title: "exclusive log continuation", abi,
		read: {
			fetch: { network: "testnet", restProvider: "public", pollIntervalSeconds: 20, batchSize: 100, maxPagesPerCycle: 1, nextDelayMs: 0 },
			pauseAfterConsecutiveFailures: 3, status: { name: "RUNNING" },
		},
		process: {
			pauseAfterConsecutiveFailures: 3, maxQueuedProcesses: 100,
			holdPeriod: "none", nextDelayMs: 0, skipEventNames: [], status: { name: "RUNNING" },
		},
	} as const;
	return kind === "multi"
		? { ...common, type: "Multi-Contract-Logs", params: { ...cursor, topics: [topic] } }
		: { ...common, type: "Single-Contract-Logs", contract: { address },
			params: { ...cursor, ...(kind === "topic single" ? { topics: [topic] as const } : {}) } };
}

class Reader extends LogsReadJob {
	runCycle(signal = new AbortController().signal) { return this.cycle(signal); }
}

function fixture(t: TestContext, kind: Kind, cursor: Cursor = { timestamp: ts(9500) }, now = 10_000) {
	const records: SyncContractLog[] = [];
	const requests: Array<{ url: URL; returned: Array<{ timestamp: string; index: number }>; next: string | null }> = [];
	let clock = now;
	let normalizations = 0;
	let failAtNormalization: number | undefined;
	t.mock.method(Date, "now", () => clock * 1000);
	// Model Mirror Node's composite cursor: the index restriction applies only
	// at the lower timestamp, and does not remove low indexes at later times.
	t.mock.method(globalThis, "fetch", async (input: string | URL | Request) => {
		const url = new URL(input instanceof Request ? input.url : input);
		assert.equal(url.searchParams.get("order"), "asc");
		const bounds = url.searchParams.getAll("timestamp");
		const lower = bounds.find((value) => value.startsWith("gte:"))!;
		assert.ok(lower, "fresh log requests retain an inclusive timestamp bound");
		const lowerNs = parseHederaTimestampNs(lower.slice(4));
		const upper = bounds.find((value) => value.startsWith("lte:"));
		const upperNs = upper === undefined ? undefined : parseHederaTimestampNs(upper.slice(4));
		const indexFilter = url.searchParams.get("index");
		if (indexFilter !== null) assert.match(indexFilter, /^gt:\d+$/);
		const afterIndex = indexFilter === null ? undefined : Number(indexFilter.slice(3));
		const found = records.filter((item) => {
			const timestamp = parseHederaTimestampNs(item.timestamp);
			return timestamp >= lowerNs && (upperNs === undefined || timestamp <= upperNs)
				&& (timestamp !== lowerNs || afterIndex === undefined || item.index > afterIndex);
		}).sort((a, b) => {
			const left = parseHederaTimestampNs(a.timestamp), right = parseHederaTimestampNs(b.timestamp);
			return left < right ? -1 : left > right ? 1 : a.index - b.index;
		});
		const limit = Number(url.searchParams.get("limit") ?? 100);
		const page = found.slice(0, limit);
		let next: string | null = null;
		if (found.length > page.length) {
			const last = page.at(-1)!;
			const continuation = new URL(url);
			continuation.searchParams.delete("timestamp");
			continuation.searchParams.append("timestamp", `gte:${last.timestamp}`);
			if (upper !== undefined) continuation.searchParams.append("timestamp", upper);
			continuation.searchParams.set("index", `gt:${last.index}`);
			next = continuation.pathname + continuation.search;
		}
		requests.push({ url, returned: page.map(({ timestamp, index }) => ({ timestamp, index })), next });
		return Response.json({ logs: page, links: { next } });
	});
	const client = new HederaRestClient({
		defaultProvider: "public", provider: { public: { testnet: { url: "https://mirror.example" } } },
	});
	const registry = new HandlerRegistry();
	registry.registerLog("Ping", {
		normalize() {
			normalizations++;
			if (normalizations === failAtNormalization) throw new Error("preparation failed");
			return {};
		},
		handle() {},
	});
	const query = config(kind, cursor);
	const store = new ProcessStore();
	const accepted: Cursor[] = [];
	const commit = async (items: readonly StagedProcess[]) => {
		const created = store.createProcesses(items.map(({ process }) => process));
		accepted.push(...created.map(({ pointerTS, pointerIDX }) => ({ timestamp: pointerTS, index: pointerIDX })));
		return created;
	};
	const job = new Reader(query, new RestClient(client), registry, commit,
		(floor) => store.pruneSourceKeysBefore(query.id, floor), () => 0, 100, {});
	return {
		job, records, requests, accepted, query, client,
		get normalizations() { return normalizations; },
		setClock(value: number) { clock = value; },
		failPreparationAt(value: number) { failAtNormalization = value; },
	};
}

describe("log cursor continuation through the actual REST client", () => {
	for (const kind of kinds) {
		it(`${kind}: includes initial index zero, excludes accepted logs on polls, and retains later low indexes`, async (t) => {
			const f = fixture(t, kind);
			f.records.push(log(ts(9500), 0));
			await f.job.runCycle();
			assert.equal(f.requests[0].url.searchParams.get("index"), null);
			assert.deepEqual(f.job.getCursor(), { timestamp: ts(9500), index: 0 });
			await f.job.runCycle();
			assert.equal(f.requests[1].url.searchParams.get("index"), "gt:0");
			assert.deepEqual(f.requests[1].returned, []);
			assert.equal(f.normalizations, 1);
			f.records.push(log(ts(9500), 1), log(ts(9501), 0));
			await f.job.runCycle();
			assert.deepEqual(f.accepted, [
				{ timestamp: ts(9500), index: 0 }, { timestamp: ts(9500), index: 1 }, { timestamp: ts(9501), index: 0 },
			]);
			assert.equal(f.normalizations, 3);
			await f.job.runCycle();
			assert.deepEqual(f.requests[3].returned, []);
			assert.equal(f.normalizations, 3);
			assert.equal(f.requests.every(({ url }) => url.searchParams.getAll("timestamp").some((v) => v.startsWith("lte:"))), kind !== "open single");
		});

		it(`${kind}: drains same-timestamp logs across one-page cycles using composite next links`, async (t) => {
			const f = fixture(t, kind);
			f.query.read.fetch.batchSize = 1;
			const expected = [
				{ timestamp: ts(9500), index: 0 }, { timestamp: ts(9500), index: 1 },
				{ timestamp: ts(9500), index: 2 }, { timestamp: ts(9501), index: 0 },
			];
			f.records.push(...expected.map(({ timestamp, index }) => log(timestamp, index)));
			for (let page = 0; page < 4; page++) {
				await f.job.runCycle();
				assert.equal(f.requests.length, page + 1, "one request per read cycle");
				assert.deepEqual(f.accepted, expected.slice(0, page + 1));
				assert.equal(f.job.hasPendingWork(), page < 3);
				if (page > 0) {
					assert.equal(f.requests[page].url.pathname + f.requests[page].url.search, f.requests[page - 1].next);
				}
				const first = f.requests[0].url.searchParams;
				const current = f.requests[page].url.searchParams;
				assert.equal(current.get("topic0"), first.get("topic0"));
				assert.deepEqual(current.getAll("timestamp").filter((value) => value.startsWith("lte:")),
					first.getAll("timestamp").filter((value) => value.startsWith("lte:")));
			}
			assert.equal(f.normalizations, 4);
			await f.job.runCycle();
			assert.equal(f.requests[4].url.searchParams.get("index"), "gt:0");
			assert.ok(f.requests[4].url.searchParams.getAll("timestamp").includes(`gte:${ts(9501)}`));
			assert.deepEqual(f.requests[4].returned, []);
			assert.deepEqual(f.accepted, expected);
			assert.equal(f.normalizations, 4);
		});

		it(`${kind}: treats explicit initial index zero as already accepted`, async (t) => {
			const f = fixture(t, kind, { timestamp: ts(9500), index: 0 });
			f.records.push(log(ts(9500), 0), log(ts(9500), 1), log(ts(9501), 0));
			await f.job.runCycle();
			assert.equal(f.requests[0].url.searchParams.get("index"), "gt:0");
			assert.deepEqual(f.accepted, [{ timestamp: ts(9500), index: 1 }, { timestamp: ts(9501), index: 0 }]);
		});

		it(`${kind}: retries the complete starting page after preparation fails`, async (t) => {
			const f = fixture(t, kind);
			f.records.push(log(ts(9500), 0), log(ts(9500), 1));
			f.failPreparationAt(2);
			await assert.rejects(f.job.runCycle(), /preparation failed/);
			assert.deepEqual(f.job.getCursor(), { timestamp: ts(9500) });
			assert.deepEqual(f.accepted, []);
			await f.job.runCycle();
			assert.equal(f.requests[1].url.search, f.requests[0].url.search);
			assert.deepEqual(f.accepted, [{ timestamp: ts(9500), index: 0 }, { timestamp: ts(9500), index: 1 }]);
			assert.equal(f.normalizations, 4);
		});

		it(`${kind}: reload and restart preserve a missing checkpoint index over a new catalog index`, async (t) => {
			const f = fixture(t, kind);
			let catalogCursor: Cursor = { timestamp: ts(9500) };
			const sync = await HederaEventSync.create({
				restClient: f.client, singletonGuard: false,
				querySource: () => [{ ...config(kind, catalogCursor), initialState: { read: { name: "PAUSED" }, process: { name: "PAUSED" } } }],
			});
			let saved: Cursor;
			try {
				await sync.start();
				assert.deepEqual(sync.getProcessedCheckpoint(1), { timestamp: ts(9500) });
				catalogCursor = { timestamp: ts(9500), index: 8 };
				for (const operation of [() => sync.reloadQueries(), () => sync.restartQueries()]) {
					await operation();
					assert.equal(Object.hasOwn(sync.getQuery(1)!.params, "index"), false);
					assert.deepEqual(sync.getReadStatus(1)!.cursor, { timestamp: ts(9500) });
					assert.deepEqual(sync.getProcessedCheckpoint(1), { timestamp: ts(9500) });
				}
				saved = JSON.parse(JSON.stringify(sync.getProcessedCheckpoint(1))) as Cursor;
			} finally { await sync.shutdown(); }
			const restored = fixture(t, kind, saved);
			restored.records.push(log(ts(9500), 0));
			await restored.job.runCycle();
			assert.deepEqual(restored.accepted, [{ timestamp: ts(9500), index: 0 }]);
		});

		it(`${kind}: preserves an absent checkpoint index through JSON, normalization, and restart`, async (t) => {
			const f = fixture(t, kind);
			let saved: Cursor = { timestamp: ts(9500) };
			for (let restart = 0; restart < 2; restart++) {
				const sync = await HederaEventSync.create({
					restClient: f.client, singletonGuard: false,
					querySource: () => [{ ...config(kind, saved), initialState: { read: { name: "PAUSED" }, process: { name: "PAUSED" } } }],
				});
				try {
					await sync.start();
					assert.equal(sync.getQuery(1)!.params.index, undefined);
					saved = JSON.parse(JSON.stringify(sync.getProcessedCheckpoint(1))) as Cursor;
					assert.deepEqual(saved, { timestamp: ts(9500) });
				} finally { await sync.shutdown(); }
			}
			const restored = fixture(t, kind, saved);
			restored.records.push(log(ts(9500), 0));
			await restored.job.runCycle();
			assert.deepEqual(restored.accepted, [{ timestamp: ts(9500), index: 0 }]);
		});
	}

	for (const kind of ["topic single", "multi"] as const) {
		it(`${kind}: omits the index at the two-hour empty boundary and later accepts its index-zero log`, async (t) => {
			const f = fixture(t, kind, { timestamp: ts(100), index: 8 });
			await f.job.runCycle();
			assert.deepEqual(f.job.getCursor(), { timestamp: ts(2800) });
			f.records.push(log(ts(2800), 0));
			await f.job.runCycle();
			assert.equal(f.requests[1].url.searchParams.get("index"), null);
			assert.deepEqual(f.accepted, [{ timestamp: ts(2800), index: 0 }]);
			assert.deepEqual(f.job.getCursor(), { timestamp: ts(2800), index: 0 });
		});

		it(`${kind}: drops a historical timestamp's old index at the next capped window`, async (t) => {
			const day = 24 * 60 * 60;
			const f = fixture(t, kind, { timestamp: ts(100), index: 8 }, 20 * day);
			await f.job.runCycle();
			assert.equal(f.job.hasPendingWork(), true);
			const boundary = f.job.getCursor().timestamp;
			assert.notEqual(boundary, ts(100));
			assert.equal(f.job.getCursor().index, undefined);
			f.records.push(log(boundary, 0));
			await f.job.runCycle();
			assert.equal(f.requests[1].url.searchParams.get("index"), null);
			assert.deepEqual(f.accepted, [{ timestamp: boundary, index: 0 }]);
		});
	}
});
