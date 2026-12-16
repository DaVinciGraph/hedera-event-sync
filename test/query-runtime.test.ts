import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { HederaRestClient } from "@davincigraph/hedera-rest-client";
import { QueryRuntime } from "../src/eventSync/core/QueryRuntime";
import { HandlerRegistry } from "../src/eventSync/handlers/HandlerRegistry";
import { HookBase } from "../src/eventSync/hooks/HookBase";
import { RestClient } from "../src/eventSync/rest/RestClient";
import type { RuntimeQueryConfig } from "../src/eventSync/types/config";
import type { Process } from "../src/eventSync/types/domain";
import type { SyncTransaction, SyncTransactionsPage } from "../src/eventSync/types/mirror";

function query(): Extract<RuntimeQueryConfig, { type: "Transactions" }> {
	return {
		type: "Transactions",
		id: 61,
		title: "background supervision",
		read: {
			fetch: { network: "testnet", restProvider: "public", pollIntervalSeconds: 1, batchSize: 1, maxPagesPerCycle: 1, nextDelayMs: 0 },
			pauseAfterConsecutiveFailures: 1,
			status: { name: "RUNNING" },
		},
		params: { accountId: "0.0.98", timestamp: "1.000000000", index: 0, result: "success" },
		process: {
			pauseAfterConsecutiveFailures: 1,
			maxQueuedProcesses: 1,
			holdPeriod: "none",
			nextDelayMs: 0,
			skipTransactionTypes: [],
			unhandledTransactionPolicy: "error",
			status: { name: "RUNNING" },
		},
	};
}

describe("QueryRuntime background supervision", () => {
	it("observes an unexpected loop rejection and fails both runtime halves", async () => {
		const runtime = new QueryRuntime(
			query(),
			new RestClient({} as HederaRestClient),
			new HandlerRegistry(),
			new HookBase()
		);
		const internals = runtime as unknown as {
			readJob: { initialize: () => Promise<void>; runForever: () => Promise<void> };
		};
		internals.readJob.initialize = async () => {};
		internals.readJob.runForever = async () => { throw "read loop exploded"; };
		runtime.queue.runLoop = async () => {};

		await runtime.start();
		await new Promise<void>((resolve) => setImmediate(resolve));
		assert.equal(runtime.getReadStatus().status.name, "FAILED");
		assert.equal(runtime.getQueueStatus().status.name, "FAILED");
		assert.match(runtime.getReadStatus().status.info ?? "", /read loop exploded/);
		await runtime.stop();
	});
});

function transactionPage(transactions: SyncTransaction[], nextPage?: SyncTransactionsPage): SyncTransactionsPage {
	return {
		transactions,
		links: { next: nextPage ? "/continuation" : null },
		next: Object.assign(async () => nextPage ?? null, { url: () => nextPage ? "/continuation" : null }),
		syncWindowEnd: "10.000000000",
	} as SyncTransactionsPage;
}

function reader(runtime: QueryRuntime) {
	return (runtime as unknown as { readJob: { cycle(signal: AbortSignal): Promise<unknown> } }).readJob;
}

describe("QueryRuntime checkpoint recovery", () => {
	for (const bounded of [false, true]) {
	it(`keeps an event-derived restart checkpoint after an empty ${bounded ? "bounded" : "open-ended"} read`, async () => {
		const config = query();
		const runtimeConfig: RuntimeQueryConfig = bounded ? {
			...config, type: "Single-Contract-Logs", contract: { address: "0.0.123" }, abi: [],
			params: { timestamp: config.params.timestamp, index: config.params.index, topics: [`0x${"1".repeat(64)}`] },
			process: { ...config.process, skipEventNames: [] },
		} : config;
		const runtime = new QueryRuntime(
			runtimeConfig,
			{
				fetchTransactions: async () => transactionPage([]),
				fetchContractLogs: async () => ({ ...transactionPage([]), logs: [] }),
			} as unknown as RestClient,
			new HandlerRegistry(),
			new HookBase()
		);
		try {
			await reader(runtime).cycle(new AbortController().signal);
			assert.deepEqual(runtime.getReadStatus().cursor, bounded ? { timestamp: "10.000000000" } : { timestamp: "1.000000000", index: 0 });
			assert.deepEqual(runtime.getProcessedCheckpoint(), { timestamp: "1.000000000", index: 0 });
			await runtime.stop();
			assert.deepEqual(runtime.getProcessedCheckpoint(), { timestamp: "1.000000000", index: 0 });
		} finally {
			await runtime.stop();
		}
	});
	}

	for (const continuation of ["empty", "duplicate-only"] as const) {
		it(`releases an unfinished read checkpoint after its ${continuation} continuation commits`, async () => {
			const transaction = {
				name: "CRYPTOTRANSFER", consensus_timestamp: "5.000000000", nonce: 7,
				transaction_id: "0.0.98@5.000000000", transaction_hash: "hash",
				transfers: [], token_transfers: [], nft_transfers: [],
			} as unknown as SyncTransaction;
			const finalPage = transactionPage(continuation === "empty" ? [] : [transaction]);
			const firstPage = transactionPage([transaction], finalPage);
			let fetches = 0;
			const registry = new HandlerRegistry();
			registry.registerTransaction("CRYPTOTRANSFER", { handle() {} });
			const runtime = new QueryRuntime(
				query(),
				{ fetchTransactions: async () => { fetches++; return firstPage; } } as unknown as RestClient,
				registry,
				new HookBase()
			);
			try {
				await reader(runtime).cycle(new AbortController().signal);
				const process = (runtime.queue as unknown as { q: Process[] }).q.shift();
				assert.ok(process);
				await runtime.queue.processOne(process);
				assert.deepEqual(runtime.getProcessedCheckpoint(), { timestamp: "1.000000000", index: 0 });
				await reader(runtime).cycle(new AbortController().signal);
				assert.deepEqual(runtime.getProcessedCheckpoint(), { timestamp: "5.000000000", index: 7 });
				assert.equal(runtime.queue.length(), 0);
				assert.equal(fetches, 1, "the existing continuation is consumed without refetching the first page");
				await runtime.stop();
				assert.deepEqual(runtime.getProcessedCheckpoint(), { timestamp: "5.000000000", index: 7 });
			} finally {
				await runtime.stop();
			}
		});
	}

	it("captures the remaining same-timestamp queue barrier before stop disposes pending records", async () => {
		const config = query();
		config.process.maxQueuedProcesses = 2;
		const handler = { handle() {} };
		const registry = new HandlerRegistry();
		registry.registerTransaction("CRYPTOTRANSFER", handler);
		const runtime = new QueryRuntime(config, new RestClient({} as HederaRestClient), registry, new HookBase());
		const processes = [2, 9].map((index) => runtime.store.createProcess({
			queryId: config.id, sourceKey: `transaction:${index}`, eventName: "CRYPTOTRANSFER",
			data: {}, rawData: {}, pointerTS: "5.000000000", pointerIDX: index,
			status: "Queued", timeOfEmit: 0, createdAt: 0, updatedAt: 0,
		}));
		try {
			await runtime.queue.enqueueBatch(processes.map((process) => ({ process, handler })));
			const process = (runtime.queue as unknown as { q: Process[] }).q.shift();
			assert.ok(process);
			await runtime.queue.processOne(process);
			const checkpoint = { timestamp: "4.999999999", index: 0 };
			assert.deepEqual(runtime.getProcessedCheckpoint(), checkpoint);
			await runtime.stop();
			assert.equal(runtime.queue.length(), 0);
			assert.deepEqual(runtime.getProcessedCheckpoint(), checkpoint);
		} finally {
			await runtime.stop();
		}
	});
});
