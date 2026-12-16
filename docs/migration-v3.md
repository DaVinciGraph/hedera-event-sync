# Migrate from 2.x to 3.0

[README](../README.md) · [API reference](reference.md) · [Changelog](../CHANGELOG.md)

Version 3 reads forward without recurring overlap sweeps and drains pending pages and historical windows before returning to normal polling. Public consistency settings have been removed, and log cursors now distinguish a timestamp boundary from an accepted log.

## Remove consistency settings

Remove these fields and any imports of `ReadConsistency`:

- `defaults.overlapSeconds`
- `defaults.finalityLagSeconds`
- The complete `read.consistency` object on each query

Polling intervals, page sizes, page budgets, queue capacity, and failure recovery remain configurable. No replacement consistency option is needed.

| Query | Request range | Cursor after an empty response |
| --- | --- | --- |
| Single-contract logs without topics | Open-ended | Unchanged |
| Transactions | Open-ended | Unchanged |
| Single-contract logs with topics; multi-contract logs | Windows of at most seven days | May advance after the whole window drains, up to the window end or two hours before the catch-up pass began, whichever is earlier |

Returned logs advance the cursor immediately, including logs inside the two-hour margin. The margin neither delays processing nor adds polling cycles. Historical empty windows continue toward the catch-up target.

## Preserve optional log indexes

For logs, these positions have different meanings:

```ts
// Include every log at this timestamp, including index zero.
const initial = { timestamp: "1700000000.000000000" };

// Resume after the accepted log at index zero.
const resumed = { timestamp: "1700000000.000000000", index: 0 };
```

After an accepted log, the reader sends `timestamp=gte:T&index=gt:I`. Mirror Node treats the pair as `timestamp > T OR (timestamp = T AND index > I)`, so an index-zero log at a later timestamp remains eligible. The index is omitted for initial and synthetic timestamp boundaries.

`Cursor.index`, `ProcessedCheckpoint.index`, and runtime log parameter indexes are now optional. Preserve that distinction in storage: for example, save absence as SQL `NULL` and restore it as an omitted property. Remove any `index ?? 0` default from log checkpoint adapters. Transaction index behavior is unchanged.

Existing index-zero values may represent either an accepted log or a fabricated boundary from an older adapter. Preserve actual accepted indexes; omit the index for a known timestamp-only boundary. If the provenance is unknown, deliberately choose an inclusive boundary for the first upgrade and allow idempotent handling of a possible repeated boundary log. Do not blindly treat every stored zero as an accepted log.

See the [checkpoint adapter example](integrations.md#postgresql-store-transfers-and-resume-after-restart) for nullable storage and restore.

## Continue saving processed checkpoints

Persist `onProcessedCheckpoint` or `getProcessedCheckpoint(id)`, not the read cursor. Unfinished pagination and queued work can hold processed checkpoints behind successful handlers. Page retries, lifecycle replacement, and crashes before checkpoint persistence can still repeat work, so handler effects must remain idempotent.

Recurring overlap sweeps are gone. Records first exposed behind an advanced cursor require a deliberate backfill; the internal margin is a buffer for advancement through empty time, not an unlimited indexing-delay guarantee.

Applications upgrading from 1.x should also follow the [v2 lifecycle migration](migration-v2.md).
