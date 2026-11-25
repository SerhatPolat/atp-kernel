# ATP Kernel

ATP (Agent Transaction Protocol) Kernel is a TypeScript transaction coordinator for agent-driven workflows. It gives asynchronous handlers an optimistic, versioned workspace and commits their state changes together with outbox actions and compensation dismissal. It includes an in-memory store for single-process use and a file-backed SQLite store for persistence.

## Quick start

```ts
import { AgentTransactionKernel } from "./dist/src/index.js";

const kernel = new AgentTransactionKernel({ maxRetries: 5 });

const result = await kernel.run("inventory-agent", async (tx) => {
  const current = Number((await tx.get("inventory:item-42")) ?? 0);
  await tx.set("inventory:item-42", current - 1);
  return current - 1;
});

console.log(result.value, result.transactionId, result.attempts);
```

The example uses the default `InMemoryStore`; its data is lost when the process exits. Build the project before running this JavaScript example so `dist/src/index.js` exists. `src/index.ts` is the public barrel export; `package.json` does not currently declare a published package entry point.

### Persistent SQLite store

```ts
import { AgentTransactionKernel, SqliteStore } from "./dist/src/index.js";

const store = new SqliteStore("./atp.sqlite");
const kernel = new AgentTransactionKernel({ store });

try {
  const result = await kernel.run("inventory-agent", async (tx) => {
    const current = Number((await tx.get("inventory:item-42")) ?? 0);
    await tx.set("inventory:item-42", current - 1);
    return current - 1;
  });
  console.log(result);
} finally {
  store.close();
}
```

`SqliteStore` creates and initializes its schema when constructed. Use `":memory:"` in place of the path for a SQLite database that exists only for the lifetime of that store instance. SQLite calls use Node's synchronous API internally and can block the event loop.

## How a transaction works

`AgentTransactionKernel.run(agentId, handler, options?)` creates a transaction ID (a UUID unless supplied), reads a store snapshot, and gives the handler a `TransactionContext`. Reads and writes are staged in a fresh workspace. At commit, the store checks the versions read by that attempt and atomically applies its writes if those versions still match.

If versions changed, the attempt rolls back and the kernel may rerun the handler against a fresh snapshot. The handler can run more than once, so keep it focused on reading and staging changes. Do not perform non-idempotent external side effects inside it; use `tx.afterCommit()` for work that should be dispatched after a successful commit.

The result is `{ value, transactionId, attempts }`. A failed run rejects with its failure. The transaction's operational methods are usable only while its handler attempt is active; read-only fields such as `id`, `agentId`, `state`, and `signal` remain accessible afterward.

### Transaction context

- `tx.get(key)` returns the attempt's staged write or deletion when present; otherwise it reads the attempt's snapshot and records the observed version for conflict detection. It returns `undefined` for a missing or deleted key.
- `tx.set(key, value)` stages a JSON-compatible value; it also records the snapshot version if the key has not already been read.
- `tx.delete(key)` stages a deletion. Deletes retain a versioned tombstone internally so later writes detect stale reads.
- `tx.acquire(intents)` acquires resource scopes through the configured lock provider.
- `tx.afterCommit(actionType, payload, idempotencyKey)` stages an outbox action. The action record is inserted atomically with state writes and runs only after a successful commit.
- `tx.compensate(actionType, payload, idempotencyKey)` records a recovery action. If the transaction ultimately fails, recovery can execute it; a successful commit dismisses its compensation records as part of the atomic commit.
- `tx.signal` is the transaction's `AbortSignal`.

Values and payloads are intended to be JSON data.

## Retries, cancellation, and commit IDs

Kernel options and per-run options support retry limits and timeouts. Kernel defaults are:

| Option             |  Default | Meaning                                                                                                           |
| ------------------ | -------: | ----------------------------------------------------------------------------------------------------------------- |
| `maxRetries`       |      `3` | Retries after optimistic conflicts and, by default, lock timeouts; a value of 3 permits up to 4 handler attempts. |
| `timeoutMs`        | `10_000` | Timeout passed to lock acquisition.                                                                               |
| `retryBaseDelayMs` |     `10` | Starting bound for randomized exponential retry delays.                                                           |
| `retryMaxDelayMs`  |  `1_000` | Maximum retry delay.                                                                                              |
| `commitRetries`    |      `1` | Additional attempts after a `compareAndCommit()` error when receipt lookup finds no receipt or fails.             |
| `retryLockTimeout` |   `true` | Whether a lock timeout is retried with a fresh transaction attempt.                                               |

`run()` options can override `maxRetries`, `timeoutMs`, `signal`, and `transactionId`. The signal is passed to the lock provider; cancellation while waiting depends on that provider honoring it. The default lock manager honors the signal. The kernel checks it during retry delays and again before commit. It does not forcibly interrupt an in-progress handler; handlers can observe `tx.signal` and should cooperate with cancellation for their own asynchronous work.

Use a stable `transactionId` when the caller needs to reconcile an uncertain commit after a lost response. The built-in stores fingerprint commit requests, replay identical committed requests, and reject reuse of an ID with different commit contents. Custom stores must provide idempotent replay for identical requests. If a later `run()` starts with an ID that already has a receipt, it throws `TransactionAlreadyCommittedError` with that receipt rather than running the handler. Keep calls with the same ID single-flight. Concurrent calls can both execute their handlers before either commit becomes visible. If the second call's commit request differs and the store rejects it, the kernel's reconciliation path can still treat the first call's receipt as proof that the second request committed. The second call may return its own handler value even though its distinct commit request was not applied; any differing writes or outbox actions from that request were not committed. The kernel currently checks only whether a receipt exists, not whether its request fingerprint matches.

## Locks

The default `ScopeLockManager` grants all requested intents together, orders intents consistently, and supports timeout and cancellation. It scans the queue for grantable requests, so a later request can be granted while an earlier conflicting request remains blocked; strict FIFO fairness is not guaranteed. Scopes overlap when one colon-delimited scope is a prefix of the other, and only when their `resourceId` values match. For example, `repo:auth` overlaps `repo:auth:login`. The kernel recognizes retryable lock timeouts when the provider throws the exported `LockTimeoutError` class.

Each `AgentTransactionKernel` creates its own default lock manager. Separate kernel instances do not coordinate through their defaults. To coordinate locks across kernels in one process, pass them the same `LockProvider` instance. Cross-process coordination requires providers backed by a shared coordination system; SQLite persistence does not make default locks shared. A custom provider should provide bounded acquisition, safe expiry or fencing after process loss, and idempotent release. The kernel does not detect deadlocks caused by acquiring scopes in separate calls.

Optimistic version checks still guard the store commit. Locks coordinate callers that use the lock provider; they do not replace the store's version checks.

## After-commit outbox

Register an executor for each action type, then dispatch actions with a batch or a worker:

```ts
kernel.outbox.register("send-notification", {
  execute: async (payload, idempotencyKey) => {
    // Deliver the notification. Make the operation idempotent by idempotencyKey.
  },
});

await kernel.run("notification-agent", async (tx) => {
  await tx.set("jobs:42", { status: "ready" });
  tx.afterCommit("send-notification", { jobId: "42" }, "notify-job-42");
});

const batch = await kernel.outbox.dispatchBatch("worker-1", 20);
// For a long-running worker, pass a signal that you can abort during shutdown:
const controller = new AbortController();
const worker = kernel.outbox.runWorker({
  workerId: "worker-1",
  signal: controller.signal,
});
// Later, during shutdown: controller.abort(); await worker;
```

Delivery is **at least once**, not exactly once. Executors should be idempotent because a worker can complete an external action and then lose its lease or fail to persist settlement. Failed actions remain eligible for retry after exponential backoff; expired running leases can be reclaimed. Use unique worker IDs when workers may overlap. Outbox defaults are a 1-second base backoff, 60-second maximum backoff, and 30-second lease. `dispatchBatch()` defaults to a generated worker ID and a batch size of 20.

`runWorker()` observes its signal between batches and during polling waits. Aborting the signal does not interrupt an active batch or executor; the worker promise resolves after the current batch returns.

## Compensation and recovery

Register a compensation executor on `kernel.recovery` for each compensation type. The executor receives the JSON payload and idempotency key. `kernel.recovery.recover(transactionId?)` makes one pass over pending, failed, and running records, and reports `{ succeeded, failed }`. Failed work stays recoverable for later calls; there is no built-in attempt limit. Executors should be idempotent because execution may finish before its completion status is persisted. `kernel.recovery.getHistory(transactionId?)` reads the records, and `kernel.recovery.dismiss(id)` dismisses an eligible record.

Compensations are persisted when registered, before the enclosing transaction commits. A successful transaction dismisses them atomically with its writes; when a handler attempt reaches a terminal rollback, the kernel runs recovery for that transaction. During optimistic/configured lock-timeout retries, the current attempt's compensation is kept for reuse rather than immediately executed.

Recovery sweeps can see records from transactions that are still in progress. If a sweep marks such a record running or completes it before the transaction commits, the commit may fail because the store can no longer dismiss that record. The store does not atomically claim or fence compensation records, so overlapping sweeps can execute the same action concurrently. Coordinate recovery with active transactions and other sweepers, and make compensation executors idempotent.

## Stores and adapter requirements

- `InMemoryStore` is atomic within one JavaScript process and keeps state only in memory.
- `SqliteStore` stores versioned state, commit receipts, audit events, compensations, and outbox records in a SQLite database. Its atomic commit uses a SQLite transaction, including state writes, outbox inserts, compensation dismissals, and the receipt.
- `StoreAdapter` is exported for custom adapters. Its contract requires atomic commits and receipts, idempotent commit replay, compensation uniqueness by transaction and idempotency key, and leased/fenced outbox claims and settlements.

Both built-in stores expose retention helpers: `pruneCompleted(before)` removes old completed outbox and compensation records and eligible commit receipts; `pruneAudit(before)` removes audit events older than the given timestamp in milliseconds. Pruning commit receipts affects how long an old transaction ID can be recognized as already committed.

## Audit and telemetry

Audit events are persisted by the store and can be read through `store.getAudit(transactionId?)`. The optional `onEvent` kernel hook receives telemetry for transaction, lock, recovery, and outbox events. Telemetry is observational: hook failures are swallowed and do not change transaction results.

## Project layout

| File                        | Purpose                                                              |
| --------------------------- | -------------------------------------------------------------------- |
| `src/index.ts`              | Public barrel exports.                                               |
| `src/kernel.ts`             | Transaction lifecycle, optimistic retries, audit, and kernel wiring. |
| `src/types.ts`              | Generic types and interfaces.                                        |
| `src/store.ts`              | In-memory store implementation.                                      |
| `src/sqlite-store.ts`       | SQLite-backed store implementation and schema.                       |
| `src/workspace.ts`          | Per-attempt read/write staging                                       |
| `src/concurrency.ts`        | Scope overlap rules and in-process lock manager.                     |
| `src/outbox.ts`             | Outbox dispatcher and worker loop.                                   |
| `src/recovery.ts`           | Compensation recording and recovery.                                 |
| `src/commit-fingerprint.ts` | Canonical commit-request fingerprinting for idempotent replay.       |
| `src/example.ts`            | Runnable optimistic concurrency and hierarchical lock example.       |
| `test/`                     | Vitest testing for kernel behavior and SQLite store.                 |

## Requirements

- Node.js **22.13.0 or newer**. SQLite storage uses Node's built-in `node:sqlite` API.
- npm.

## Install and run

```sh
npm install
npm run typecheck  # Type check without emitting
npm test           # Run the Vitest tests
npm run build      # Compile to dist/
npm run example    # Build and run the compiled example
```
