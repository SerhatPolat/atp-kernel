import { createHash, randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import {
  LockCancelledError,
  LockTimeoutError,
  ScopeLockManager,
} from "./concurrency.js";
import { OutboxDispatcher, type OutboxOptions } from "./outbox.js";
import { RecoveryEngine } from "./recovery.js";
import { InMemoryStore } from "./store.js";
import { TransactionWorkspace } from "./workspace.js";
import type {
  AuditEvent,
  CommitResult,
  FailureKind,
  Intent,
  JsonValue,
  LockProvider,
  OutboxRecord,
  StoreAdapter,
  TelemetryEvent,
  TelemetryHook,
  TransactionContext,
  TransactionOptions,
  TransactionResult,
  TxState,
} from "./types.js";
import { StoreAdapterError as AdapterError } from "./types.js";

export class ConflictError extends Error {
  constructor(readonly keys: readonly string[]) {
    super(`Concurrent write conflict: ${keys.join(", ")}`);
    this.name = "ConflictError";
  }
}
export class LifecycleError extends Error {
  constructor(state: TxState, operation: string) {
    super(`Cannot ${operation} while transaction is ${state}`);
    this.name = "LifecycleError";
  }
}
export class TransactionAlreadyCommittedError extends Error {
  constructor(
    readonly transactionId: string,
    readonly receipt: Extract<CommitResult, { readonly ok: true }>
  ) {
    super(`Transaction ${transactionId} has already committed`);
    this.name = "TransactionAlreadyCommittedError";
  }
}
export interface KernelOptions {
  readonly store?: StoreAdapter;
  readonly lockProvider?: LockProvider;
  readonly outbox?: OutboxOptions;
  readonly maxRetries?: number;
  readonly timeoutMs?: number;
  readonly retryBaseDelayMs?: number;
  readonly retryMaxDelayMs?: number;
  /** Additional attempts for an ambiguous commit error. Defaults to 1 because outages usually outlast a retry window; increase for intermittent backends. */
  readonly commitRetries?: number;
  readonly retryLockTimeout?: boolean;
  readonly onEvent?: TelemetryHook;
}
interface TransactionHooks {
  readonly acquireLocks: (intents: readonly Intent[]) => Promise<void>;
  readonly recordCompensation: (
    type: string,
    payload: JsonValue,
    key: string
  ) => Promise<boolean>;
  readonly audit: (
    type: AuditEvent["type"],
    data: Record<string, JsonValue>
  ) => Promise<void>;
}
const transitionState = Symbol("transitionState");
const transitions: Readonly<Record<TxState, readonly TxState[]>> = {
  created: ["active", "failed"],
  active: ["committing", "rolling_back"],
  committing: ["committed", "rolling_back"],
  committed: [],
  rolling_back: ["rolled_back", "failed"],
  rolled_back: [],
  failed: [],
};

class Transaction implements TransactionContext {
  readonly id: string;
  readonly agentId: string;
  readonly signal: AbortSignal;
  private currentState: TxState = "created";
  private actions: OutboxRecord[] = [];

  constructor(
    id: string,
    agentId: string,
    signal: AbortSignal,
    private readonly workspace: TransactionWorkspace,
    private readonly hooks: TransactionHooks
  ) {
    this.id = id;
    this.agentId = agentId;
    this.signal = signal;
  }
  get state(): TxState {
    return this.currentState;
  }
  private assertActive(): void {
    if (this.currentState !== "active")
      throw new LifecycleError(this.currentState, "access transaction");
  }
  [transitionState](next: TxState): void {
    if (!transitions[this.currentState].includes(next))
      throw new LifecycleError(this.currentState, `transition to ${next}`);
    this.currentState = next;
  }
  async get(key: string): Promise<JsonValue | undefined> {
    this.assertActive();
    return this.workspace.get(key);
  }
  async set(key: string, value: JsonValue): Promise<void> {
    this.assertActive();
    await this.workspace.set(key, value);
    await this.hooks.audit("write_staged", { key });
  }
  async delete(key: string): Promise<void> {
    this.assertActive();
    await this.workspace.delete(key);
    await this.hooks.audit("delete_staged", { key });
  }
  async acquire(intents: readonly Intent[]): Promise<void> {
    this.assertActive();
    await this.hooks.acquireLocks(intents);
    await this.hooks.audit("lock_acquired", { count: intents.length });
  }
  afterCommit(
    actionType: string,
    payload: JsonValue,
    idempotencyKey: string
  ): void {
    this.assertActive();
    if (!actionType.trim() || !idempotencyKey.trim())
      throw new Error(
        "afterCommit requires a non-empty action type and idempotency key"
      );
    if (this.actions.some((item) => item.idempotencyKey === idempotencyKey))
      throw new Error(
        `Duplicate after-commit idempotency key: ${idempotencyKey}`
      );
    const now = Date.now();
    this.actions.push({
      id: stableId("outbox", this.id, idempotencyKey),
      transactionId: this.id,
      agentId: this.agentId,
      actionType,
      payload: structuredClone(payload),
      idempotencyKey,
      status: "pending",
      attempts: 0,
      createdAt: now,
      availableAt: now,
      leaseUntil: null,
    });
  }
  outboxActions(): readonly OutboxRecord[] {
    return this.actions.map((record) => structuredClone(record));
  }
  async compensate(
    type: string,
    payload: JsonValue,
    key: string
  ): Promise<void> {
    if (!type.trim() || !key.trim())
      throw new Error(
        "compensate requires a non-empty action type and idempotency key"
      );
    this.assertActive();
    if (await this.hooks.recordCompensation(type, payload, key))
      await this.hooks.audit("compensation_registered", {
        actionType: type,
        idempotencyKey: key,
      });
  }
}

export class AgentTransactionKernel {
  readonly store: StoreAdapter;
  readonly recovery: RecoveryEngine;
  readonly outbox: OutboxDispatcher;
  private readonly locks: LockProvider;
  private readonly maxRetries: number;
  private readonly timeoutMs: number;
  private readonly retryBaseDelayMs: number;
  private readonly retryMaxDelayMs: number;
  private readonly commitRetries: number;
  private readonly retryLockTimeout: boolean;
  private readonly onEvent: TelemetryHook | undefined;

  constructor(options: KernelOptions = {}) {
    this.store = options.store ?? new InMemoryStore();
    this.locks = options.lockProvider ?? new ScopeLockManager();
    this.onEvent = options.onEvent;
    this.recovery = new RecoveryEngine(this.store, this.onEvent);
    this.outbox = new OutboxDispatcher(
      this.store,
      options.outbox,
      this.onEvent
    );
    this.maxRetries = options.maxRetries ?? 3;
    this.timeoutMs = options.timeoutMs ?? 10_000;
    this.retryBaseDelayMs = options.retryBaseDelayMs ?? 10;
    this.retryMaxDelayMs = options.retryMaxDelayMs ?? 1_000;
    this.commitRetries = options.commitRetries ?? 1;
    this.retryLockTimeout = options.retryLockTimeout ?? true;
    if (!Number.isInteger(this.maxRetries) || this.maxRetries < 0)
      throw new RangeError("maxRetries must be a non-negative integer");
    if (!Number.isInteger(this.commitRetries) || this.commitRetries < 0)
      throw new RangeError("commitRetries must be a non-negative integer");
    if (this.retryBaseDelayMs < 0 || this.retryMaxDelayMs < 0)
      throw new RangeError("Retry delays must be non-negative");
  }

  async run<T>(
    agentId: string,
    handler: (tx: TransactionContext) => Promise<T>,
    options: TransactionOptions = {}
  ): Promise<TransactionResult<T>> {
    const transactionId = options.transactionId ?? randomUUID();
    if (!transactionId.trim())
      throw new Error("transactionId must be non-empty");
    const retries = options.maxRetries ?? this.maxRetries;
    if (!Number.isInteger(retries) || retries < 0)
      throw new RangeError("maxRetries must be a non-negative integer");
    const signal = options.signal ?? new AbortController().signal;
    const compensationIds: string[] = [];
    const compensationKeys = new Map<
      string,
      { actionType: string; payload: JsonValue }
    >();
    let finalError: unknown;
    const emit = async (
      type: AuditEvent["type"],
      data: Record<string, JsonValue>
    ): Promise<void> => {
      const event: AuditEvent = {
        sequence: 0,
        timestamp: Date.now(),
        transactionId,
        agentId,
        type,
        data,
      };
      try {
        await this.store.appendAudit(event);
      } catch (error) {
        throw new AdapterError("appendAudit", error);
      }
      this.publish({
        name: type,
        timestamp: event.timestamp,
        transactionId,
        agentId,
        data,
      });
    };

    if (options.transactionId) {
      let receipt;
      try {
        receipt = await this.store.getCommitReceipt(transactionId);
      } catch (error) {
        const storeError = new AdapterError("getCommitReceipt", error);
        await this.bestEffortAudit(emit, "transaction_failed", {
          attempt: 0,
          phase: "receipt_lookup",
          kind: classify(storeError),
        });
        throw storeError;
      }
      if (receipt) {
        await this.bestEffortAudit(emit, "transaction_commit_reconciled", {
          alreadyCommitted: true,
        });
        throw new TransactionAlreadyCommittedError(transactionId, receipt);
      }
    }

    for (let attempt = 1; attempt <= retries + 1; attempt++) {
      if (signal.aborted) throw new LockCancelledError();
      let transaction: Transaction | undefined;
      let workspace: TransactionWorkspace | undefined;
      try {
        workspace = new TransactionWorkspace(
          this.store,
          await this.readSnapshot()
        );
        transaction = new Transaction(
          transactionId,
          agentId,
          signal,
          workspace,
          {
            acquireLocks: (intents) =>
              this.locks.acquire(
                transactionId,
                intents,
                options.timeoutMs ?? this.timeoutMs,
                signal
              ),
            recordCompensation: async (type, payload, key) => {
              const existing = compensationKeys.get(key);
              if (existing) {
                if (
                  existing.actionType !== type ||
                  !isDeepStrictEqual(existing.payload, payload)
                )
                  throw new Error(
                    `Compensation idempotency key ${key} was reused with a different action`
                  );
                return false;
              }
              const id = stableId("compensation", transactionId, key);
              await this.recovery.record({
                id,
                transactionId,
                agentId,
                actionType: type,
                payload,
                idempotencyKey: key,
              });
              compensationIds.push(id);
              compensationKeys.set(key, {
                actionType: type,
                payload: structuredClone(payload),
              });
              return true;
            },
            audit: emit,
          }
        );
        await emit("transaction_started", { attempt });
        transaction[transitionState]("active");
        const value = await handler(transaction);
        if (signal.aborted) throw new LockCancelledError();
        transaction[transitionState]("committing");
        const request = workspace.commitRequest(
          transactionId,
          transaction.outboxActions(),
          compensationIds
        );
        const result = await this.commitWithRetry(request, signal);
        if (!result.ok) throw new ConflictError(result.conflicts);

        // The state, outbox records, and compensation dismissal are committed atomically.
        transaction[transitionState]("committed");
        await this.bestEffortAudit(emit, "transaction_committed", {
          attempt,
          writes: workspace.writeCount,
          outbox: transaction.outboxActions().length,
        });
        await this.releaseLocks(transactionId, emit);
        return { value, transactionId, attempts: attempt };
      } catch (caught) {
        const error =
          signal.aborted && !(caught instanceof LockCancelledError)
            ? new LockCancelledError()
            : caught;
        finalError = error;
        if (!transaction) {
          await this.bestEffortAudit(emit, "transaction_failed", {
            attempt,
            phase: "snapshot",
            kind: classify(error),
          });
          break;
        }
        const conflict = error instanceof ConflictError;
        const timeoutError = error instanceof LockTimeoutError;
        const retryable =
          (conflict || (timeoutError && this.retryLockTimeout)) &&
          attempt <= retries &&
          !signal.aborted;
        const canRollBack =
          transaction.state === "active" || transaction.state === "committing";
        if (canRollBack) transaction[transitionState]("rolling_back");
        if (canRollBack)
          await this.bestEffortAudit(emit, "transaction_rolled_back", {
            attempt,
            kind: classify(error),
          });

        let compensationFailures = 0;
        if (!retryable && canRollBack) {
          try {
            compensationFailures = (await this.recovery.recover(transactionId))
              .failed;
          } catch {
            compensationFailures++;
          }
        }
        if (transaction.state === "rolling_back")
          transaction[transitionState](retryable ? "rolled_back" : "failed");
        else if (transaction.state === "created")
          transaction[transitionState]("failed");
        if (!retryable)
          await this.bestEffortAudit(emit, "transaction_failed", {
            attempt,
            kind: classify(error),
            compensationFailures,
          });
        await this.releaseLocks(transactionId, emit);
        if (!retryable) break;

        const cap = Math.min(
          this.retryMaxDelayMs,
          this.retryBaseDelayMs * 2 ** Math.min(30, attempt - 1)
        );
        const delay = Math.floor(Math.random() * (cap + 1));
        try {
          await abortableDelay(delay, signal);
        } catch (retryError) {
          finalError = new LockCancelledError({ cause: retryError });
          await this.bestEffortAudit(emit, "transaction_failed", {
            attempt,
            kind: "cancelled",
            compensationFailures: 0,
            retryCause: String(error),
          });
          break;
        }
      }
    }
    throw finalError instanceof Error
      ? finalError
      : new Error(String(finalError));
  }

  private publish(event: TelemetryEvent): void {
    try {
      void Promise.resolve(this.onEvent?.(event)).catch(() => undefined);
    } catch {
      /* Telemetry must not alter transaction results. */
    }
  }
  private async readSnapshot() {
    try {
      return await this.store.snapshot();
    } catch (error) {
      throw new AdapterError("snapshot", error);
    }
  }
  private async commitWithRetry(
    request: Parameters<StoreAdapter["compareAndCommit"]>[0],
    signal: AbortSignal
  ): Promise<CommitResult> {
    for (let attempt = 0; attempt <= this.commitRetries; attempt++) {
      try {
        return await this.store.compareAndCommit(request);
      } catch (error) {
        try {
          const receipt = await this.store.getCommitReceipt(
            request.transactionId
          );
          if (receipt) return receipt;
        } catch {
          /* Retry the identical request; the adapter must make transactionId idempotent. */
        }
        if (signal.aborted) throw new LockCancelledError({ cause: error });
        if (attempt === this.commitRetries)
          throw new AdapterError("compareAndCommit", error);
        const cap = Math.min(
          this.retryMaxDelayMs,
          this.retryBaseDelayMs * 2 ** Math.min(30, attempt)
        );
        await abortableDelay(Math.floor(Math.random() * (cap + 1)), signal);
      }
    }
    throw new AdapterError(
      "compareAndCommit",
      new Error("Commit retry loop exhausted")
    );
  }
  private async bestEffortAudit(
    emit: (
      type: AuditEvent["type"],
      data: Record<string, JsonValue>
    ) => Promise<void>,
    type: AuditEvent["type"],
    data: Record<string, JsonValue>
  ): Promise<void> {
    try {
      await emit(type, data);
    } catch {
      /* The committed/failed outcome takes precedence over an audit transport error. */
    }
  }
  private async releaseLocks(
    transactionId: string,
    emit: (
      type: AuditEvent["type"],
      data: Record<string, JsonValue>
    ) => Promise<void>
  ): Promise<void> {
    try {
      await this.locks.release(transactionId);
    } catch (error) {
      await this.bestEffortAudit(emit, "lock_release_failed", {
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }
}

export function classify(error: unknown): FailureKind {
  if (error instanceof ConflictError) return "conflict";
  if (error instanceof LockTimeoutError) return "timeout";
  if (error instanceof LockCancelledError) return "cancelled";
  if (error instanceof LifecycleError) return "lifecycle";
  if (error instanceof AdapterError) return "store";
  return error instanceof Error ? "handler" : "unknown";
}

async function abortableDelay(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) throw new LockCancelledError();
  await new Promise<void>((resolve, reject) => {
    // This is awaited foreground work; unref could let Node exit before run() settles.
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = (): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
      reject(new LockCancelledError());
    };
    signal.addEventListener("abort", onAbort, { once: true });
    if (signal.aborted) onAbort();
  });
}

function stableId(
  namespace: string,
  transactionId: string,
  idempotencyKey: string
): string {
  const digest = createHash("sha256")
    .update(JSON.stringify([namespace, transactionId, idempotencyKey]))
    .digest("hex");
  return `${namespace}_${digest}`;
}
