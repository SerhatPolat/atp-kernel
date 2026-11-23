import { randomUUID } from "node:crypto";
import type {
  AuditEvent,
  JsonValue,
  OutboxExecutor,
  OutboxRecord,
  StoreAdapter,
  TelemetryEvent,
  TelemetryHook,
} from "./types.js";

export interface OutboxOptions {
  readonly baseBackoffMs?: number;
  readonly maxBackoffMs?: number;
  readonly leaseMs?: number;
}
export interface DispatchResult {
  readonly claimed: number;
  readonly succeeded: number;
  readonly failed: number;
}
export interface OutboxWorkerOptions {
  readonly workerId: string;
  readonly batchSize?: number;
  readonly pollIntervalMs?: number;
  readonly signal?: AbortSignal;
}

/** Workers should use unique IDs and run dispatchBatch repeatedly. Delivery is at least once. */
export class OutboxDispatcher {
  private executors = new Map<string, OutboxExecutor>();
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly leaseMs: number;
  constructor(
    private readonly store: StoreAdapter,
    options: OutboxOptions = {},
    private readonly onEvent?: TelemetryHook
  ) {
    this.baseBackoffMs = options.baseBackoffMs ?? 1_000;
    this.maxBackoffMs = options.maxBackoffMs ?? 60_000;
    this.leaseMs = options.leaseMs ?? 30_000;
    if (
      !Number.isFinite(this.baseBackoffMs) ||
      this.baseBackoffMs < 0 ||
      !Number.isFinite(this.maxBackoffMs) ||
      this.maxBackoffMs < 0
    )
      throw new RangeError(
        "Outbox backoff values must be finite and non-negative"
      );
    if (!Number.isFinite(this.leaseMs) || this.leaseMs <= 0)
      throw new RangeError("Outbox leaseMs must be finite and positive");
  }
  register(actionType: string, executor: OutboxExecutor): void {
    if (this.executors.has(actionType))
      throw new Error(`Outbox executor already registered: ${actionType}`);
    this.executors.set(actionType, executor);
  }
  async dispatchBatch(
    workerId = `outbox-${randomUUID()}`,
    limit = 20
  ): Promise<DispatchResult> {
    if (!workerId.trim()) throw new Error("workerId must be non-empty");
    if (!Number.isInteger(limit) || limit < 0)
      throw new RangeError("limit must be a non-negative integer");
    const records = await this.store.claimOutbox(
      workerId,
      Date.now(),
      this.leaseMs,
      limit
    );
    let succeeded = 0,
      failed = 0;
    for (const record of records) {
      let actionError: unknown,
        actionSucceeded = false;
      try {
        const executor = this.executors.get(record.actionType);
        if (!executor)
          throw new Error(
            `No outbox executor registered for ${record.actionType}`
          );
        await executor.execute(record.payload, record.idempotencyKey);
        actionSucceeded = true;
      } catch (error) {
        actionError = error;
      }
      if (actionSucceeded) {
        try {
          await this.store.settleOutbox(
            record.id,
            workerId,
            "succeeded",
            Date.now()
          );
          succeeded++;
          await this.bestEffortAudit(
            record.transactionId,
            record.agentId,
            "outbox_action_succeeded",
            {
              actionType: record.actionType,
              idempotencyKey: record.idempotencyKey,
            }
          );
        } catch (error) {
          failed++;
          await this.bestEffortAudit(
            record.transactionId,
            record.agentId,
            "outbox_action_failed",
            {
              actionType: record.actionType,
              idempotencyKey: record.idempotencyKey,
              error: error instanceof Error ? error.message : String(error),
              settlementFailed: true,
            }
          );
        }
      } else {
        const delay = Math.min(
          this.maxBackoffMs,
          this.baseBackoffMs *
            2 ** Math.min(30, Math.max(0, record.attempts - 1))
        );
        const message =
          actionError instanceof Error
            ? actionError.message
            : String(actionError);
        try {
          await this.store.settleOutbox(
            record.id,
            workerId,
            "failed",
            Date.now() + delay,
            message
          );
        } catch {
          /* Lease may have been fenced; the current owner or lease expiry will recover it. */
        }
        failed++;
        await this.bestEffortAudit(
          record.transactionId,
          record.agentId,
          "outbox_action_failed",
          {
            actionType: record.actionType,
            idempotencyKey: record.idempotencyKey,
            error: message,
            nextAttemptInMs: delay,
          }
        );
      }
    }
    return { claimed: records.length, succeeded, failed };
  }
  async runWorker(options: OutboxWorkerOptions): Promise<void> {
    const batchSize = options.batchSize ?? 20,
      pollIntervalMs = options.pollIntervalMs ?? 1_000;
    if (!Number.isInteger(batchSize) || batchSize < 1)
      throw new RangeError("batchSize must be a positive integer");
    if (!Number.isFinite(pollIntervalMs) || pollIntervalMs < 0)
      throw new RangeError("pollIntervalMs must be finite and non-negative");
    if (!options.workerId.trim()) throw new Error("workerId must be non-empty");
    let consecutiveErrors = 0;
    while (!options.signal?.aborted) {
      try {
        const result = await this.dispatchBatch(options.workerId, batchSize);
        consecutiveErrors = 0;
        if (result.claimed === 0 && !options.signal?.aborted)
          await this.wait(pollIntervalMs, options.signal);
      } catch (error) {
        consecutiveErrors++;
        const delay = Math.min(
          this.maxBackoffMs,
          this.baseBackoffMs * 2 ** Math.min(30, consecutiveErrors - 1)
        );
        try {
          void Promise.resolve(
            this.onEvent?.({
              name: "outbox_worker_error",
              timestamp: Date.now(),
              data: {
                workerId: options.workerId,
                error: error instanceof Error ? error.message : String(error),
                retryInMs: delay,
              },
            })
          ).catch(() => undefined);
        } catch {
          /* Telemetry is observational only. */
        }
        await this.wait(delay, options.signal);
      }
    }
  }
  getHistory(transactionId?: string): Promise<readonly OutboxRecord[]> {
    return this.store.getOutbox(transactionId);
  }
  private async wait(ms: number, signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return;
    await new Promise<void>((resolve) => {
      const timer = setTimeout(done, ms);
      timer.unref?.();
      function done() {
        clearTimeout(timer);
        signal?.removeEventListener("abort", done);
        resolve();
      }
      signal?.addEventListener("abort", done, { once: true });
      if (signal?.aborted) done();
    });
  }
  private async audit(
    transactionId: string,
    agentId: string,
    type: AuditEvent["type"],
    data: Record<string, JsonValue>
  ): Promise<void> {
    const event: AuditEvent = {
      sequence: 0,
      timestamp: Date.now(),
      transactionId,
      agentId,
      type,
      data,
    };
    await this.store.appendAudit(event);
    try {
      void Promise.resolve(
        this.onEvent?.({
          name: type,
          timestamp: event.timestamp,
          transactionId,
          agentId,
          data,
        })
      ).catch(() => undefined);
    } catch {
      /* Telemetry is observational only. */
    }
  }
  private async bestEffortAudit(
    transactionId: string,
    agentId: string,
    type: AuditEvent["type"],
    data: Record<string, JsonValue>
  ): Promise<void> {
    try {
      await this.audit(transactionId, agentId, type, data);
    } catch {
      /* A failed audit append must not abort a batch. */
    }
  }
}
