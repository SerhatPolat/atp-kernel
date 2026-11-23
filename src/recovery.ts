import { StoreAdapterError } from "./types.js";
import type {
  AuditEvent,
  CompensationExecutor,
  CompensationRecord,
  JsonValue,
  StoreAdapter,
  TelemetryEvent,
  TelemetryHook,
} from "./types.js";

export class RecoveryEngine {
  private executors = new Map<string, CompensationExecutor>();
  constructor(
    private readonly store: StoreAdapter,
    private readonly onEvent?: TelemetryHook
  ) {}

  register(type: string, executor: CompensationExecutor): void {
    if (this.executors.has(type))
      throw new Error(`Executor already registered: ${type}`);
    this.executors.set(type, executor);
  }

  async record(input: {
    id: string;
    transactionId: string;
    agentId: string;
    actionType: string;
    payload: JsonValue;
    idempotencyKey: string;
  }): Promise<void> {
    const record: CompensationRecord = {
      ...input,
      status: "pending",
      attempts: 0,
      createdAt: Date.now(),
    };
    try {
      await this.store.putCompensation(record);
    } catch (error) {
      if (error instanceof StoreAdapterError) throw error;
      throw new StoreAdapterError("putCompensation", error);
    }
  }

  async recover(
    transactionId?: string
  ): Promise<{ succeeded: number; failed: number }> {
    let succeeded = 0;
    let failed = 0;
    for (const record of await this.store.listPendingCompensations()) {
      if (transactionId && record.transactionId !== transactionId) continue;
      let actionError: unknown;
      let actionFailed = false;
      try {
        await this.store.updateCompensation(record.id, "running");
        const executor = this.executors.get(record.actionType);
        if (!executor)
          throw new Error(
            `No compensation executor registered for ${record.actionType}`
          );
        await executor.execute(record.payload, record.idempotencyKey);
      } catch (error) {
        actionFailed = true;
        actionError = error;
      }
      if (actionFailed) {
        const message =
          actionError instanceof Error
            ? actionError.message
            : String(actionError);
        try {
          await this.store.updateCompensation(record.id, "failed", message);
        } catch {
          /* Keep the record recoverable for a later pass. */
        }
        await this.bestEffortAudit(record, "compensation_failed", {
          actionType: record.actionType,
          attempts: record.attempts + 1,
          error: message,
        });
        failed++;
      } else {
        try {
          await this.store.updateCompensation(record.id, "succeeded");
          succeeded++;
          await this.bestEffortAudit(record, "compensation_succeeded", {
            actionType: record.actionType,
            attempts: record.attempts + 1,
          });
        } catch {
          // The executor may have completed while its status update failed; idempotency is required on the next recovery pass.
          failed++;
          await this.bestEffortAudit(record, "compensation_failed", {
            actionType: record.actionType,
            attempts: record.attempts + 1,
            error: "Unable to persist compensation completion",
          });
        }
      }
    }
    return { succeeded, failed };
  }

  getHistory(transactionId?: string): Promise<readonly CompensationRecord[]> {
    return this.store.getCompensations(transactionId);
  }

  /** One pass per eligible record; failed actions retry on later calls without an attempt limit. */
  async dismiss(id: string): Promise<void> {
    const record = await this.store.getCompensation(id);
    if (!record) throw new Error(`Unknown compensation ${id}`);
    await this.store.updateCompensation(id, "dismissed");
    await this.bestEffortAudit(record, "compensation_dismissed", {
      actionType: record.actionType,
      idempotencyKey: record.idempotencyKey,
    });
  }

  private async audit(
    record: CompensationRecord,
    type: AuditEvent["type"],
    data: Record<string, JsonValue>
  ): Promise<void> {
    const event: AuditEvent = {
      sequence: 0,
      timestamp: Date.now(),
      transactionId: record.transactionId,
      agentId: record.agentId,
      type,
      data,
    };
    await this.store.appendAudit(event);
    const telemetry: TelemetryEvent = {
      name: type,
      timestamp: event.timestamp,
      transactionId: record.transactionId,
      agentId: record.agentId,
      data,
    };
    try {
      void Promise.resolve(this.onEvent?.(telemetry)).catch(() => undefined);
    } catch {
      /* Telemetry must not change recovery results. */
    }
  }
  private async bestEffortAudit(
    record: CompensationRecord,
    type: AuditEvent["type"],
    data: Record<string, JsonValue>
  ): Promise<void> {
    try {
      await this.audit(record, type, data);
    } catch {
      /* A failed audit append must not block other recovery records. */
    }
  }
}
