export type JsonPrimitive = string | number | boolean | null;
export type JsonValue =
  | JsonPrimitive
  | JsonValue[]
  | { [key: string]: JsonValue };
export type TxState =
  | "created"
  | "active"
  | "committing"
  | "committed"
  | "rolling_back"
  | "rolled_back"
  | "failed";
export type FailureKind =
  | "conflict"
  | "timeout"
  | "cancelled"
  | "handler"
  | "store"
  | "compensation"
  | "lifecycle"
  | "unknown";
export type AuditType =
  | "transaction_started"
  | "transaction_commit_reconciled"
  | "lock_acquired"
  | "lock_release_failed"
  | "write_staged"
  | "delete_staged"
  | "compensation_registered"
  | "compensation_dismissed"
  | "transaction_committed"
  | "transaction_rolled_back"
  | "transaction_failed"
  | "compensation_succeeded"
  | "compensation_failed"
  | "outbox_action_succeeded"
  | "outbox_action_failed";

export interface VersionedValue {
  readonly value: JsonValue;
  readonly version: number;
  readonly deleted?: boolean;
}
export interface WriteEntry {
  readonly value?: JsonValue;
  readonly deleted: boolean;
}
export interface CommitRequest {
  readonly transactionId: string;
  readonly expectedVersions: ReadonlyMap<string, number | null>;
  readonly writes: ReadonlyMap<string, WriteEntry>;
  readonly outbox?: readonly OutboxRecord[];
  readonly dismissCompensations?: readonly string[];
}
export type CommitResult =
  | { readonly ok: true; readonly versions: ReadonlyMap<string, number> }
  | { readonly ok: false; readonly conflicts: readonly string[] };
export type CommitReceipt = Extract<CommitResult, { readonly ok: true }>;
/** Implementations must make compareAndCommit atomic across state writes, outbox insertion,
 * compensation dismissal, and the successful commit receipt. A committed transaction must
 * never exist without its readable receipt: lost-reply reconciliation relies on this invariant.
 * transactionId is an idempotency key: identical requests must replay the original successful
 * receipt, including after the server committed but its reply was lost. putCompensation must
 * enforce uniqueness by (transactionId, idempotencyKey), and replaying the same action must
 * return successfully without creating a second record.
 * claimOutbox/settleOutbox must use leases and fence stale worker IDs. */
export interface StoreAdapter {
  read(key: string): Promise<VersionedValue | undefined>;
  snapshot(): Promise<ReadonlyMap<string, VersionedValue>>;
  compareAndCommit(request: CommitRequest): Promise<CommitResult>;
  /**
   * Returns the complete, strongly consistent receipt atomically persisted by compareAndCommit.
   * Every successful/committed transaction must have a readable receipt; a missing receipt for
   * committed state breaks lost-reply reconciliation. Conflict results are not cached and should
   * be retried from a fresh snapshot.
   */
  getCommitReceipt(transactionId: string): Promise<CommitReceipt | undefined>;
  appendAudit(event: AuditEvent): Promise<void>;
  getAudit(transactionId?: string): Promise<readonly AuditEvent[]>;
  listPendingCompensations(): Promise<readonly CompensationRecord[]>;
  getCompensations(
    transactionId?: string
  ): Promise<readonly CompensationRecord[]>;
  getCompensation(id: string): Promise<CompensationRecord | undefined>;
  /** Idempotent by (transactionId, idempotencyKey); same action replay is a no-op, mismatch is rejected.
   * Implementations should index by this pair rather than scanning all records. */
  putCompensation(record: CompensationRecord): Promise<void>;
  updateCompensation(
    id: string,
    status: CompensationStatus,
    error?: string
  ): Promise<void>;
  claimOutbox(
    workerId: string,
    now: number,
    leaseMs: number,
    limit: number
  ): Promise<readonly OutboxRecord[]>;
  settleOutbox(
    id: string,
    workerId: string,
    status: "succeeded" | "failed",
    availableAt: number,
    error?: string
  ): Promise<void>;
  getOutbox(transactionId?: string): Promise<readonly OutboxRecord[]>;
  pruneCompleted(
    before: number
  ): Promise<{
    readonly outbox: number;
    readonly compensations: number;
    readonly commits: number;
  }>;
  pruneAudit(before: number): Promise<number>;
}
export interface AuditEvent {
  readonly sequence: number;
  readonly timestamp: number;
  readonly transactionId: string;
  readonly agentId: string;
  readonly type: AuditType;
  readonly data: Readonly<Record<string, JsonValue>>;
}
export interface Intent {
  readonly resourceId: string;
  readonly scope: string;
}
/** acquire is all-or-nothing and must have bounded latency; release is async and idempotent.
 * Implementations need expiry/fencing for process loss.
 * The kernel does not detect deadlocks across separate acquire calls. */
export interface LockProvider {
  acquire(
    transactionId: string,
    intents: readonly Intent[],
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<void>;
  release(transactionId: string): Promise<void>;
}
export interface TransactionOptions {
  readonly maxRetries?: number;
  readonly timeoutMs?: number;
  /** Sole cancellation channel for this transaction, including retries and commit backoff. Compose other signals before run(), e.g. AbortSignal.any([...]) where supported. */
  readonly signal?: AbortSignal;
  /**
   * Stable ID for reconciliation after an ambiguous commit. The caller must ensure single-flight
   * semantics: concurrent run() calls with the same ID can both execute their handlers before
   * either commit is visible. Keep handlers pure (stage writes/outbox actions) or make external
   * calls independently idempotent; store-side commit idempotency cannot undo handler side effects.
   */
  readonly transactionId?: string;
}
export type CompensationStatus =
  | "pending"
  | "running"
  | "succeeded"
  | "failed"
  | "dismissed";
export interface CompensationRecord {
  readonly id: string;
  readonly transactionId: string;
  readonly agentId: string;
  readonly actionType: string;
  readonly payload: JsonValue;
  readonly idempotencyKey: string;
  readonly status: CompensationStatus;
  readonly attempts: number;
  readonly createdAt: number;
  readonly lastError?: string;
}
export interface CompensationExecutor {
  execute(payload: JsonValue, idempotencyKey: string): Promise<void>;
}
export type OutboxStatus = "pending" | "running" | "succeeded" | "failed";
export interface OutboxRecord {
  readonly id: string;
  readonly transactionId: string;
  readonly agentId: string;
  readonly actionType: string;
  readonly payload: JsonValue;
  readonly idempotencyKey: string;
  readonly status: OutboxStatus;
  readonly attempts: number;
  readonly createdAt: number;
  readonly availableAt: number;
  readonly leaseUntil: number | null;
  readonly leaseOwner?: string;
  readonly lastError?: string;
}
export interface OutboxExecutor {
  execute(payload: JsonValue, idempotencyKey: string): Promise<void>;
}
export interface TransactionContext {
  readonly id: string;
  readonly agentId: string;
  readonly state: TxState;
  readonly signal: AbortSignal;
  get(key: string): Promise<JsonValue | undefined>;
  set(key: string, value: JsonValue): Promise<void>;
  delete(key: string): Promise<void>;
  acquire(intents: readonly Intent[]): Promise<void>;
  afterCommit(
    actionType: string,
    payload: JsonValue,
    idempotencyKey: string
  ): void;
  compensate(
    actionType: string,
    payload: JsonValue,
    idempotencyKey: string
  ): Promise<void>;
}
export interface TelemetryEvent {
  readonly name: string;
  readonly timestamp: number;
  readonly transactionId?: string;
  readonly agentId?: string;
  readonly data: Readonly<Record<string, JsonValue>>;
}
export type TelemetryHook = (event: TelemetryEvent) => void | Promise<void>;
export class StoreAdapterError extends Error {
  constructor(readonly operation: string, cause: unknown) {
    super(`Store operation ${operation} failed`, { cause });
    this.name = "StoreAdapterError";
  }
}
export interface TransactionResult<T> {
  readonly value: T;
  readonly transactionId: string;
  readonly attempts: number;
}
