import { isDeepStrictEqual } from "node:util";
import { fingerprintRequest } from "./commit-fingerprint.js";
import type {
  AuditEvent,
  CommitRequest,
  CommitResult,
  CompensationRecord,
  CompensationStatus,
  OutboxRecord,
  StoreAdapter,
  VersionedValue,
} from "./types.js";

/** Atomic only within this JavaScript process. No disk or cross-process durability. */
export class InMemoryStore implements StoreAdapter {
  private data = new Map<string, VersionedValue>();
  private audit: AuditEvent[] = [];
  private compensations = new Map<string, CompensationRecord>();
  private compensationIdsByKey = new Map<string, string>();
  private outbox = new Map<string, OutboxRecord>();
  private commits = new Map<
    string,
    {
      readonly fingerprint: string;
      readonly result: CommitResult;
      readonly committedAt: number;
    }
  >();
  private sequence = 0;
  async read(key: string): Promise<VersionedValue | undefined> {
    const item = this.data.get(key);
    return item && !item.deleted ? structuredClone(item) : undefined;
  }
  async snapshot(): Promise<ReadonlyMap<string, VersionedValue>> {
    return new Map([...this.data].map(([k, v]) => [k, structuredClone(v)]));
  }
  async compareAndCommit(request: CommitRequest): Promise<CommitResult> {
    const fingerprint = fingerprintRequest(request);
    const prior = this.commits.get(request.transactionId);
    if (prior) {
      if (prior.fingerprint !== fingerprint)
        throw new Error(
          `Transaction ID ${request.transactionId} was reused with a different commit request`
        );
      return structuredClone(prior.result);
    }
    const conflicts: string[] = [];
    for (const [key, expected] of request.expectedVersions)
      if ((this.data.get(key)?.version ?? null) !== expected)
        conflicts.push(key);
    if (conflicts.length) return { ok: false, conflicts };
    const outbox = request.outbox ?? [];
    const ids = new Set<string>();
    for (const record of outbox) {
      if (record.transactionId !== request.transactionId)
        throw new Error(
          `Outbox record ${record.id} belongs to a different transaction`
        );
      if (this.outbox.has(record.id) || ids.has(record.id))
        throw new Error(`Duplicate outbox record ${record.id}`);
      ids.add(record.id);
    }
    const dismissIds = [...new Set(request.dismissCompensations ?? [])];
    const dismissRecords = dismissIds.map((id) => {
      const record = this.compensations.get(id);
      if (
        !record ||
        record.transactionId !== request.transactionId ||
        record.status === "dismissed" ||
        record.status === "succeeded" ||
        record.status === "running"
      )
        throw new Error(
          `Compensation ${id} cannot be dismissed by transaction ${request.transactionId}`
        );
      return [id, { ...record, status: "dismissed" as const }] as const;
    });
    // Clone and validate every input before mutating either map. A malformed runtime value
    // must not leave a partial state commit or state/outbox mismatch.
    const stagedWrites = [...request.writes].map(
      ([key, entry]) =>
        [
          key,
          entry.deleted
            ? { deleted: true as const }
            : { value: structuredClone(entry.value!), deleted: false as const },
        ] as const
    );
    const stagedOutbox = outbox.map((record) => structuredClone(record));
    const versions = new Map<string, number>();
    for (const [key, entry] of stagedWrites) {
      const version = (this.data.get(key)?.version ?? 0) + 1;
      if (entry.deleted)
        this.data.set(key, { value: null, version, deleted: true });
      else this.data.set(key, { value: entry.value, version });
      versions.set(key, version);
    }
    for (const record of stagedOutbox) this.outbox.set(record.id, record);
    for (const [id, record] of dismissRecords)
      this.compensations.set(id, record);
    const result: CommitResult = { ok: true, versions };
    this.commits.set(request.transactionId, {
      fingerprint,
      result: structuredClone(result),
      committedAt: Date.now(),
    });
    return result;
  }
  async getCommitReceipt(transactionId: string) {
    const receipt = this.commits.get(transactionId)?.result;
    return receipt?.ok ? structuredClone(receipt) : undefined;
  }
  async appendAudit(event: AuditEvent): Promise<void> {
    this.audit.push({ ...structuredClone(event), sequence: ++this.sequence });
  }
  async getAudit(transactionId?: string): Promise<readonly AuditEvent[]> {
    return this.audit
      .filter(
        (e) => transactionId === undefined || e.transactionId === transactionId
      )
      .map((e) => structuredClone(e));
  }
  async listPendingCompensations(): Promise<readonly CompensationRecord[]> {
    return [...this.compensations.values()]
      .filter(
        (x) =>
          x.status === "pending" ||
          x.status === "failed" ||
          x.status === "running"
      )
      .sort((a, b) => a.createdAt - b.createdAt)
      .map((x) => structuredClone(x));
  }
  async getCompensations(
    transactionId?: string
  ): Promise<readonly CompensationRecord[]> {
    return [...this.compensations.values()]
      .filter(
        (x) => transactionId === undefined || x.transactionId === transactionId
      )
      .map((x) => structuredClone(x));
  }
  async getCompensation(id: string): Promise<CompensationRecord | undefined> {
    const record = this.compensations.get(id);
    return record ? structuredClone(record) : undefined;
  }
  async putCompensation(record: CompensationRecord): Promise<void> {
    const key = compensationKey(record.transactionId, record.idempotencyKey);
    const sameId = this.compensations.get(record.id);
    const existing =
      sameId ??
      this.compensations.get(this.compensationIdsByKey.get(key) ?? "");
    if (existing) {
      if (
        existing.transactionId === record.transactionId &&
        existing.idempotencyKey === record.idempotencyKey &&
        existing.agentId === record.agentId &&
        existing.actionType === record.actionType &&
        isDeepStrictEqual(existing.payload, record.payload)
      )
        return;
      if (
        sameId &&
        (sameId.transactionId !== record.transactionId ||
          sameId.idempotencyKey !== record.idempotencyKey)
      )
        throw new Error(
          `Compensation ID ${record.id} is already used by a different transaction or idempotency key`
        );
      throw new Error(
        `Compensation idempotency key ${record.idempotencyKey} was reused with a different action`
      );
    }
    this.compensations.set(record.id, structuredClone(record));
    this.compensationIdsByKey.set(key, record.id);
  }
  async updateCompensation(
    id: string,
    status: CompensationStatus,
    error?: string
  ): Promise<void> {
    const r = this.compensations.get(id);
    if (!r) throw new Error(`Unknown compensation ${id}`);
    if (r.status === "dismissed" && status !== "dismissed")
      throw new Error(`Compensation ${id} was dismissed`);
    if (
      status === "dismissed" &&
      (r.status === "running" || r.status === "succeeded")
    )
      throw new Error(
        `Compensation ${id} cannot be dismissed from ${r.status}`
      );
    const next = {
      ...r,
      status,
      attempts: r.attempts + (status === "running" ? 1 : 0),
    };
    if (error !== undefined) Object.assign(next, { lastError: error });
    else delete (next as { lastError?: string }).lastError;
    this.compensations.set(id, next);
  }
  async claimOutbox(
    workerId: string,
    now: number,
    leaseMs: number,
    limit: number
  ): Promise<readonly OutboxRecord[]> {
    const claimed: OutboxRecord[] = [];
    const records = [...this.outbox.values()]
      .filter(
        (r) =>
          ((r.status === "pending" || r.status === "failed") &&
            r.availableAt <= now) ||
          (r.status === "running" && (r.leaseUntil ?? Infinity) <= now)
      )
      .sort(
        (a, b) => a.availableAt - b.availableAt || a.createdAt - b.createdAt
      );
    for (const record of records.slice(0, Math.max(0, limit))) {
      const next = {
        ...record,
        status: "running" as const,
        attempts: record.attempts + 1,
        leaseUntil: now + leaseMs,
        leaseOwner: workerId,
      };
      this.outbox.set(record.id, next);
      claimed.push(structuredClone(next));
    }
    return claimed;
  }
  async settleOutbox(
    id: string,
    workerId: string,
    status: "succeeded" | "failed",
    availableAt: number,
    error?: string
  ): Promise<void> {
    const record = this.outbox.get(id);
    if (
      !record ||
      record.status !== "running" ||
      record.leaseOwner !== workerId
    )
      throw new Error(`Outbox record ${id} is not owned by worker ${workerId}`);
    const { leaseOwner: _leaseOwner, lastError: _lastError, ...base } = record;
    void _leaseOwner;
    void _lastError;
    const next: OutboxRecord = {
      ...base,
      status,
      availableAt,
      leaseUntil: null,
      ...(status === "failed"
        ? { lastError: error ?? "Unknown outbox executor failure" }
        : {}),
    };
    this.outbox.set(id, next);
  }
  async getOutbox(transactionId?: string): Promise<readonly OutboxRecord[]> {
    return [...this.outbox.values()]
      .filter(
        (x) => transactionId === undefined || x.transactionId === transactionId
      )
      .map((x) => structuredClone(x));
  }
  async pruneCompleted(
    before: number
  ): Promise<{ outbox: number; compensations: number; commits: number }> {
    let outbox = 0,
      compensations = 0,
      commits = 0;
    for (const [id, r] of this.outbox)
      if (r.status === "succeeded" && r.createdAt < before) {
        this.outbox.delete(id);
        outbox++;
      }
    for (const [id, r] of this.compensations)
      if (
        (r.status === "succeeded" || r.status === "dismissed") &&
        r.createdAt < before
      ) {
        this.compensations.delete(id);
        this.compensationIdsByKey.delete(
          compensationKey(r.transactionId, r.idempotencyKey)
        );
        compensations++;
      }
    const openOutboxTransactions = new Set(
      [...this.outbox.values()]
        .filter((item) => item.status !== "succeeded")
        .map((item) => item.transactionId)
    );
    const openCompensationTransactions = new Set(
      [...this.compensations.values()]
        .filter(
          (item) => item.status !== "succeeded" && item.status !== "dismissed"
        )
        .map((item) => item.transactionId)
    );
    for (const [id, r] of this.commits)
      if (
        r.committedAt < before &&
        !openOutboxTransactions.has(id) &&
        !openCompensationTransactions.has(id)
      ) {
        this.commits.delete(id);
        commits++;
      }
    return { outbox, compensations, commits };
  }
  async pruneAudit(before: number): Promise<number> {
    const beforeCount = this.audit.length;
    this.audit = this.audit.filter((event) => event.timestamp >= before);
    return beforeCount - this.audit.length;
  }
}

function compensationKey(
  transactionId: string,
  idempotencyKey: string
): string {
  return JSON.stringify([transactionId, idempotencyKey]);
}
