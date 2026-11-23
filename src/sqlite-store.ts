import { createRequire } from "node:module";
import { isDeepStrictEqual } from "node:util";
import { fingerprintRequest } from "./commit-fingerprint.js";
import type { DatabaseSync as DatabaseSyncType } from "node:sqlite";
import type {
  AuditEvent,
  CommitReceipt,
  CommitRequest,
  CommitResult,
  CompensationRecord,
  CompensationStatus,
  OutboxRecord,
  StoreAdapter,
  VersionedValue,
} from "./types.js";
import type { JsonValue } from "./types.js";

const { DatabaseSync } = createRequire(import.meta.url)(
  "node:sqlite"
) as typeof import("node:sqlite");

export interface SqliteStoreOptions {
  /** SQLite busy timeout in milliseconds. Defaults to 5 seconds. */
  readonly busyTimeoutMs?: number;
}

/**
 * File-backed (or `:memory:`) StoreAdapter using Node's built-in synchronous SQLite API.
 * Atomic commits, outbox inserts, compensation dismissals, and commit receipts share one
 * `BEGIN IMMEDIATE` transaction. Database operations are synchronous and can block the event loop.
 */
export class SqliteStore implements StoreAdapter {
  readonly database: DatabaseSyncType;

  constructor(path: string, options: SqliteStoreOptions = {}) {
    const busyTimeoutMs = options.busyTimeoutMs ?? 5_000;
    if (!Number.isSafeInteger(busyTimeoutMs) || busyTimeoutMs < 0) {
      throw new RangeError("busyTimeoutMs must be a non-negative safe integer");
    }
    this.database = new DatabaseSync(path);
    try {
      this.database.exec(
        `PRAGMA foreign_keys = ON; PRAGMA busy_timeout = ${busyTimeoutMs}; PRAGMA journal_mode = WAL;`
      );
      this.initialize();
    } catch (error) {
      this.database.close();
      throw error;
    }
  }

  close(): void {
    this.database.close();
  }

  async read(key: string): Promise<VersionedValue | undefined> {
    const row = this.database
      .prepare(
        "SELECT value_json, version, deleted FROM atp_state WHERE key = ?"
      )
      .get(key);
    if (!row || numberValue(row.deleted) === 1) return undefined;
    return {
      value: parseJson(stringValue(row.value_json)),
      version: numberValue(row.version),
    };
  }

  async snapshot(): Promise<ReadonlyMap<string, VersionedValue>> {
    const rows = this.database
      .prepare("SELECT key, value_json, version, deleted FROM atp_state")
      .all();
    return new Map(
      rows.map((row) => [
        stringValue(row.key),
        numberValue(row.deleted) === 1
          ? { value: null, version: numberValue(row.version), deleted: true }
          : {
              value: parseJson(stringValue(row.value_json)),
              version: numberValue(row.version),
            },
      ])
    );
  }

  async compareAndCommit(request: CommitRequest): Promise<CommitResult> {
    return this.transaction(() => {
      const fingerprint = fingerprintRequest(request);
      const prior = this.database
        .prepare(
          "SELECT fingerprint, receipt_json FROM atp_commits WHERE transaction_id = ?"
        )
        .get(request.transactionId);
      if (prior) {
        if (stringValue(prior.fingerprint) !== fingerprint) {
          throw new Error(
            `Transaction ID ${request.transactionId} was reused with a different commit request`
          );
        }
        return decodeReceipt(stringValue(prior.receipt_json));
      }

      const conflicts: string[] = [];
      const selectVersion = this.database.prepare(
        "SELECT version FROM atp_state WHERE key = ?"
      );
      for (const [key, expected] of request.expectedVersions) {
        const row = selectVersion.get(key);
        const actual = row ? numberValue(row.version) : null;
        if (actual !== expected) conflicts.push(key);
      }
      if (conflicts.length) return { ok: false, conflicts };

      const outbox = request.outbox ?? [];
      const outboxIds = new Set<string>();
      for (const record of outbox) {
        if (record.transactionId !== request.transactionId) {
          throw new Error(
            `Outbox record ${record.id} belongs to a different transaction`
          );
        }
        if (outboxIds.has(record.id))
          throw new Error(`Duplicate outbox record ${record.id}`);
        outboxIds.add(record.id);
      }

      const dismissIds = [...new Set(request.dismissCompensations ?? [])];
      const dismissRecords = dismissIds.map((id) => {
        const row = this.database
          .prepare(
            "SELECT transaction_id, status FROM atp_compensations WHERE id = ?"
          )
          .get(id);
        if (
          !row ||
          stringValue(row.transaction_id) !== request.transactionId ||
          !isDismissable(stringValue(row.status))
        ) {
          throw new Error(
            `Compensation ${id} cannot be dismissed by transaction ${request.transactionId}`
          );
        }
        return id;
      });

      const versions = new Map<string, number>();
      const selectCurrentVersion = this.database.prepare(
        "SELECT version FROM atp_state WHERE key = ?"
      );
      const upsertState = this.database.prepare(`
        INSERT INTO atp_state(key, value_json, version, deleted) VALUES (?, ?, ?, ?)
        ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, version = excluded.version, deleted = excluded.deleted
      `);
      for (const [key, entry] of request.writes) {
        const current = selectCurrentVersion.get(key);
        const version = (current ? numberValue(current.version) : 0) + 1;
        upsertState.run(
          key,
          entry.deleted ? null : encodeJson(entry.value),
          version,
          entry.deleted ? 1 : 0
        );
        versions.set(key, version);
      }

      const insertOutbox = this.database.prepare(`
        INSERT INTO atp_outbox(id, transaction_id, agent_id, action_type, payload_json, idempotency_key,
          status, attempts, created_at, available_at, lease_until, lease_owner, last_error)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `);
      for (const record of outbox) {
        insertOutbox.run(
          record.id,
          record.transactionId,
          record.agentId,
          record.actionType,
          encodeJson(record.payload),
          record.idempotencyKey,
          record.status,
          record.attempts,
          record.createdAt,
          record.availableAt,
          record.leaseUntil,
          record.leaseOwner ?? null,
          record.lastError ?? null
        );
      }

      const dismiss = this.database.prepare(`
        UPDATE atp_compensations SET status = 'dismissed', last_error = NULL
        WHERE id = ? AND transaction_id = ? AND status IN ('pending', 'failed')
      `);
      for (const id of dismissRecords) {
        const result = dismiss.run(id, request.transactionId);
        if (Number(result.changes) !== 1)
          throw new Error(
            `Compensation ${id} cannot be dismissed by transaction ${request.transactionId}`
          );
      }

      const receipt: CommitReceipt = { ok: true, versions };
      this.database
        .prepare(
          "INSERT INTO atp_commits(transaction_id, fingerprint, receipt_json, committed_at) VALUES (?, ?, ?, ?)"
        )
        .run(
          request.transactionId,
          fingerprint,
          encodeReceipt(receipt),
          Date.now()
        );
      return receipt;
    });
  }

  async getCommitReceipt(
    transactionId: string
  ): Promise<CommitReceipt | undefined> {
    const row = this.database
      .prepare("SELECT receipt_json FROM atp_commits WHERE transaction_id = ?")
      .get(transactionId);
    return row ? decodeReceipt(stringValue(row.receipt_json)) : undefined;
  }

  async appendAudit(event: AuditEvent): Promise<void> {
    this.database
      .prepare(
        "INSERT INTO atp_audit(timestamp, transaction_id, agent_id, type, data_json) VALUES (?, ?, ?, ?, ?)"
      )
      .run(
        event.timestamp,
        event.transactionId,
        event.agentId,
        event.type,
        encodeJson(event.data)
      );
  }

  async getAudit(transactionId?: string): Promise<readonly AuditEvent[]> {
    const rows =
      transactionId === undefined
        ? this.database
            .prepare(
              "SELECT sequence, timestamp, transaction_id, agent_id, type, data_json FROM atp_audit ORDER BY sequence"
            )
            .all()
        : this.database
            .prepare(
              "SELECT sequence, timestamp, transaction_id, agent_id, type, data_json FROM atp_audit WHERE transaction_id = ? ORDER BY sequence"
            )
            .all(transactionId);
    return rows.map((row) => ({
      sequence: numberValue(row.sequence),
      timestamp: numberValue(row.timestamp),
      transactionId: stringValue(row.transaction_id),
      agentId: stringValue(row.agent_id),
      type: stringValue(row.type) as AuditEvent["type"],
      data: parseJson(stringValue(row.data_json)) as AuditEvent["data"],
    }));
  }

  async listPendingCompensations(): Promise<readonly CompensationRecord[]> {
    const rows = this.database
      .prepare(
        `SELECT * FROM atp_compensations
      WHERE status IN ('pending', 'failed', 'running') ORDER BY created_at`
      )
      .all();
    return rows.map(readCompensation);
  }

  async getCompensations(
    transactionId?: string
  ): Promise<readonly CompensationRecord[]> {
    const rows =
      transactionId === undefined
        ? this.database
            .prepare("SELECT * FROM atp_compensations ORDER BY created_at")
            .all()
        : this.database
            .prepare(
              "SELECT * FROM atp_compensations WHERE transaction_id = ? ORDER BY created_at"
            )
            .all(transactionId);
    return rows.map(readCompensation);
  }

  async getCompensation(id: string): Promise<CompensationRecord | undefined> {
    const row = this.database
      .prepare("SELECT * FROM atp_compensations WHERE id = ?")
      .get(id);
    return row ? readCompensation(row) : undefined;
  }

  async putCompensation(record: CompensationRecord): Promise<void> {
    this.transaction(() => {
      const byId = this.database
        .prepare("SELECT * FROM atp_compensations WHERE id = ?")
        .get(record.id);
      const byKey =
        byId ??
        this.database
          .prepare(
            "SELECT * FROM atp_compensations WHERE transaction_id = ? AND idempotency_key = ?"
          )
          .get(record.transactionId, record.idempotencyKey);
      if (byKey) {
        const existing = readCompensation(byKey);
        if (
          existing.transactionId === record.transactionId &&
          existing.idempotencyKey === record.idempotencyKey &&
          existing.agentId === record.agentId &&
          existing.actionType === record.actionType &&
          isDeepStrictEqual(existing.payload, record.payload)
        )
          return;
        if (
          byId &&
          (existing.transactionId !== record.transactionId ||
            existing.idempotencyKey !== record.idempotencyKey)
        ) {
          throw new Error(
            `Compensation ID ${record.id} is already used by a different transaction or idempotency key`
          );
        }
        throw new Error(
          `Compensation idempotency key ${record.idempotencyKey} was reused with a different action`
        );
      }
      this.database
        .prepare(
          `INSERT INTO atp_compensations(id, transaction_id, agent_id, action_type,
        payload_json, idempotency_key, status, attempts, created_at, last_error)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
        )
        .run(
          record.id,
          record.transactionId,
          record.agentId,
          record.actionType,
          encodeJson(record.payload),
          record.idempotencyKey,
          record.status,
          record.attempts,
          record.createdAt,
          record.lastError ?? null
        );
    });
  }

  async updateCompensation(
    id: string,
    status: CompensationStatus,
    error?: string
  ): Promise<void> {
    this.transaction(() => {
      const row = this.database
        .prepare("SELECT status FROM atp_compensations WHERE id = ?")
        .get(id);
      if (!row) throw new Error(`Unknown compensation ${id}`);
      const current = stringValue(row.status);
      if (current === "dismissed" && status !== "dismissed")
        throw new Error(`Compensation ${id} was dismissed`);
      if (
        status === "dismissed" &&
        (current === "running" || current === "succeeded")
      ) {
        throw new Error(
          `Compensation ${id} cannot be dismissed from ${current}`
        );
      }
      this.database
        .prepare(
          `UPDATE atp_compensations SET status = ?, attempts = attempts + ?, last_error = ? WHERE id = ?`
        )
        .run(status, status === "running" ? 1 : 0, error ?? null, id);
    });
  }

  async claimOutbox(
    workerId: string,
    now: number,
    leaseMs: number,
    limit: number
  ): Promise<readonly OutboxRecord[]> {
    if (
      !Number.isFinite(now) ||
      !Number.isFinite(leaseMs) ||
      leaseMs <= 0 ||
      !Number.isSafeInteger(limit) ||
      limit < 0
    ) {
      throw new RangeError("Invalid outbox claim parameters");
    }
    return this.transaction(() => {
      const rows = this.database
        .prepare(
          `SELECT * FROM atp_outbox
        WHERE ((status IN ('pending', 'failed') AND available_at <= ?)
          OR (status = 'running' AND lease_until <= ?))
        ORDER BY available_at, created_at LIMIT ?`
        )
        .all(now, now, limit);
      const update = this.database
        .prepare(`UPDATE atp_outbox SET status = 'running', attempts = attempts + 1,
        lease_until = ?, lease_owner = ? WHERE id = ?`);
      return rows.map((row) => {
        const record = readOutbox(row);
        const leaseUntil = now + leaseMs;
        update.run(leaseUntil, workerId, record.id);
        return {
          ...record,
          status: "running",
          attempts: record.attempts + 1,
          leaseUntil,
          leaseOwner: workerId,
        };
      });
    });
  }

  async settleOutbox(
    id: string,
    workerId: string,
    status: "succeeded" | "failed",
    availableAt: number,
    error?: string
  ): Promise<void> {
    const result = this.database
      .prepare(
        `UPDATE atp_outbox SET status = ?, available_at = ?, lease_until = NULL,
      lease_owner = NULL, last_error = ? WHERE id = ? AND status = 'running' AND lease_owner = ?`
      )
      .run(
        status,
        availableAt,
        status === "failed" ? error ?? "Unknown outbox executor failure" : null,
        id,
        workerId
      );
    if (Number(result.changes) !== 1)
      throw new Error(`Outbox record ${id} is not owned by worker ${workerId}`);
  }

  async getOutbox(transactionId?: string): Promise<readonly OutboxRecord[]> {
    const rows =
      transactionId === undefined
        ? this.database
            .prepare("SELECT * FROM atp_outbox ORDER BY created_at, id")
            .all()
        : this.database
            .prepare(
              "SELECT * FROM atp_outbox WHERE transaction_id = ? ORDER BY created_at, id"
            )
            .all(transactionId);
    return rows.map(readOutbox);
  }

  async pruneCompleted(
    before: number
  ): Promise<{
    readonly outbox: number;
    readonly compensations: number;
    readonly commits: number;
  }> {
    return this.transaction(() => {
      const outbox = Number(
        this.database
          .prepare(
            "DELETE FROM atp_outbox WHERE status = 'succeeded' AND created_at < ?"
          )
          .run(before).changes
      );
      const compensations = Number(
        this.database
          .prepare(
            "DELETE FROM atp_compensations WHERE status IN ('succeeded', 'dismissed') AND created_at < ?"
          )
          .run(before).changes
      );
      const commits = Number(
        this.database
          .prepare(
            `DELETE FROM atp_commits
        WHERE committed_at < ?
          AND NOT EXISTS (SELECT 1 FROM atp_outbox o WHERE o.transaction_id = atp_commits.transaction_id AND o.status <> 'succeeded')
          AND NOT EXISTS (SELECT 1 FROM atp_compensations c WHERE c.transaction_id = atp_commits.transaction_id AND c.status NOT IN ('succeeded', 'dismissed'))`
          )
          .run(before).changes
      );
      return { outbox, compensations, commits };
    });
  }

  async pruneAudit(before: number): Promise<number> {
    return Number(
      this.database
        .prepare("DELETE FROM atp_audit WHERE timestamp < ?")
        .run(before).changes
    );
  }

  private initialize(): void {
    const schemaVersion = numberValue(
      this.database.prepare("PRAGMA user_version").get()?.user_version ?? 0
    );
    if (schemaVersion > 1)
      throw new Error(`Unsupported ATP SQLite schema version ${schemaVersion}`);
    this.transaction(() => {
      this.database.exec(`
        CREATE TABLE IF NOT EXISTS atp_state (
          key TEXT PRIMARY KEY, value_json TEXT, version INTEGER NOT NULL CHECK(version > 0),
          deleted INTEGER NOT NULL CHECK(deleted IN (0, 1))
        );
        CREATE TABLE IF NOT EXISTS atp_commits (
          transaction_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, receipt_json TEXT NOT NULL, committed_at INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS atp_commits_committed_at ON atp_commits(committed_at);
        CREATE TABLE IF NOT EXISTS atp_audit (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT, timestamp INTEGER NOT NULL, transaction_id TEXT NOT NULL,
          agent_id TEXT NOT NULL, type TEXT NOT NULL, data_json TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS atp_audit_transaction_sequence ON atp_audit(transaction_id, sequence);
        CREATE TABLE IF NOT EXISTS atp_compensations (
          id TEXT PRIMARY KEY, transaction_id TEXT NOT NULL, agent_id TEXT NOT NULL, action_type TEXT NOT NULL,
          payload_json TEXT NOT NULL, idempotency_key TEXT NOT NULL, status TEXT NOT NULL
            CHECK(status IN ('pending', 'running', 'succeeded', 'failed', 'dismissed')),
          attempts INTEGER NOT NULL CHECK(attempts >= 0), created_at INTEGER NOT NULL, last_error TEXT,
          UNIQUE(transaction_id, idempotency_key)
        );
        CREATE INDEX IF NOT EXISTS atp_compensations_recovery ON atp_compensations(status, created_at);
        CREATE TABLE IF NOT EXISTS atp_outbox (
          id TEXT PRIMARY KEY, transaction_id TEXT NOT NULL, agent_id TEXT NOT NULL, action_type TEXT NOT NULL,
          payload_json TEXT NOT NULL, idempotency_key TEXT NOT NULL, status TEXT NOT NULL
            CHECK(status IN ('pending', 'running', 'succeeded', 'failed')),
          attempts INTEGER NOT NULL CHECK(attempts >= 0), created_at INTEGER NOT NULL, available_at INTEGER NOT NULL,
          lease_until INTEGER, lease_owner TEXT, last_error TEXT
        );
        CREATE INDEX IF NOT EXISTS atp_outbox_claim ON atp_outbox(status, available_at, lease_until, created_at);
        PRAGMA user_version = 1;
      `);
    });
  }

  private transaction<T>(operation: () => T): T {
    this.database.exec("BEGIN IMMEDIATE");
    try {
      const result = operation();
      this.database.exec("COMMIT");
      return result;
    } catch (error) {
      try {
        this.database.exec("ROLLBACK");
      } catch {
        /* Preserve the original transaction error. */
      }
      throw error;
    }
  }
}

function isDismissable(status: string): boolean {
  return status === "pending" || status === "failed";
}
function encodeJson(value: unknown): string {
  const encoded = JSON.stringify(value);
  if (encoded === undefined)
    throw new TypeError("Value is not JSON serializable");
  return encoded;
}
function parseJson(value: string): JsonValue {
  return JSON.parse(value) as JsonValue;
}
function stringValue(value: unknown): string {
  if (typeof value !== "string")
    throw new TypeError("Unexpected non-text SQLite value");
  return value;
}
function numberValue(value: unknown): number {
  const number = typeof value === "bigint" ? Number(value) : value;
  if (typeof number !== "number" || !Number.isSafeInteger(number))
    throw new TypeError("Unexpected non-integer SQLite value");
  return number;
}
function readCompensation(row: Record<string, unknown>): CompensationRecord {
  const record: CompensationRecord = {
    id: stringValue(row.id),
    transactionId: stringValue(row.transaction_id),
    agentId: stringValue(row.agent_id),
    actionType: stringValue(row.action_type),
    payload: parseJson(stringValue(row.payload_json)),
    idempotencyKey: stringValue(row.idempotency_key),
    status: stringValue(row.status) as CompensationStatus,
    attempts: numberValue(row.attempts),
    createdAt: numberValue(row.created_at),
    ...(row.last_error === null
      ? {}
      : { lastError: stringValue(row.last_error) }),
  };
  return record;
}
function readOutbox(row: Record<string, unknown>): OutboxRecord {
  return {
    id: stringValue(row.id),
    transactionId: stringValue(row.transaction_id),
    agentId: stringValue(row.agent_id),
    actionType: stringValue(row.action_type),
    payload: parseJson(stringValue(row.payload_json)),
    idempotencyKey: stringValue(row.idempotency_key),
    status: stringValue(row.status) as OutboxRecord["status"],
    attempts: numberValue(row.attempts),
    createdAt: numberValue(row.created_at),
    availableAt: numberValue(row.available_at),
    leaseUntil: row.lease_until === null ? null : numberValue(row.lease_until),
    ...(row.lease_owner === null
      ? {}
      : { leaseOwner: stringValue(row.lease_owner) }),
    ...(row.last_error === null
      ? {}
      : { lastError: stringValue(row.last_error) }),
  };
}
function encodeReceipt(receipt: CommitReceipt): string {
  return encodeJson({ ok: true, versions: [...receipt.versions] });
}
function decodeReceipt(value: string): CommitReceipt {
  const receipt = JSON.parse(value) as {
    ok: true;
    versions: [string, number][];
  };
  return { ok: true, versions: new Map(receipt.versions) };
}
