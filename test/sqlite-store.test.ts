import { mkdtempSync, rmSync } from "node:fs";
import { spawnSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { AgentTransactionKernel } from "../src/kernel.js";
import { SqliteStore } from "../src/sqlite-store.js";
import type { CommitRequest, OutboxRecord } from "../src/types.js";

describe("SqliteStore", () => {
  let directory: string;
  let path: string;
  let stores: SqliteStore[];

  beforeEach(() => {
    directory = mkdtempSync(join(tmpdir(), "atp-sqlite-"));
    path = join(directory, "state.sqlite");
    stores = [];
  });

  afterEach(() => {
    for (const store of stores) {
      try {
        store.close();
      } catch {
        /* A test may have explicitly closed and reopened it. */
      }
    }
    rmSync(directory, { recursive: true, force: true });
  });

  function open(): SqliteStore {
    const store = new SqliteStore(path);
    stores.push(store);
    return store;
  }

  it("persists state, audit, outbox, compensation dismissal, and successful receipts across reopen", async () => {
    const store = open();
    const kernel = new AgentTransactionKernel({ store });
    kernel.recovery.register("undo", { execute: async () => undefined });
    kernel.outbox.register("notify", { execute: async () => undefined });
    const result = await kernel.run(
      "agent",
      async (tx) => {
        await tx.set("account:1", { balance: 12 });
        await tx.compensate("undo", { key: "account:1" }, "undo-account-1");
        tx.afterCommit("notify", { accountId: 1 }, "notify-account-1");
        return "saved";
      },
      { transactionId: "sqlite-operation-1" }
    );
    expect(result.value).toBe("saved");
    store.close();

    const reopened = open();
    expect((await reopened.read("account:1"))?.value).toEqual({ balance: 12 });
    expect((await reopened.getCommitReceipt("sqlite-operation-1"))?.ok).toBe(
      true
    );
    expect(
      (await reopened.getCompensations("sqlite-operation-1"))[0]?.status
    ).toBe("dismissed");
    expect((await reopened.getOutbox("sqlite-operation-1"))[0]?.status).toBe(
      "pending"
    );
    expect((await reopened.getAudit("sqlite-operation-1")).at(-1)?.type).toBe(
      "transaction_committed"
    );
    const reopenedKernel = new AgentTransactionKernel({ store: reopened });
    await expect(
      reopenedKernel.run("agent", async () => "must not run", {
        transactionId: "sqlite-operation-1",
      })
    ).rejects.toMatchObject({ name: "TransactionAlreadyCommittedError" });
  });

  it("rolls back state and side records if atomic receipt insertion fails", async () => {
    const store = open();
    await store.putCompensation({
      id: "comp-1",
      transactionId: "atomic-1",
      agentId: "agent",
      actionType: "undo",
      payload: { x: 1 },
      idempotencyKey: "undo-1",
      status: "pending",
      attempts: 0,
      createdAt: Date.now(),
    });
    store.database
      .exec(`CREATE TRIGGER reject_receipt BEFORE INSERT ON atp_commits
      BEGIN SELECT RAISE(ABORT, 'receipt insert rejected'); END;`);
    const now = Date.now();
    const outbox: OutboxRecord = {
      id: "out-1",
      transactionId: "atomic-1",
      agentId: "agent",
      actionType: "notify",
      payload: { x: 1 },
      idempotencyKey: "notify-1",
      status: "pending",
      attempts: 0,
      createdAt: now,
      availableAt: now,
      leaseUntil: null,
    };
    const request: CommitRequest = {
      transactionId: "atomic-1",
      expectedVersions: new Map([["state", null]]),
      writes: new Map([
        ["state", { value: { committed: true }, deleted: false }],
      ]),
      outbox: [outbox],
      dismissCompensations: ["comp-1"],
    };
    await expect(store.compareAndCommit(request)).rejects.toThrow(
      "receipt insert rejected"
    );
    expect(await store.read("state")).toBeUndefined();
    expect(await store.getOutbox("atomic-1")).toEqual([]);
    expect((await store.getCompensation("comp-1"))?.status).toBe("pending");
    expect(await store.getCommitReceipt("atomic-1")).toBeUndefined();
  });

  it("returns conflicts without caching them and preserves tombstone versions", async () => {
    const store = open();
    await store.compareAndCommit({
      transactionId: "insert",
      expectedVersions: new Map([["key", null]]),
      writes: new Map([["key", { value: "first", deleted: false }]]),
    });
    const conflict = await store.compareAndCommit({
      transactionId: "stale",
      expectedVersions: new Map([["key", null]]),
      writes: new Map([["key", { value: "stale", deleted: false }]]),
    });
    expect(conflict).toEqual({ ok: false, conflicts: ["key"] });
    expect(await store.getCommitReceipt("stale")).toBeUndefined();
    const deleted = await store.compareAndCommit({
      transactionId: "delete",
      expectedVersions: new Map([["key", 1]]),
      writes: new Map([["key", { deleted: true }]]),
    });
    expect(deleted.ok).toBe(true);
    expect(await store.read("key")).toBeUndefined();
    expect((await store.snapshot()).get("key")).toMatchObject({
      version: 2,
      deleted: true,
    });
  });

  it("replays identical committed requests and rejects transaction ID reuse with different content", async () => {
    const store = open();
    const request: CommitRequest = {
      transactionId: "idempotent-commit",
      expectedVersions: new Map([["key", null]]),
      writes: new Map([["key", { value: { count: 1 }, deleted: false }]]),
    };
    const first = await store.compareAndCommit(request);
    const replay = await store.compareAndCommit(request);
    expect(replay).toEqual(first);
    expect((await store.read("key"))?.version).toBe(1);
    await expect(
      store.compareAndCommit({
        ...request,
        writes: new Map([["key", { value: { count: 2 }, deleted: false }]]),
      })
    ).rejects.toThrow("reused with a different commit request");
  });

  it("reads durable state and receipts from a separate Node process", async () => {
    const store = open();
    await store.compareAndCommit({
      transactionId: "process-restart-tx",
      expectedVersions: new Map([["durable", null]]),
      writes: new Map([["durable", { value: "survived", deleted: false }]]),
    });
    store.close();
    const moduleUrl = new URL("../src/sqlite-store.ts", import.meta.url).href;
    const script = `import { SqliteStore } from ${JSON.stringify(moduleUrl)};
      const store = new SqliteStore(${JSON.stringify(path)});
      console.log(JSON.stringify({ value: await store.read('durable'), hasReceipt: Boolean(await store.getCommitReceipt('process-restart-tx')) }));
      store.close();`;
    const child = spawnSync(
      process.execPath,
      ["--import", "tsx", "--input-type=module", "-e", script],
      { encoding: "utf8" }
    );
    if (child.error) throw child.error;
    if (child.status !== 0) {
      const detail =
        child.stderr ||
        child.stdout ||
        "child process exited without diagnostic output";
      throw new Error(
        `SQLite process-restart check failed (status ${child.status}); ensure the project dev dependencies, including tsx, are installed:\n${detail}`
      );
    }
    expect(JSON.parse(child.stdout)).toMatchObject({
      value: { value: "survived", version: 1 },
      hasReceipt: true,
    });
  });

  it("fences a stale outbox lease after a later worker reclaims it", async () => {
    const store = open();
    const now = Date.now();
    const outbox: OutboxRecord = {
      id: "lease-1",
      transactionId: "lease-tx",
      agentId: "agent",
      actionType: "notify",
      payload: {},
      idempotencyKey: "lease-key",
      status: "pending",
      attempts: 0,
      createdAt: now,
      availableAt: now,
      leaseUntil: null,
    };
    await store.compareAndCommit({
      transactionId: "lease-tx",
      expectedVersions: new Map(),
      writes: new Map(),
      outbox: [outbox],
    });
    const [stale] = await store.claimOutbox("worker-old", now, 10, 1);
    const [current] = await store.claimOutbox("worker-new", now + 11, 10, 1);
    expect(stale?.id).toBe(current?.id);
    await expect(
      store.settleOutbox("lease-1", "worker-old", "succeeded", now + 12)
    ).rejects.toThrow("not owned");
    await store.settleOutbox("lease-1", "worker-new", "succeeded", now + 12);
    expect((await store.getOutbox("lease-tx"))[0]?.status).toBe("succeeded");
  });

  it("enforces compensation idempotency and status transitions in SQLite", async () => {
    const store = open();
    const record = {
      id: "comp-id",
      transactionId: "comp-tx",
      agentId: "agent",
      actionType: "undo",
      payload: { value: 1 },
      idempotencyKey: "same-key",
      status: "pending" as const,
      attempts: 0,
      createdAt: Date.now(),
    };
    await store.putCompensation(record);
    await store.putCompensation(record);
    await store.putCompensation({ ...record, id: "another-id" });
    expect(await store.getCompensations("comp-tx")).toHaveLength(1);
    await expect(
      store.putCompensation({
        ...record,
        id: "another-id",
        payload: { value: 2 },
      })
    ).rejects.toThrow("reused with a different action");
    await expect(
      store.putCompensation({
        ...record,
        id: "comp-id",
        idempotencyKey: "different-key",
      })
    ).rejects.toThrow("Compensation ID comp-id is already used");

    await store.updateCompensation("comp-id", "running");
    expect(await store.getCompensation("comp-id")).toMatchObject({
      status: "running",
      attempts: 1,
    });
    await expect(
      store.updateCompensation("comp-id", "dismissed")
    ).rejects.toThrow("cannot be dismissed from running");
    await store.updateCompensation("comp-id", "failed", "retry later");
    await store.updateCompensation("comp-id", "dismissed");
    expect((await store.getCompensation("comp-id"))?.status).toBe("dismissed");
    await expect(
      store.updateCompensation("comp-id", "running")
    ).rejects.toThrow("was dismissed");
  });

  it("keeps receipts while outbox or compensation work is open, then prunes completed dependencies", async () => {
    const store = open();
    expect(
      store.database
        .prepare(
          "SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?"
        )
        .get("atp_commits_committed_at")
    ).toBeDefined();
    const createdAt = Date.now();
    await store.putCompensation({
      id: "retention-comp",
      transactionId: "retention-tx",
      agentId: "agent",
      actionType: "undo",
      payload: {},
      idempotencyKey: "retention-key",
      status: "pending",
      attempts: 0,
      createdAt,
    });
    const outbox: OutboxRecord = {
      id: "retention-outbox",
      transactionId: "retention-tx",
      agentId: "agent",
      actionType: "notify",
      payload: {},
      idempotencyKey: "notify-key",
      status: "pending",
      attempts: 0,
      createdAt,
      availableAt: createdAt,
      leaseUntil: null,
    };
    await store.compareAndCommit({
      transactionId: "retention-tx",
      expectedVersions: new Map(),
      writes: new Map(),
      outbox: [outbox],
    });
    const cutoff = Date.now() + 10_000;
    expect(await store.pruneCompleted(cutoff)).toEqual({
      outbox: 0,
      compensations: 0,
      commits: 0,
    });
    expect(await store.getCommitReceipt("retention-tx")).toBeDefined();

    const [claimed] = await store.claimOutbox("worker", createdAt, 10_000, 1);
    await store.settleOutbox(claimed!.id, "worker", "succeeded", createdAt + 1);
    await store.updateCompensation("retention-comp", "running");
    await store.updateCompensation("retention-comp", "succeeded");
    expect(await store.pruneCompleted(cutoff)).toEqual({
      outbox: 1,
      compensations: 1,
      commits: 1,
    });
    expect(await store.getCommitReceipt("retention-tx")).toBeUndefined();
  });
});
