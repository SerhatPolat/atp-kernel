import { describe, it, expect } from "vitest";
import {
  AgentTransactionKernel,
  ConflictError,
  LifecycleError,
  TransactionAlreadyCommittedError,
  classify,
} from "../src/kernel.js";
import { InMemoryStore } from "../src/store.js";
import {
  ScopeLockManager,
  scopesOverlap,
  LockCancelledError,
  LockTimeoutError,
} from "../src/concurrency.js";
import { RecoveryEngine } from "../src/recovery.js";
import {
  StoreAdapterError,
  type OutboxRecord,
  type TelemetryEvent,
  type TransactionContext,
} from "../src/types.js";

async function seed(store: InMemoryStore, key: string, value: number) {
  await store.compareAndCommit({
    transactionId: `seed:${key}`,
    expectedVersions: new Map([[key, null]]),
    writes: new Map([[key, { value, deleted: false }]]),
  });
}
describe("ATP kernel", () => {
  it("serializes conflicting concurrent updates with optimistic retry and no lost update", async () => {
    const k = new AgentTransactionKernel({ maxRetries: 4 });
    await seed(k.store as InMemoryStore, "n", 0);
    let gate!: () => void;
    const pause = new Promise<void>((r) => (gate = r));
    let reads = 0;
    const increment = (id: string) =>
      k.run(id, async (tx) => {
        const n = Number(await tx.get("n"));
        if (++reads === 2) gate();
        await pause;
        await tx.set("n", n + 1);
      });
    await Promise.all([increment("a"), increment("b")]);
    expect((await k.store.read("n"))?.value).toBe(2);
  });
  it("commits unrelated writes and detects stale read versions", async () => {
    const s = new InMemoryStore();
    await seed(s, "x", 1);
    const snap = await s.snapshot();
    const result = await s.compareAndCommit({
      transactionId: "other",
      expectedVersions: new Map([["x", 1]]),
      writes: new Map([["x", { value: 2, deleted: false }]]),
    });
    expect(result.ok).toBe(true);
    const stale = await s.compareAndCommit({
      transactionId: "stale",
      expectedVersions: new Map([["x", 1]]),
      writes: new Map([["x", { value: 3, deleted: false }]]),
    });
    expect(stale.ok).toBe(false);
    const unrelated = await s.compareAndCommit({
      transactionId: "u",
      expectedVersions: new Map([["y", null]]),
      writes: new Map([["y", { value: 4, deleted: false }]]),
    });
    expect(unrelated.ok).toBe(true);
    expect(snap.has("x")).toBe(true);
  });
  it("handles tombstone deletes and atomic failure", async () => {
    const s = new InMemoryStore();
    await seed(s, "a", 1);
    await seed(s, "b", 2);
    const failed = await s.compareAndCommit({
      transactionId: "fail",
      expectedVersions: new Map([
        ["a", 0],
        ["b", 2],
      ]),
      writes: new Map([
        ["a", { value: 8, deleted: false }],
        ["b", { deleted: true }],
      ]),
    });
    expect(failed.ok).toBe(false);
    expect((await s.read("a"))?.value).toBe(1);
    const del = await s.compareAndCommit({
      transactionId: "del",
      expectedVersions: new Map([["b", 1]]),
      writes: new Map([["b", { deleted: true }]]),
    });
    expect(del.ok).toBe(true);
    expect(await s.read("b")).toBeUndefined();
  });
  it("validates outbox payloads before changing state", async () => {
    const s = new InMemoryStore();
    await seed(s, "a", 1);
    const now = Date.now();
    const invalid = {
      id: "bad",
      transactionId: "bad",
      agentId: "a",
      actionType: "bad",
      payload: () => undefined,
      idempotencyKey: "bad",
      status: "pending",
      attempts: 0,
      createdAt: now,
      availableAt: now,
      leaseUntil: null,
    } as unknown as OutboxRecord;
    await expect(
      s.compareAndCommit({
        transactionId: "bad",
        expectedVersions: new Map([["a", 1]]),
        writes: new Map([["a", { value: 2, deleted: false }]]),
        outbox: [invalid],
      })
    ).rejects.toThrow();
    expect((await s.read("a"))?.value).toBe(1);
  });
  it("replays committed transaction receipts without duplicating state or outbox", async () => {
    const s = new InMemoryStore();
    const now = Date.now();
    const outbox: OutboxRecord = {
      id: "out-1",
      transactionId: "tx-1",
      agentId: "agent",
      actionType: "notify",
      payload: { x: 1 },
      idempotencyKey: "key-1",
      status: "pending",
      attempts: 0,
      createdAt: now,
      availableAt: now,
      leaseUntil: null,
    };
    const request = {
      transactionId: "tx-1",
      expectedVersions: new Map([["x", null]]),
      writes: new Map([["x", { value: 1, deleted: false }]]),
      outbox: [outbox],
    };
    const first = await s.compareAndCommit(request),
      second = await s.compareAndCommit(request);
    expect(second).toEqual(first);
    expect((await s.read("x"))?.version).toBe(1);
    expect(await s.getOutbox()).toHaveLength(1);
    expect(await s.pruneCompleted(now + 1)).toEqual({
      outbox: 0,
      compensations: 0,
      commits: 0,
    });
    await expect(
      s.compareAndCommit({
        ...request,
        writes: new Map([["x", { value: 2, deleted: false }]]),
      })
    ).rejects.toThrow("reused with a different");
  });
  it("does not write state if compensation dismissal validation fails or crosses transactions", async () => {
    const s = new InMemoryStore();
    await seed(s, "a", 1);
    await s.putCompensation({
      id: "foreign",
      transactionId: "other",
      agentId: "a",
      actionType: "undo",
      payload: {},
      idempotencyKey: "key",
      status: "pending",
      attempts: 0,
      createdAt: Date.now(),
    });
    await expect(
      s.compareAndCommit({
        transactionId: "bad",
        expectedVersions: new Map([["a", 1]]),
        writes: new Map([["a", { value: 2, deleted: false }]]),
        dismissCompensations: ["foreign"],
      })
    ).rejects.toThrow("cannot be dismissed");
    expect((await s.read("a"))?.value).toBe(1);
    expect((await s.getCompensations())[0]?.status).toBe("pending");
  });
  it("retries with a fresh workspace, closes prior contexts, and persists only the winning outbox actions", async () => {
    const k = new AgentTransactionKernel({ maxRetries: 2 });
    await seed(k.store as InMemoryStore, "v", 0);
    let n = 0,
      effects = 0;
    k.outbox.register("test.effect", {
      execute: async () => {
        effects++;
      },
    });
    const contexts: Array<Parameters<Parameters<typeof k.run>[1]>[0]> = [];
    const result = await k.run("agent", async (tx) => {
      contexts.push(tx);
      const v = Number(await tx.get("v"));
      tx.afterCommit("test.effect", { attempt: n }, "effect-key");
      if (n++ === 0)
        await k.store.compareAndCommit({
          transactionId: "racer",
          expectedVersions: new Map([["v", 1]]),
          writes: new Map([["v", { value: 5, deleted: false }]]),
        });
      await tx.set("v", v + 1);
      return v;
    });
    expect(result.attempts).toBe(2);
    expect(result.value).toBe(5);
    expect((await k.store.read("v"))?.value).toBe(6);
    expect(effects).toBe(0);
    expect(await k.outbox.dispatchBatch("worker")).toEqual({
      claimed: 1,
      succeeded: 1,
      failed: 0,
    });
    expect(effects).toBe(1);
    await expect(contexts[0]!.get("v")).rejects.toBeInstanceOf(LifecycleError);
  });
  it("commits state and outbox atomically and retries failed actions with backoff", async () => {
    const k = new AgentTransactionKernel({
      outbox: { baseBackoffMs: 0, maxBackoffMs: 0 },
    });
    let calls = 0;
    k.outbox.register("notify", {
      execute: async () => {
        if (calls++ === 0) throw Error("temporary");
      },
    });
    await k.run("agent", async (tx) => {
      await tx.set("committed", true);
      tx.afterCommit("notify", { message: "ready" }, "notify-1");
    });
    expect((await k.store.read("committed"))?.value).toBe(true);
    expect(await k.outbox.dispatchBatch("worker")).toEqual({
      claimed: 1,
      succeeded: 0,
      failed: 1,
    });
    expect(await k.outbox.dispatchBatch("worker")).toEqual({
      claimed: 1,
      succeeded: 1,
      failed: 0,
    });
    expect(calls).toBe(2);
  });
  it("fences stale outbox workers when a lease expires", async () => {
    const s = new InMemoryStore(),
      k = new AgentTransactionKernel({ store: s });
    await k.run("agent", async (tx) =>
      tx.afterCommit("notify", { x: 1 }, "key")
    );
    const now = Date.now();
    const [first] = await s.claimOutbox("worker-1", now, 10, 1);
    const [second] = await s.claimOutbox("worker-2", now + 11, 10, 1);
    expect(first?.id).toBe(second?.id);
    await expect(
      s.settleOutbox(first!.id, "worker-1", "succeeded", now + 12)
    ).rejects.toThrow("not owned");
    await s.settleOutbox(second!.id, "worker-2", "succeeded", now + 12);
  });
  it("deduplicates compensations across attempts and dismisses them atomically on commit", async () => {
    const k = new AgentTransactionKernel({
      maxRetries: 1,
      retryBaseDelayMs: 0,
    });
    await seed(k.store as InMemoryStore, "v", 0);
    let runs = 0,
      undos = 0;
    k.recovery.register("undo", {
      execute: async () => {
        undos++;
      },
    });
    await k.run("agent", async (tx) => {
      const v = Number(await tx.get("v"));
      await tx.compensate("undo", { target: "v" }, "undo-key");
      if (runs++ === 0)
        await k.store.compareAndCommit({
          transactionId: "racer",
          expectedVersions: new Map([["v", 1]]),
          writes: new Map([["v", { value: 10, deleted: false }]]),
        });
      await tx.set("v", v + 1);
    });
    const history = await k.recovery.getHistory();
    expect(history).toHaveLength(1);
    expect(history[0]?.status).toBe("dismissed");
    expect(await k.recovery.recover()).toEqual({ succeeded: 0, failed: 0 });
    expect(undos).toBe(0);
  });
  it("deduplicates compensation recovery after every attempt conflicts", async () => {
    const k = new AgentTransactionKernel({
      maxRetries: 1,
      retryBaseDelayMs: 0,
    });
    await seed(k.store as InMemoryStore, "v", 0);
    let handlers = 0,
      undos = 0;
    k.recovery.register("undo", {
      execute: async () => {
        undos++;
      },
    });
    await expect(
      k.run("agent", async (tx) => {
        const v = Number(await tx.get("v"));
        await tx.compensate("undo", { target: "v" }, "same-key");
        const current = await k.store.read("v");
        await k.store.compareAndCommit({
          transactionId: `racer-${handlers}`,
          expectedVersions: new Map([["v", current!.version]]),
          writes: new Map([
            ["v", { value: Number(current!.value) + 1, deleted: false }],
          ]),
        });
        handlers++;
        await tx.set("v", v + 1);
      })
    ).rejects.toThrow("Concurrent write conflict");
    expect(handlers).toBe(2);
    expect(undos).toBe(1);
    expect(await k.recovery.getHistory()).toHaveLength(1);
  });
  it("accepts an injected async lock provider and awaits release", async () => {
    let acquired = 0,
      released = 0;
    const k = new AgentTransactionKernel({
      lockProvider: {
        acquire: async () => {
          acquired++;
        },
        release: async () => {
          await new Promise((resolve) => setTimeout(resolve, 2));
          released++;
        },
      },
    });
    await k.run("agent", (tx) =>
      tx.acquire([{ resourceId: "db", scope: "db:users" }])
    );
    expect(acquired).toBe(1);
    expect(released).toBe(1);
  });
  it("reports lock-release failures without misreporting a committed transaction", async () => {
    const k = new AgentTransactionKernel({
      lockProvider: {
        acquire: async () => undefined,
        release: async () => {
          throw Error("backend unavailable");
        },
      },
    });
    const result = await k.run("agent", (tx) => tx.set("k", 1));
    expect(result.transactionId).toBeTruthy();
    expect((await k.store.read("k"))?.value).toBe(1);
    expect((await k.store.getAudit()).at(-1)?.type).toBe("lock_release_failed");
  });
  it("retries lock timeouts by default and supports opting out", async () => {
    const retry = new AgentTransactionKernel({
      maxRetries: 1,
      retryBaseDelayMs: 0,
    });
    let count = 0;
    const result = await retry.run("agent", async () => {
      if (count++ === 0) throw new LockTimeoutError();
      return "done";
    });
    expect(result.attempts).toBe(2);
    const noRetry = new AgentTransactionKernel({
      maxRetries: 2,
      retryLockTimeout: false,
    });
    await expect(
      noRetry.run("agent", async () => {
        throw new LockTimeoutError();
      })
    ).rejects.toBeInstanceOf(LockTimeoutError);
  });
  it("cancels during retry backoff, preserves the cause, and exposes the signal to the handler", async () => {
    const controller = new AbortController();
    let released = 0;
    const k = new AgentTransactionKernel({
      maxRetries: 3,
      retryBaseDelayMs: 10_000,
      lockProvider: {
        acquire: async () => undefined,
        release: async () => {
          if (released++ === 0) controller.abort();
        },
      },
    });
    await seed(k.store as InMemoryStore, "v", 0);
    let runs = 0;
    const outcome = await k
      .run(
        "agent",
        async (tx) => {
          expect(tx.signal).toBe(controller.signal);
          const v = Number(await tx.get("v"));
          if (runs++ === 0)
            await k.store.compareAndCommit({
              transactionId: "racer",
              expectedVersions: new Map([["v", 1]]),
              writes: new Map([["v", { value: 2, deleted: false }]]),
            });
          await tx.set("v", v + 1);
        },
        { signal: controller.signal }
      )
      .then(
        () => null,
        (error) => error as Error
      );
    expect(outcome).toBeInstanceOf(LockCancelledError);
    if (outcome instanceof Error)
      expect(outcome.cause).toBeInstanceOf(LockCancelledError);
    expect(runs).toBe(1);
  });
  it("classifies branded adapter failures as store failures", () => {
    expect(classify(new StoreAdapterError("read", Error("offline")))).toBe(
      "store"
    );
  });
  it("retries compareAndCommit store errors only within the bounded commit retry policy", async () => {
    class CompareFailStore extends InMemoryStore {
      fail = false;
      calls = 0;
      override async compareAndCommit(
        request: Parameters<InMemoryStore["compareAndCommit"]>[0]
      ) {
        if (this.fail) {
          this.calls++;
          throw new StoreAdapterError("compareAndCommit", Error("offline"));
        }
        return super.compareAndCommit(request);
      }
    }
    const store = new CompareFailStore();
    await seed(store, "x", 0);
    store.fail = true;
    const k = new AgentTransactionKernel({
      store,
      maxRetries: 4,
      commitRetries: 1,
      retryBaseDelayMs: 0,
    });
    await expect(k.run("agent", (tx) => tx.set("x", 1))).rejects.toBeInstanceOf(
      StoreAdapterError
    );
    expect(store.calls).toBe(2);
    expect((await store.read("x"))?.value).toBe(0);
    expect((await store.getAudit()).at(-1)?.data.kind).toBe("store");
  });
  it("cancels during commit retry backoff with a cancellation error", async () => {
    const controller = new AbortController();
    class CommitFailStore extends InMemoryStore {
      calls = 0;
      override async compareAndCommit(
        _request: Parameters<InMemoryStore["compareAndCommit"]>[0]
      ): Promise<Awaited<ReturnType<InMemoryStore["compareAndCommit"]>>> {
        this.calls++;
        setTimeout(() => controller.abort(), 0);
        throw new StoreAdapterError("compareAndCommit", Error("offline"));
      }
    }
    const store = new CommitFailStore(),
      kernel = new AgentTransactionKernel({
        store,
        commitRetries: 3,
        retryBaseDelayMs: 10_000,
        retryMaxDelayMs: 10_000,
      });
    const outcome = await kernel
      .run("agent", (tx) => tx.set("x", 1), { signal: controller.signal })
      .then(
        () => null,
        (error) => error as Error
      );
    expect(outcome).toBeInstanceOf(LockCancelledError);
    expect(store.calls).toBe(1);
    expect((await store.getAudit()).at(-1)?.data.kind).toBe("cancelled");
  });
  it("makes exactly one compareAndCommit call when commitRetries is zero", async () => {
    class CompareFailStore extends InMemoryStore {
      calls = 0;
      override async compareAndCommit(
        _request: Parameters<InMemoryStore["compareAndCommit"]>[0]
      ): Promise<Awaited<ReturnType<InMemoryStore["compareAndCommit"]>>> {
        this.calls++;
        throw new StoreAdapterError("compareAndCommit", Error("offline"));
      }
    }
    const store = new CompareFailStore(),
      kernel = new AgentTransactionKernel({
        store,
        commitRetries: 0,
        maxRetries: 5,
      });
    await expect(
      kernel.run("agent", (tx) => tx.set("x", 1))
    ).rejects.toBeInstanceOf(StoreAdapterError);
    expect(store.calls).toBe(1);
    expect(await store.read("x")).toBeUndefined();
  });
  it("enforces lifecycle and keeps transaction state read-only", async () => {
    const k = new AgentTransactionKernel();
    let saved: TransactionContext | undefined;
    await k.run("a", async (tx) => {
      saved = tx;
      await tx.set("x", 1);
    });
    await expect(saved!.get("x")).rejects.toBeInstanceOf(LifecycleError);
    expect(() => Object.assign(saved!, { state: "active" })).toThrow();
  });
  it("uses delimiter-aware hierarchy", () => {
    expect(scopesOverlap("repo:auth", "repo:auth:login")).toBe(true);
    expect(scopesOverlap("repo:auth", "repo:authentication")).toBe(false);
  });
  it("times out and cancels locks without leaks", async () => {
    const l = new ScopeLockManager();
    await l.acquire("one", [{ resourceId: "r", scope: "r:x" }], 100);
    await expect(
      l.acquire("two", [{ resourceId: "r", scope: "r:x" }], 5)
    ).rejects.toBeInstanceOf(LockTimeoutError);
    const c = new AbortController();
    const p = l.acquire(
      "three",
      [{ resourceId: "r", scope: "r:x" }],
      1000,
      c.signal
    );
    c.abort();
    await expect(p).rejects.toBeInstanceOf(LockCancelledError);
    await l.release("one");
    expect(l.pendingCount).toBe(0);
    expect(l.heldCount).toBe(0);
  });
  it("grants contending waiters FIFO and sorts multi-resource acquisition", async () => {
    const l = new ScopeLockManager();
    await l.acquire(
      "owner",
      [
        { resourceId: "z", scope: "z" },
        { resourceId: "a", scope: "a" },
      ],
      100
    );
    const order: string[] = [];
    const first = l
      .acquire("first", [{ resourceId: "a", scope: "a" }], 1000)
      .then(() => order.push("first"));
    const second = l
      .acquire("second", [{ resourceId: "a", scope: "a" }], 1000)
      .then(() => order.push("second"));
    expect(l.pendingCount).toBe(2);
    await l.release("owner");
    await first;
    await l.release("first");
    await second;
    expect(order).toEqual(["first", "second"]);
    expect(l.heldCount).toBe(1);
    await l.release("second");
    expect(l.heldCount).toBe(0);
  });
  it("detects overlapping multi-intent contention while allowing unrelated scopes", async () => {
    const l = new ScopeLockManager();
    await l.acquire(
      "owner",
      [
        { resourceId: "repo", scope: "repo:auth" },
        { resourceId: "db", scope: "db:users" },
      ],
      100
    );
    await expect(
      l.acquire(
        "contender",
        [
          { resourceId: "repo", scope: "repo:auth:login" },
          { resourceId: "other", scope: "other" },
        ],
        5
      )
    ).rejects.toBeInstanceOf(LockTimeoutError);
    await l.acquire(
      "unrelated",
      [{ resourceId: "repo", scope: "repo:billing" }],
      100
    );
    await l.release("owner");
    await l.release("unrelated");
  });
  it("times out on a deadlock formed across separate acquire calls", async () => {
    const l = new ScopeLockManager();
    await l.acquire("A", [{ resourceId: "a", scope: "a" }], 100);
    await l.acquire("B", [{ resourceId: "b", scope: "b" }], 100);
    const results = await Promise.allSettled([
      l.acquire("A", [{ resourceId: "b", scope: "b" }], 5),
      l.acquire("B", [{ resourceId: "a", scope: "a" }], 5),
    ]);
    expect(
      results.every(
        (result) =>
          result.status === "rejected" &&
          result.reason instanceof LockTimeoutError
      )
    ).toBe(true);
    await l.release("A");
    await l.release("B");
    expect(l.pendingCount).toBe(0);
    expect(l.heldCount).toBe(0);
  });
  it("compensation failures remain recoverable, idempotent, and audited", async () => {
    const s = new InMemoryStore(),
      r = new RecoveryEngine(s);
    let calls = 0;
    r.register("undo", {
      execute: async (_p, key) => {
        expect(key).toBe("idempotent");
        if (calls++ === 0) throw Error("temporary");
      },
    });
    await r.record({
      id: "c1",
      transactionId: "t",
      agentId: "a",
      actionType: "undo",
      payload: { x: 1 },
      idempotencyKey: "idempotent",
    });
    expect(await r.recover("t")).toEqual({ succeeded: 0, failed: 1 });
    expect(await r.recover("t")).toEqual({ succeeded: 1, failed: 0 });
    expect(calls).toBe(2);
    expect((await s.getAudit("t")).map((event) => event.type)).toEqual([
      "compensation_failed",
      "compensation_succeeded",
    ]);
  });
  it("brands compensation persistence failures as store errors", async () => {
    class PutFailStore extends InMemoryStore {
      override async putCompensation() {
        throw Error("backend unavailable");
      }
    }
    const recovery = new RecoveryEngine(new PutFailStore());
    await expect(
      recovery.record({
        id: "c",
        transactionId: "t",
        agentId: "a",
        actionType: "undo",
        payload: {},
        idempotencyKey: "k",
      })
    ).rejects.toMatchObject({
      name: "StoreAdapterError",
      operation: "putCompensation",
    });
  });
  it("continues recovery when one compensation status update and audit fail", async () => {
    class FlakyRecoveryStore extends InMemoryStore {
      override async updateCompensation(
        id: string,
        status: Parameters<InMemoryStore["updateCompensation"]>[1],
        error?: string
      ) {
        if (id === "c1" && status === "failed")
          throw Error("transient update failure");
        return super.updateCompensation(id, status, error);
      }
      override async appendAudit(
        event: Parameters<InMemoryStore["appendAudit"]>[0]
      ) {
        if (event.type === "compensation_failed")
          throw Error("transient audit failure");
        return super.appendAudit(event);
      }
    }
    const s = new FlakyRecoveryStore(),
      r = new RecoveryEngine(s);
    r.register("undo", {
      execute: async (_p, key) => {
        if (key === "fail") throw Error("undo failed");
      },
    });
    const entries: Array<[string, string]> = [
      ["c1", "fail"],
      ["c2", "success"],
    ];
    for (const [id, key] of entries)
      await r.record({
        id,
        transactionId: "t",
        agentId: "a",
        actionType: "undo",
        payload: {},
        idempotencyKey: key,
      });
    expect(await r.recover("t")).toEqual({ succeeded: 1, failed: 1 });
    const history = await r.getHistory("t");
    expect(history.find((record) => record.id === "c1")?.status).toBe(
      "running"
    );
    expect(history.find((record) => record.id === "c2")?.status).toBe(
      "succeeded"
    );
  });
  it("continues an outbox batch after one record cannot be settled", async () => {
    class FlakySettleStore extends InMemoryStore {
      failed = false;
      override async settleOutbox(
        id: string,
        workerId: string,
        status: Parameters<InMemoryStore["settleOutbox"]>[2],
        availableAt: number,
        error?: string
      ) {
        if (status === "succeeded" && !this.failed) {
          this.failed = true;
          throw Error("settle unavailable");
        }
        return super.settleOutbox(id, workerId, status, availableAt, error);
      }
    }
    const store = new FlakySettleStore(),
      k = new AgentTransactionKernel({ store });
    let calls = 0;
    k.outbox.register("notify", {
      execute: async () => {
        calls++;
      },
    });
    await k.run("agent", async (tx) => {
      tx.afterCommit("notify", { n: 1 }, "k1");
      tx.afterCommit("notify", { n: 2 }, "k2");
    });
    expect(await k.outbox.dispatchBatch("worker", 2)).toEqual({
      claimed: 2,
      succeeded: 1,
      failed: 1,
    });
    expect(calls).toBe(2);
  });
  it("treats outbox audit failure as best-effort after successful settlement", async () => {
    class FlakyAuditStore extends InMemoryStore {
      override async appendAudit(
        event: Parameters<InMemoryStore["appendAudit"]>[0]
      ) {
        if (event.type === "outbox_action_succeeded")
          throw Error("audit unavailable");
        return super.appendAudit(event);
      }
    }
    const k = new AgentTransactionKernel({ store: new FlakyAuditStore() });
    k.outbox.register("notify", { execute: async () => undefined });
    await k.run("agent", async (tx) =>
      tx.afterCommit("notify", { x: 1 }, "key")
    );
    expect(await k.outbox.dispatchBatch("worker")).toEqual({
      claimed: 1,
      succeeded: 1,
      failed: 0,
    });
    expect((await k.outbox.getHistory())[0]?.status).toBe("succeeded");
  });
  it("worker survives a transient store failure", async () => {
    const controller = new AbortController();
    class FlakyStore extends InMemoryStore {
      calls = 0;
      override async claimOutbox(
        workerId: string,
        now: number,
        leaseMs: number,
        limit: number
      ): Promise<readonly OutboxRecord[]> {
        this.calls++;
        if (this.calls === 1) throw Error("temporary store outage");
        controller.abort();
        return super.claimOutbox(workerId, now, leaseMs, limit);
      }
    }
    const store = new FlakyStore(),
      k = new AgentTransactionKernel({
        store,
        outbox: { baseBackoffMs: 0, maxBackoffMs: 0 },
      });
    await k.outbox.runWorker({
      workerId: "worker",
      pollIntervalMs: 0,
      signal: controller.signal,
    });
    expect(store.calls).toBe(2);
  });
  it("exposes outbox history, telemetry, and explicit retention cleanup", async () => {
    const events: TelemetryEvent[] = [];
    const k = new AgentTransactionKernel({
      onEvent: (event) => {
        events.push(event);
      },
    });
    k.outbox.register("notify", { execute: async () => undefined });
    await k.run("agent", async (tx) => {
      await tx.compensate("undo", { x: 1 }, "undo-1");
      tx.afterCommit("notify", { x: 1 }, "notify-1");
    });
    expect((await k.recovery.getHistory())[0]?.status).toBe("dismissed");
    expect((await k.outbox.getHistory())[0]?.status).toBe("pending");
    await k.outbox.dispatchBatch("worker");
    expect((await k.outbox.getHistory())[0]?.status).toBe("succeeded");
    expect(
      events.some((event) => event.name === "outbox_action_succeeded")
    ).toBe(true);
    const cutoff = Date.now() + 1;
    expect(await k.store.pruneCompleted(cutoff)).toEqual({
      outbox: 1,
      compensations: 1,
      commits: 1,
    });
    expect(await k.store.pruneAudit(cutoff)).toBeGreaterThan(0);
  });
  it("keeps audit sequence and terminal consistency", async () => {
    const k = new AgentTransactionKernel();
    await k.run("a", (tx) => tx.set("k", 1));
    const events = await k.store.getAudit();
    expect(events.map((e) => e.sequence)).toEqual([1, 2, 3]);
    expect(events.at(-1)?.type).toBe("transaction_committed");
  });
  it("classifies failed handler and rejects exhausted conflicts", async () => {
    const k = new AgentTransactionKernel({ maxRetries: 0 });
    await expect(
      k.run("a", async () => {
        throw new Error("no");
      })
    ).rejects.toThrow("no");
    const c = new AgentTransactionKernel({ maxRetries: 0 });
    await seed(c.store as InMemoryStore, "x", 1);
    await expect(
      c.run("a", async (tx) => {
        const v = Number(await tx.get("x"));
        await c.store.compareAndCommit({
          transactionId: "r",
          expectedVersions: new Map([["x", 1]]),
          writes: new Map([["x", { value: 3, deleted: false }]]),
        });
        await tx.set("x", v + 1);
      })
    ).rejects.toBeInstanceOf(ConflictError);
  });
  it("reconciles an ambiguous in-flight commit through its receipt without rerunning the handler", async () => {
    class LostReplyStore extends InMemoryStore {
      calls = 0;
      receiptChecks: boolean[] = [];
      override async compareAndCommit(
        request: Parameters<InMemoryStore["compareAndCommit"]>[0]
      ) {
        this.calls++;
        const result = await super.compareAndCommit(request);
        if (result.ok && this.calls === 1)
          throw new StoreAdapterError("compareAndCommit", Error("reply lost"));
        return result;
      }
      override async getCommitReceipt(transactionId: string) {
        const receipt = await super.getCommitReceipt(transactionId);
        this.receiptChecks.push(receipt !== undefined);
        return receipt;
      }
    }
    const store = new LostReplyStore(),
      k = new AgentTransactionKernel({ store });
    let handlers = 0;
    const handler = async (tx: TransactionContext) => {
      handlers++;
      await tx.set("committed", true);
      tx.afterCommit("notify", { x: 1 }, "notify-key");
      return "complete";
    };
    const result = await k.run("agent", handler, {
      transactionId: "operation-1",
    });
    expect(result.value).toBe("complete");
    expect(result.attempts).toBe(1);
    expect(store.calls).toBe(1);
    expect(store.receiptChecks).toEqual([false, true]);
    expect(await store.getOutbox()).toHaveLength(1);
    const duplicate = await k
      .run("agent", handler, { transactionId: "operation-1" })
      .then(
        () => null,
        (error) => error
      );
    expect(duplicate).toBeInstanceOf(TransactionAlreadyCommittedError);
    expect((duplicate as TransactionAlreadyCommittedError).receipt.ok).toBe(
      true
    );
    expect(store.receiptChecks).toEqual([false, true, true]);
    expect(handlers).toBe(1);
  });
  it("audits a snapshot outage without emitting a rollback for an unstarted transaction", async () => {
    class SnapshotFailStore extends InMemoryStore {
      override async snapshot(): Promise<
        Awaited<ReturnType<InMemoryStore["snapshot"]>>
      > {
        throw Error("snapshot offline");
      }
    }
    const store = new SnapshotFailStore(),
      k = new AgentTransactionKernel({ store });
    await expect(
      k.run("agent", async () => undefined, { transactionId: "snapshot-fail" })
    ).rejects.toBeInstanceOf(StoreAdapterError);
    const events = await store.getAudit("snapshot-fail");
    expect(events.map((event) => event.type)).toEqual(["transaction_failed"]);
    expect(events[0]?.data).toMatchObject({ phase: "snapshot", kind: "store" });
  });
  it("does not call a failed-to-start transaction rolled back", async () => {
    class StartAuditFailStore extends InMemoryStore {
      override async appendAudit(
        event: Parameters<InMemoryStore["appendAudit"]>[0]
      ) {
        if (event.type === "transaction_started")
          throw Error("audit unavailable");
        return super.appendAudit(event);
      }
    }
    const store = new StartAuditFailStore(),
      k = new AgentTransactionKernel({ store });
    let called = false;
    await expect(
      k.run(
        "agent",
        async () => {
          called = true;
        },
        { transactionId: "start-audit-fail" }
      )
    ).rejects.toBeInstanceOf(StoreAdapterError);
    expect(called).toBe(false);
    expect(
      (await store.getAudit("start-audit-fail")).map((event) => event.type)
    ).toEqual(["transaction_failed"]);
  });
  it("rejects compensation key reuse with a different action payload", async () => {
    const k = new AgentTransactionKernel({ maxRetries: 0 });
    k.recovery.register("undo", { execute: async () => undefined });
    await expect(
      k.run("agent", async (tx) => {
        await tx.compensate("undo", { value: 1 }, "same-key");
        await tx.compensate("undo", { value: 2 }, "same-key");
      })
    ).rejects.toThrow("reused with a different action");
    expect(await k.recovery.getHistory()).toHaveLength(1);
  });
  it("deduplicates compensation persistence by transaction and idempotency key", async () => {
    const store = new InMemoryStore();
    const first = {
      id: "comp-a",
      transactionId: "tx-a",
      agentId: "agent",
      actionType: "undo",
      payload: { value: 1 },
      idempotencyKey: "same",
      status: "pending" as const,
      attempts: 0,
      createdAt: 1,
    };
    await store.putCompensation(first);
    await store.putCompensation({ ...first, id: "comp-b", createdAt: 2 });
    expect(await store.getCompensations("tx-a")).toHaveLength(1);
    await expect(
      store.putCompensation({ ...first, id: "comp-c", payload: { value: 2 } })
    ).rejects.toThrow("reused with a different action");
  });
  it("reports a compensation ID collision separately from idempotency-key reuse", async () => {
    const store = new InMemoryStore();
    await store.putCompensation({
      id: "shared-id",
      transactionId: "tx-a",
      agentId: "agent",
      actionType: "undo",
      payload: {},
      idempotencyKey: "key-a",
      status: "pending",
      attempts: 0,
      createdAt: 1,
    });
    await expect(
      store.putCompensation({
        id: "shared-id",
        transactionId: "tx-a",
        agentId: "agent",
        actionType: "undo",
        payload: {},
        idempotencyKey: "key-b",
        status: "pending",
        attempts: 0,
        createdAt: 2,
      })
    ).rejects.toThrow("Compensation ID shared-id is already used");
  });
  it("audits an operator compensation dismissal", async () => {
    const store = new InMemoryStore(),
      recovery = new RecoveryEngine(store);
    await recovery.record({
      id: "dismiss-me",
      transactionId: "tx",
      agentId: "agent",
      actionType: "undo",
      payload: { x: 1 },
      idempotencyKey: "undo-key",
    });
    await recovery.dismiss("dismiss-me");
    expect((await recovery.getHistory("tx"))[0]?.status).toBe("dismissed");
    expect((await store.getAudit("tx")).map((event) => event.type)).toEqual([
      "compensation_dismissed",
    ]);
  });
});
