import { AgentTransactionKernel } from "./kernel.js";

const kernel = new AgentTransactionKernel({ maxRetries: 5 });

// First, race two agents on one value. OCC retries the stale attempt instead of losing an update.
await kernel.store.compareAndCommit({
  transactionId: "seed-balance",
  expectedVersions: new Map([["balance", null]]),
  writes: new Map([["balance", { value: 0, deleted: false }]]),
});
const add = (agentId: string, amount: number) =>
  kernel.run(agentId, async (tx) => {
    const current = Number((await tx.get("balance")) ?? 0);
    await new Promise((resolve) => setTimeout(resolve, 5));
    await tx.set("balance", current + amount);
    return current + amount;
  });
const increments = await Promise.all([add("agent-A", 10), add("agent-B", 15)]);

// Next, hold a parent scope while another agent requests a child scope. The child waits
// because repo:auth overlaps repo:auth:login on colon-delimited segment boundaries.
kernel.recovery.register("restore-auth-policy", {
  execute: async () => undefined,
});
const trace: string[] = [];
let signalParentAcquired!: () => void;
const parentAcquired = new Promise<void>((resolve) => {
  signalParentAcquired = resolve;
});
let releaseParent!: () => void;
const parentRelease = new Promise<void>((resolve) => {
  releaseParent = resolve;
});

const policyAgent = kernel.run("policy-agent", async (tx) => {
  await tx.acquire([{ resourceId: "repo", scope: "repo:auth" }]);
  trace.push("policy-agent acquired repo:auth");
  await tx.set("repo:auth:policy", { mode: "managed" });
  await tx.compensate(
    "restore-auth-policy",
    { key: "repo:auth:policy" },
    "policy-agent:auth-policy"
  );
  signalParentAcquired();
  await parentRelease;
});

await parentAcquired;
const loginAgent = kernel.run("login-agent", async (tx) => {
  await tx.acquire([{ resourceId: "repo", scope: "repo:auth:login" }]);
  trace.push("login-agent acquired repo:auth:login");
  await tx.set("repo:auth:login", { enabled: true });
});

// Let login-agent enter the FIFO lock queue before releasing the broader scope.
await new Promise((resolve) => setTimeout(resolve, 10));
releaseParent();
await Promise.all([policyAgent, loginAgent]);

console.log(
  JSON.stringify(
    {
      increments: increments.map((result) => ({
        transactionId: result.transactionId,
        attempts: result.attempts,
      })),
      balance: await kernel.store.read("balance"),
      hierarchy: {
        acquisitionOrder: trace,
        policy: await kernel.store.read("repo:auth:policy"),
        login: await kernel.store.read("repo:auth:login"),
        compensationAfterCommit: (await kernel.recovery.getHistory()).find(
          (record) => record.idempotencyKey === "policy-agent:auth-policy"
        )?.status,
      },
    },
    null,
    2
  )
);
