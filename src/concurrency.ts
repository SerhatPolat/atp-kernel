import type { Intent } from "./types.js";
export class LockTimeoutError extends Error {
  constructor(options?: ErrorOptions) {
    super("Timed out waiting for resource lock", options);
    this.name = "LockTimeoutError";
  }
}
export class LockCancelledError extends Error {
  constructor(options?: ErrorOptions) {
    super("Lock acquisition cancelled", options);
    this.name = "LockCancelledError";
  }
}
export function scopesOverlap(a: string, b: string): boolean {
  const x = a.split(":").filter(Boolean),
    y = b.split(":").filter(Boolean);
  return (
    (x.length <= y.length && x.every((p, i) => p === y[i])) ||
    (y.length <= x.length && y.every((p, i) => p === x[i]))
  );
}
interface LockWaiter {
  transactionId: string;
  intents: Intent[];
  resolve: () => void;
  reject: (e: Error) => void;
  timer?: ReturnType<typeof setTimeout>;
  signal?: AbortSignal;
  abort?: () => void;
}
export class ScopeLockManager {
  private held = new Map<string, { tx: string; intent: Intent }[]>();
  private queue: LockWaiter[] = [];
  async acquire(
    tx: string,
    intents: readonly Intent[],
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<void> {
    const normalized = [
      ...new Map(
        intents.map((i) => [`${i.resourceId}\0${i.scope}`, i])
      ).values(),
    ].sort(
      (a, b) =>
        a.resourceId.localeCompare(b.resourceId) ||
        a.scope.localeCompare(b.scope)
    );
    if (signal?.aborted) throw new LockCancelledError();
    if (!normalized.length) return;
    return new Promise<void>((resolve, reject) => {
      const w: LockWaiter = {
        transactionId: tx,
        intents: normalized,
        resolve,
        reject,
        ...(signal ? { signal } : {}),
      };
      if (timeoutMs >= 0)
        w.timer = setTimeout(
          () => this.remove(w, new LockTimeoutError()),
          timeoutMs
        );
      if (signal) {
        w.abort = () => this.remove(w, new LockCancelledError());
        signal.addEventListener("abort", w.abort, { once: true });
      }
      this.queue.push(w);
      this.drain();
    });
  }
  async release(tx: string): Promise<void> {
    for (const [key, locks] of this.held) {
      const next = locks.filter((x) => x.tx !== tx);
      if (next.length) this.held.set(key, next);
      else this.held.delete(key);
    }
    this.drain();
  }
  get pendingCount(): number {
    return this.queue.length;
  }
  get heldCount(): number {
    return [...this.held.values()].reduce((n, x) => n + x.length, 0);
  }
  private remove(w: LockWaiter, error: Error): void {
    const i = this.queue.indexOf(w);
    if (i < 0) return;
    this.queue.splice(i, 1);
    this.cleanup(w);
    w.reject(error);
    this.drain();
  }
  private cleanup(w: LockWaiter): void {
    if (w.timer) clearTimeout(w.timer);
    if (w.signal && w.abort) w.signal.removeEventListener("abort", w.abort);
  }
  private canGrant(w: LockWaiter): boolean {
    for (const next of w.intents)
      for (const locks of this.held.values())
        for (const held of locks) {
          if (held.tx === w.transactionId) continue;
          if (
            next.resourceId === held.intent.resourceId &&
            scopesOverlap(next.scope, held.intent.scope)
          )
            return false;
        }
    return true;
  }
  private drain(): void {
    for (let i = 0; i < this.queue.length; ) {
      const w = this.queue[i]!;
      if (w.signal?.aborted) {
        this.remove(w, new LockCancelledError());
        continue;
      }
      if (!this.canGrant(w)) {
        i++;
        continue;
      }
      this.queue.splice(i, 1);
      this.cleanup(w);
      for (const intent of w.intents) {
        const list = this.held.get(intent.resourceId) ?? [];
        list.push({ tx: w.transactionId, intent });
        this.held.set(intent.resourceId, list);
      }
      w.resolve();
    }
  }
}
