import type {
  JsonValue,
  OutboxRecord,
  StoreAdapter,
  VersionedValue,
  WriteEntry,
} from "./types.js";
/** One fresh optimistic workspace per attempt. Reads record absent keys as version null. */
export class TransactionWorkspace {
  private reads = new Map<string, number | null>();
  private writes = new Map<string, WriteEntry>();
  constructor(
    private readonly store: StoreAdapter,
    private readonly snapshot: ReadonlyMap<string, VersionedValue>
  ) {}
  async get(key: string): Promise<JsonValue | undefined> {
    if (this.writes.has(key)) {
      const w = this.writes.get(key)!;
      return w.deleted ? undefined : structuredClone(w.value!);
    }
    const v = this.snapshot.get(key);
    if (!this.reads.has(key)) this.reads.set(key, v?.version ?? null);
    return v && !v.deleted ? structuredClone(v.value) : undefined;
  }
  async set(key: string, value: JsonValue): Promise<void> {
    if (!this.reads.has(key))
      this.reads.set(key, this.snapshot.get(key)?.version ?? null);
    this.writes.set(key, { value: structuredClone(value), deleted: false });
  }
  async delete(key: string): Promise<void> {
    if (!this.reads.has(key))
      this.reads.set(key, this.snapshot.get(key)?.version ?? null);
    this.writes.set(key, { deleted: true });
  }
  commitRequest(
    transactionId: string,
    outbox: readonly OutboxRecord[] = [],
    dismissCompensations: readonly string[] = []
  ) {
    return {
      transactionId,
      expectedVersions: new Map(this.reads),
      writes: new Map(this.writes),
      outbox,
      dismissCompensations,
    };
  }
  get writeCount(): number {
    return this.writes.size;
  }
}
