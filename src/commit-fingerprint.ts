import { createHash } from "node:crypto";
import type { CommitRequest } from "./types.js";

/** Canonical request fingerprint shared by every StoreAdapter implementation. */
export function fingerprintRequest(request: CommitRequest): string {
  const compare = (a: string, b: string): number =>
    a < b ? -1 : a > b ? 1 : 0;
  const expected = [...request.expectedVersions].sort(([a], [b]) =>
    compare(a, b)
  );
  const writes = [...request.writes].sort(([a], [b]) => compare(a, b));
  const outbox = [...(request.outbox ?? [])].sort((a, b) =>
    compare(a.id, b.id)
  );
  const dismiss = [...(request.dismissCompensations ?? [])].sort();
  const canonical = {
    transactionId: request.transactionId,
    expected,
    writes,
    outbox,
    dismiss,
  };
  return createHash("sha256").update(canonicalJson(canonical)).digest("hex");
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") {
    const encoded = JSON.stringify(value);
    if (encoded === undefined)
      throw new TypeError("Commit request is not JSON serializable");
    return encoded;
  }
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  const object = value as Record<string, unknown>;
  return `{${Object.keys(object)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${canonicalJson(object[key])}`)
    .join(",")}}`;
}
