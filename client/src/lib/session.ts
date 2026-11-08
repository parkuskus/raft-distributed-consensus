import type { CommandName } from "./command";

export type PendingRequest = { seq: number; command: CommandName; args: string[] };
export type SessionSnapshot = { clientId: string; nextSeq: number; pending: PendingRequest | null };
type KeyValueStorage = Pick<Storage, "getItem" | "setItem">;

const STORAGE_KEY = "raft-client-session";

function isSnapshot(value: unknown): value is SessionSnapshot {
  if (typeof value !== "object" || value === null) return false;
  const snapshot = value as Record<string, unknown>;
  const pending = snapshot.pending as Record<string, unknown> | null;
  return typeof snapshot.clientId === "string" && snapshot.clientId.length > 0 &&
    Number.isSafeInteger(snapshot.nextSeq) && Number(snapshot.nextSeq) >= 1 &&
    (pending === null || (typeof pending === "object" && Number.isSafeInteger(pending.seq) &&
      typeof pending.command === "string" && Array.isArray(pending.args)));
}

// One in-flight request per clientId; seq only advances after a definitive answer.
export class ClientSession {
  private snapshot: SessionSnapshot;

  constructor(private readonly storage: KeyValueStorage | null, createId: () => string = () => crypto.randomUUID()) {
    let stored: unknown = null;
    try {
      stored = JSON.parse(storage?.getItem(STORAGE_KEY) ?? "null");
    } catch {
      stored = null;
    }
    this.snapshot = isSnapshot(stored) ? stored : { clientId: createId(), nextSeq: 1, pending: null };
    this.save();
  }

  get state(): SessionSnapshot {
    return this.snapshot;
  }

  begin(command: CommandName, args: string[]): PendingRequest {
    if (this.snapshot.pending) throw new Error(`request #${this.snapshot.pending.seq} is still unresolved`);
    const pending = { seq: this.snapshot.nextSeq, command, args: [...args] };
    this.snapshot = { ...this.snapshot, pending };
    this.save();
    return pending;
  }

  complete(seq: number): void {
    if (this.snapshot.pending?.seq !== seq) return;
    this.snapshot = { ...this.snapshot, nextSeq: seq + 1, pending: null };
    this.save();
  }

  // Gives up on an unknown outcome; the old seq is never reused for a different payload.
  discard(): void {
    if (!this.snapshot.pending) return;
    this.complete(this.snapshot.pending.seq);
  }

  private save(): void {
    try {
      this.storage?.setItem(STORAGE_KEY, JSON.stringify(this.snapshot));
    } catch {
      // Storage may be unavailable (private mode); the session then lives in memory only.
    }
  }
}
