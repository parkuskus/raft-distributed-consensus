import { isStateMachineSnapshot, type ClientResponse, type LogEntry, type StateMachineSnapshot } from "@raft/shared";
import { KVStore } from "./kv-store.js";

export const commandArity: Record<string, number> = { get: 1, strln: 1, del: 1, set: 2, append: 2 };

// Applies committed log entries to the KVStore exactly once per (clientId, seq).
export class StateMachine {
  readonly store = new KVStore();
  private readonly sessions = new Map<string, { seq: number; payload: string; response: ClientResponse<unknown> }>();

  exportSnapshot(): StateMachineSnapshot {
    return structuredClone({ values: this.store.exportSnapshot(), sessions: [...this.sessions] });
  }

  restoreSnapshot(snapshot: StateMachineSnapshot): void {
    if (!isStateMachineSnapshot(snapshot)) throw new Error("Invalid state machine snapshot");
    this.store.restoreSnapshot(structuredClone(snapshot.values));
    this.sessions.clear();
    for (const [id, session] of structuredClone(snapshot.sessions)) this.sessions.set(id, session);
  }

  apply(entry: LogEntry): ClientResponse<unknown> | undefined {
    if (entry.type !== "command" && entry.type !== "transaction") return undefined;
    if (entry.type === "command" && entry.command === undefined) return undefined;
    // An immutable, unambiguous representation of the command and all string arguments.
    const payload = JSON.stringify(entry.type === "transaction"
      ? ["transaction", entry.operations] : ["command", entry.command, entry.args ?? []]);
    const session = entry.clientId === undefined ? undefined : this.sessions.get(entry.clientId);
    if (session && entry.seq !== undefined) {
      if (entry.seq === session.seq) return payload === session.payload
        ? session.response
        : { ok: false, error: "REQUEST_CONFLICT" };
      if (entry.seq < session.seq) return { ok: false, error: "STALE_REQUEST" };
    }
    const response = entry.type === "transaction"
      ? { ok: true as const, result: entry.operations!.map(({ command, args }) => {
        const outcome = this.run(command, args);
        if (!outcome.ok) throw new Error("Invalid committed transaction");
        return outcome.result;
      }) }
      : this.run(entry.command!, entry.args ?? []);
    if (entry.clientId !== undefined && entry.seq !== undefined) {
      this.sessions.set(entry.clientId, { seq: entry.seq, payload, response });
    }
    return response;
  }

  private run(command: string, [key = "", value = ""]: string[]): ClientResponse<unknown> {
    switch (command) {
      case "get": return { ok: true, result: this.store.get(key) };
      case "strln": return { ok: true, result: this.store.strln(key) };
      case "del": return { ok: true, result: this.store.del(key) };
      case "set": return { ok: true, result: this.store.set(key, value) };
      case "append": return { ok: true, result: this.store.append(key, value) };
      default: return { ok: false, error: "UNKNOWN_COMMAND" };
    }
  }
}
