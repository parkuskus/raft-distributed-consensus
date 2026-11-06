import {
  closeSync,
  fsyncSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { basename, dirname, join } from "node:path";
import { randomUUID } from "node:crypto";
import type { LogEntry } from "@raft/shared";

export type RaftPersistentState = {
  currentTerm: number;
  votedFor: string | null;
  log: LogEntry[];
  commitIndex: number;
};

const initialState = (): RaftPersistentState => ({
  currentTerm: 0,
  votedFor: null,
  log: [],
  commitIndex: 0,
});

function isLogEntry(value: unknown): value is LogEntry {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const entry = value as Record<string, unknown>;
  return Number.isSafeInteger(entry.index) && Number(entry.index) >= 0 &&
    Number.isSafeInteger(entry.term) && Number(entry.term) >= 0 &&
    ["command", "config", "noop"].includes(String(entry.type)) &&
    (entry.command === undefined || typeof entry.command === "string") &&
    (entry.args === undefined || (Array.isArray(entry.args) && entry.args.every((arg) => typeof arg === "string"))) &&
    (entry.clientId === undefined || typeof entry.clientId === "string") &&
    (entry.seq === undefined || (Number.isSafeInteger(entry.seq) && Number(entry.seq) >= 0));
}

function isState(value: unknown): value is RaftPersistentState {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const state = value as Record<string, unknown>;
  if (!(Number.isSafeInteger(state.currentTerm) && Number(state.currentTerm) >= 0 &&
    (state.votedFor === null || typeof state.votedFor === "string") &&
    Array.isArray(state.log) && state.log.every(isLogEntry) &&
    Number.isSafeInteger(state.commitIndex) && Number(state.commitIndex) >= 0)) return false;
  const currentTerm = Number(state.currentTerm);
  const log = state.log as LogEntry[];
  // shortcut: assumes no log compaction; make bounds snapshot-aware when compaction is added.
  return Number(state.commitIndex) <= log.length && log.every((entry, index) =>
    entry.index === index + 1 && entry.term <= currentTerm &&
    (index === 0 || log[index - 1].term <= entry.term));
}

export function loadState(path: string): RaftPersistentState {
  let contents: string;
  try {
    contents = readFileSync(path, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return initialState();
    throw error;
  }

  const state: unknown = JSON.parse(contents);
  if (!isState(state)) throw new Error(`Invalid Raft state in ${path}`);
  return state;
}

export function saveState(path: string, state: RaftPersistentState): void {
  if (!isState(state)) throw new Error("Invalid Raft state");
  mkdirSync(dirname(path), { recursive: true });
  const temporaryPath = join(dirname(path), `.${basename(path)}.${randomUUID()}.tmp`);
  let descriptor: number | undefined;
  try {
    descriptor = openSync(temporaryPath, "wx", 0o600);
    writeFileSync(descriptor, JSON.stringify(state));
    fsyncSync(descriptor);
    closeSync(descriptor);
    descriptor = undefined;
    renameSync(temporaryPath, path);
  } catch (error) {
    if (descriptor !== undefined) {
      try { closeSync(descriptor); } catch { /* Preserve the write/flush error. */ }
    }
    try { unlinkSync(temporaryPath); } catch { /* The rename may have moved it already. */ }
    throw error;
  }
}
