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
import { isClusterConfiguration, isLogEntry, isNodeList, isStateMachineSnapshot,
  type ClusterConfiguration, type LogEntry, type NodeAddress, type StateMachineSnapshot } from "@raft/shared";
import { validConfigurationHistory } from "./configuration.js";

export type RaftPersistentState = {
  currentTerm: number;
  votedFor: string | null;
  log: LogEntry[];
  commitIndex: number;
  initialNodes?: NodeAddress[];
  learner?: boolean;
  admissionIndex?: number;
  admissionTerm?: number;
  snapshotIndex?: number;
  snapshotTerm?: number;
  snapshot?: StateMachineSnapshot;
  snapshotConfiguration?: ClusterConfiguration;
};

const initialState = (): RaftPersistentState => ({
  currentTerm: 0,
  votedFor: null,
  log: [],
  commitIndex: 0,
});

function isState(value: unknown): value is RaftPersistentState {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const state = value as Record<string, unknown>;
  if (!(Number.isSafeInteger(state.currentTerm) && Number(state.currentTerm) >= 0 &&
    (state.votedFor === null || typeof state.votedFor === "string") &&
    Array.isArray(state.log) && state.log.every(isLogEntry) &&
    Number.isSafeInteger(state.commitIndex) && Number(state.commitIndex) >= 0 &&
    (state.initialNodes === undefined || isNodeList(state.initialNodes)) &&
    (state.learner === undefined || typeof state.learner === "boolean") &&
    (state.admissionIndex === undefined || (Number.isSafeInteger(state.admissionIndex) && Number(state.admissionIndex) > 0)) &&
    (state.admissionTerm === undefined || (state.admissionIndex !== undefined && Number.isSafeInteger(state.admissionTerm) &&
      Number(state.admissionTerm) >= 0 && Number(state.admissionTerm) <= Number(state.currentTerm))))) return false;
  const currentTerm = Number(state.currentTerm);
  const log = state.log as LogEntry[];
  const boundary = Number(state.snapshotIndex ?? 0);
  const boundaryTerm = Number(state.snapshotTerm ?? 0);
  if (boundary > 0 && (!Number.isSafeInteger(boundary) || !Number.isSafeInteger(boundaryTerm) ||
    boundaryTerm < 0 || boundaryTerm > currentTerm || !isStateMachineSnapshot(state.snapshot) ||
    !isClusterConfiguration(state.snapshotConfiguration) || !isNodeList(state.initialNodes))) return false;
  if (boundary === 0 && (state.snapshot !== undefined || state.snapshotConfiguration !== undefined ||
    boundaryTerm !== 0)) return false;
  return boundary <= Number(state.commitIndex) && Number(state.commitIndex) <= boundary + log.length &&
    (!log.some((entry) => entry.type === "config") ||
      (isNodeList(state.initialNodes) && validConfigurationHistory(state.initialNodes, log, Number(state.commitIndex),
        state.snapshotConfiguration as ClusterConfiguration | undefined))) &&
    log.every((entry, index) =>
    entry.index === boundary + index + 1 && entry.term <= currentTerm &&
    (index === 0 ? boundaryTerm <= entry.term : log[index - 1].term <= entry.term));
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
