export type NodeAddress = { id: string; host: string; port: number };
export type NodeRole = "LEADER" | "FOLLOWER" | "CANDIDATE" | "LEARNER";
export type ClusterConfiguration =
  | { phase: "final"; voters: NodeAddress[] }
  | { phase: "joint"; oldVoters: NodeAddress[]; newVoters: NodeAddress[] };

export type LogEntry = {
  index: number;
  term: number;
  type: "command" | "transaction" | "config" | "noop";
  command?: string;
  args?: string[];
  operations?: TransactionCommand[];
  clientId?: string;
  seq?: number;
  config?: ClusterConfiguration;
};

export type AppendEntriesRequest = {
  term: number;
  leaderId: string;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: LogEntry[];
  leaderCommit: number;
};
export type AppendEntriesResponse = {
  term: number;
  success: boolean;
  matchIndex: number;
};

export type RequestVoteRequest = {
  term: number;
  candidateId: string;
  lastLogIndex: number;
  lastLogTerm: number;
};
export type RequestVoteResponse = { term: number; voteGranted: boolean };

export type TransactionCommand =
  | { command: "set" | "append"; args: [string, string] }
  | { command: "del"; args: [string] };
export type ExecuteRequest = {
  command: "ping" | "get" | "set" | "strln" | "del" | "append";
  args: string[];
  clientId: string;
  seq: number;
} | {
  command: "transaction";
  operations: TransactionCommand[];
  clientId: string;
  seq: number;
};
export type InstallSnapshotRequest = {
  term: number;
  leaderId: string;
  snapshotIndex: number;
  snapshotTerm: number;
  snapshot: StateMachineSnapshot;
  snapshotConfiguration: ClusterConfiguration;
  initialNodes: NodeAddress[];
};
export type InstallSnapshotResponse = { term: number; accepted: boolean };
export type ClientResponse<T> =
  | { ok: true; result: T }
  | { ok: false; error: string; leader?: NodeAddress | null };
export type StateMachineSnapshot = {
  values: [string, string][];
  sessions: [string, { seq: number; payload: string; response: ClientResponse<unknown> }][];
};
export type ExecuteResponse = ClientResponse<unknown>;
export type RequestLogResponse = ClientResponse<{
  log: LogEntry[];
  commitIndex: number;
  snapshotIndex?: number;
  snapshotTerm?: number;
}>;

export type NodeStatusResponse = {
  address: NodeAddress;
  role: NodeRole;
  term: number;
  leader: NodeAddress | null;
  commitIndex: number;
  lastApplied: number;
  lastLogIndex: number;
  snapshotIndex: number;
  snapshotTerm: number;
  configuration: ClusterConfiguration;
  heartbeat: { direction: "sent" | "received"; at: number } | null;
};

export type ClusterChangeRequest = { address: NodeAddress; learner?: boolean; admissionIndex?: number };
export type ClusterChangeResponse = ClientResponse<{
  phase?: "learner" | "joint" | "final";
}>;
export type AdmitLearnerRequest = {
  term: number;
  address: NodeAddress;
  leader: NodeAddress;
  initialNodes: NodeAddress[];
  admissionIndex: number;
};
export type AdmitLearnerResponse = { term: number; accepted: boolean; error?: string };

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);
const isNonNegativeInteger = (value: unknown) => Number.isSafeInteger(value) && Number(value) >= 0;

export function isTransactionOperations(value: unknown): value is TransactionCommand[] {
  return Array.isArray(value) && value.length > 0 && value.every((operation) =>
    isRecord(operation) && Array.isArray(operation.args) &&
    (operation.command === "del" ? operation.args.length === 1 :
      (operation.command === "set" || operation.command === "append") && operation.args.length === 2) &&
    operation.args.every((arg) => typeof arg === "string"));
}

export function isExecuteRequest(value: unknown): value is ExecuteRequest {
  if (!isRecord(value) || typeof value.clientId !== "string" || !value.clientId ||
      !isNonNegativeInteger(value.seq)) return false;
  if (value.command === "transaction") return isTransactionOperations(value.operations);
  return ["ping", "get", "set", "strln", "strlen", "del", "append"].includes(String(value.command)) &&
    Array.isArray(value.args) && value.args.every((arg) => typeof arg === "string");
}

export function isStateMachineSnapshot(value: unknown): value is StateMachineSnapshot {
  return isRecord(value) && Array.isArray(value.values) && value.values.every((pair) =>
    Array.isArray(pair) && pair.length === 2 && pair.every((part) => typeof part === "string")) &&
    new Set(value.values.map((pair: [string, string]) => pair[0])).size === value.values.length &&
    Array.isArray(value.sessions) && value.sessions.every((pair) =>
      Array.isArray(pair) && pair.length === 2 && typeof pair[0] === "string" && pair[0].length > 0 &&
      isRecord(pair[1]) && isNonNegativeInteger(pair[1].seq) && typeof pair[1].payload === "string" &&
      isExecuteResponse(pair[1].response)) &&
    new Set(value.sessions.map((pair: [string, unknown]) => pair[0])).size === value.sessions.length;
}
export function isInstallSnapshotRequest(value: unknown): value is InstallSnapshotRequest {
  return isRecord(value) && isNonNegativeInteger(value.term) && typeof value.leaderId === "string" &&
    value.leaderId.length > 0 && isNonNegativeInteger(value.snapshotIndex) && Number(value.snapshotIndex) > 0 &&
    isNonNegativeInteger(value.snapshotTerm) && Number(value.snapshotTerm) <= Number(value.term) &&
    isStateMachineSnapshot(value.snapshot) && isClusterConfiguration(value.snapshotConfiguration) &&
    isNodeList(value.initialNodes);
}
export function isInstallSnapshotResponse(value: unknown): value is InstallSnapshotResponse {
  return isRecord(value) && isNonNegativeInteger(value.term) && typeof value.accepted === "boolean";
}

export function isNodeAddress(value: unknown): value is NodeAddress {
  return isRecord(value) && typeof value.id === "string" && value.id.length > 0 &&
    typeof value.host === "string" && value.host.length > 0 &&
    Number.isInteger(value.port) && Number(value.port) >= 1 && Number(value.port) <= 65535;
}

export function isNodeList(value: unknown): value is NodeAddress[] {
  return Array.isArray(value) && value.length > 0 && value.every(isNodeAddress) &&
    new Set(value.map((node) => node.id)).size === value.length &&
    new Set(value.map((node) => JSON.stringify([node.host.toLowerCase(), node.port]))).size === value.length;
}

export function isClusterConfiguration(value: unknown): value is ClusterConfiguration {
  if (!isRecord(value)) return false;
  if (value.phase === "final") return isNodeList(value.voters);
  if (value.phase !== "joint" || !isNodeList(value.oldVoters) || !isNodeList(value.newVoters)) return false;
  const addresses = new Map<string, NodeAddress>();
  for (const node of [...value.oldVoters, ...value.newVoters]) {
    const previous = addresses.get(node.id);
    if (previous && (previous.host.toLowerCase() !== node.host.toLowerCase() || previous.port !== node.port)) return false;
    addresses.set(node.id, node);
  }
  return isNodeList([...addresses.values()]);
}

export function isNodeStatusResponse(value: unknown): value is NodeStatusResponse {
  if (!isRecord(value) || !isNodeAddress(value.address) ||
      !["LEADER", "FOLLOWER", "CANDIDATE", "LEARNER"].includes(String(value.role)) ||
      !isNonNegativeInteger(value.term) ||
      !(value.leader === null || isNodeAddress(value.leader)) ||
      !isNonNegativeInteger(value.commitIndex) || !isNonNegativeInteger(value.lastApplied) ||
      !isNonNegativeInteger(value.lastLogIndex) || !isNonNegativeInteger(value.snapshotIndex) ||
      !isNonNegativeInteger(value.snapshotTerm) || !isClusterConfiguration(value.configuration)) return false;
  if (value.heartbeat === null) return true;
  return isRecord(value.heartbeat) && ["sent", "received"].includes(String(value.heartbeat.direction)) &&
    isNonNegativeInteger(value.heartbeat.at);
}

export function isAdmitLearnerRequest(value: unknown): value is AdmitLearnerRequest {
  return isRecord(value) && isNonNegativeInteger(value.term) && isNodeAddress(value.address) && isNodeAddress(value.leader) &&
    isNodeList(value.initialNodes) && isNonNegativeInteger(value.admissionIndex) && Number(value.admissionIndex) > 0;
}

export function isAdmitLearnerResponse(value: unknown): value is AdmitLearnerResponse {
  return isRecord(value) && isNonNegativeInteger(value.term) && typeof value.accepted === "boolean" &&
    (value.error === undefined || typeof value.error === "string");
}

export function isLogEntry(value: unknown): value is LogEntry {
  if (!isRecord(value) || !isNonNegativeInteger(value.index) || !isNonNegativeInteger(value.term) ||
      !["command", "transaction", "config", "noop"].includes(String(value.type))) return false;
  return (value.type !== "config" || isClusterConfiguration(value.config)) &&
    (value.type !== "transaction" || (isTransactionOperations(value.operations) &&
      typeof value.clientId === "string" && isNonNegativeInteger(value.seq))) &&
    (value.command === undefined || typeof value.command === "string") &&
    (value.args === undefined || (Array.isArray(value.args) && value.args.every((arg) => typeof arg === "string"))) &&
    (value.clientId === undefined || typeof value.clientId === "string") &&
    (value.seq === undefined || isNonNegativeInteger(value.seq));
}

export function isAppendEntriesResponse(value: unknown): value is AppendEntriesResponse {
  return isRecord(value) && isNonNegativeInteger(value.term) &&
    typeof value.success === "boolean" && isNonNegativeInteger(value.matchIndex);
}

export function isRequestVoteResponse(value: unknown): value is RequestVoteResponse {
  return isRecord(value) && isNonNegativeInteger(value.term) && typeof value.voteGranted === "boolean";
}

export function isClientResponse<T>(
  value: unknown,
  isResult: (result: unknown) => result is T,
): value is ClientResponse<T> {
  if (!isRecord(value) || typeof value.ok !== "boolean") return false;
  if (value.ok) return "result" in value && isResult(value.result);
  return typeof value.error === "string" &&
    (value.leader === undefined || value.leader === null || isNodeAddress(value.leader));
}

export function isExecuteResponse(value: unknown): value is ExecuteResponse {
  return isClientResponse(value, (_result): _result is unknown => true);
}

export function isRequestLogResponse(value: unknown): value is RequestLogResponse {
  return isClientResponse(value, (result): result is { log: LogEntry[]; commitIndex: number;
    snapshotIndex?: number; snapshotTerm?: number } =>
    isRecord(result) && Array.isArray(result.log) && result.log.every(isLogEntry) &&
    isNonNegativeInteger(result.commitIndex) &&
    (result.snapshotIndex === undefined && result.snapshotTerm === undefined ||
      isNonNegativeInteger(result.snapshotIndex) && isNonNegativeInteger(result.snapshotTerm) &&
      Number(result.snapshotIndex) <= Number(result.commitIndex) &&
      (result.log as LogEntry[]).every((entry, offset) =>
        entry.index === Number(result.snapshotIndex) + offset + 1 &&
        (offset !== 0 || entry.term >= Number(result.snapshotTerm)))));
}

export function isClusterChangeResponse(value: unknown): value is ClusterChangeResponse {
  return isClientResponse(value, (result): result is { phase?: "learner" | "joint" | "final" } =>
    isRecord(result) && (result.phase === undefined ||
      result.phase === "learner" || result.phase === "joint" || result.phase === "final"));
}
