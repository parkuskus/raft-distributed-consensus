import type {
  AppendEntriesRequest,
  AppendEntriesResponse,
  AdmitLearnerRequest,
  AdmitLearnerResponse,
  ClusterChangeRequest,
  ClusterChangeResponse,
  ClusterConfiguration,
  ClientResponse,
  ExecuteRequest,
  InstallSnapshotRequest,
  InstallSnapshotResponse,
  LogEntry,
  NodeAddress,
  NodeRole,
  NodeStatusResponse,
  RequestLogResponse,
  RequestVoteRequest,
  RequestVoteResponse,
} from "@raft/shared";
import { isAdmitLearnerResponse, isAppendEntriesResponse, isExecuteRequest, isInstallSnapshotResponse,
  isNodeAddress, isNodeList, isRequestVoteResponse } from "@raft/shared";
import { existsSync } from "node:fs";
import { rpc } from "../http/rpc-client.js";
import { decideVote, lastLogPosition, quorumSize, randomElectionTimeout } from "./election.js";
import { addressKey, configurationFromLog, configurationHasQuorum, configurationKey, configurationNodes,
  nodeListKey, sameAddress, validConfigurationHistory } from "./configuration.js";
import { logAction } from "./logger.js";
import { checkPrevLog, entriesAreWellFormed, mergeEntries, nextCommitIndex } from "./replication.js";
import { loadState, saveState, type RaftPersistentState } from "./state-store.js";
import { commandArity, StateMachine } from "../app/state-machine.js";

const roleChange = (from: NodeRole, to: NodeRole = "FOLLOWER") => from === to ? "" : `; ${from} -> ${to}`;
const describe = (entry: LogEntry) => entry.type === "transaction"
  ? `transaction(${JSON.stringify(entry.operations)})`
  : entry.type === "command"
  ? `${entry.command}(${(entry.args ?? []).map((arg) => JSON.stringify(arg)).join(", ")})`
  : entry.type;
const range = (from: number, to: number) => from === to ? `#${from}` : `#${from}..#${to}`;
const maxEntriesPerRpc = 64;
const snapshotInterval = 256;

type SendOutcome = "success" | "mismatch" | "failed";
type ApplyWaiter = (response: ClientResponse<unknown>) => void;

type RaftNodeOptions = {
  address: NodeAddress;
  nodes: NodeAddress[];
  statePath: string;
  heartbeatIntervalMs?: number;
  rpcTimeoutMs?: number;
  electionTimeoutMinMs?: number;
  electionTimeoutMaxMs?: number;
  random?: () => number;
  learner?: boolean;
  membershipTimeoutMs?: number;
};

export class RaftNode {
  readonly address: NodeAddress;
  private initialNodes: NodeAddress[];
  private appliedConfiguration: ClusterConfiguration;
  private readonly learners = new Map<string, NodeAddress>();
  private readonly retiring = new Map<string, { address: NodeAddress; index: number }>();
  private membershipTail: Promise<void> = Promise.resolve();
  private readonly membershipRequests = new Map<string, Promise<ClusterChangeResponse>>();
  private recoveryQueued = false;
  readonly membershipTimeoutMs: number;
  readonly heartbeatIntervalMs: number;
  readonly rpcTimeoutMs: number;
  readonly electionTimeoutMinMs: number;
  readonly electionTimeoutMaxMs: number;
  private readonly statePath: string;
  private readonly random: () => number;
  private state: RaftPersistentState;
  private currentRole: NodeRole = "FOLLOWER";
  private running = false;
  private stopped = false;
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private electionTimer: NodeJS.Timeout | undefined;
  private leaderId: string | null = null;
  private readonly stateMachine = new StateMachine();
  private lastApplied = 0;
  private readonly nextIndex = new Map<string, number>();
  private readonly matchIndex = new Map<string, number>();
  private readonly replicating = new Set<string>();
  private readonly waiters = new Map<number, Set<ApplyWaiter>>();
  leaderAddress: NodeAddress | null = null;
  lastHeartbeatAt: number | null = null;
  private lastHeartbeatSentAt: number | null = null;

  constructor(options: RaftNodeOptions) {
    if (!isNodeList(options.nodes) || (!options.learner && !options.nodes.some((node) => node.id === options.address.id))) {
      throw new Error("Local node must be included in the configured cluster");
    }
    this.address = { ...options.address };
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 500;
    this.rpcTimeoutMs = options.rpcTimeoutMs ?? 1000;
    this.electionTimeoutMinMs = options.electionTimeoutMinMs ?? 2000;
    this.electionTimeoutMaxMs = options.electionTimeoutMaxMs ?? 4000;
    if (this.electionTimeoutMinMs > this.electionTimeoutMaxMs) {
      throw new Error("Election timeout minimum must not exceed its maximum");
    }
    this.random = options.random ?? Math.random;
    this.statePath = options.statePath;
    const hasState = existsSync(options.statePath);
    this.state = loadState(options.statePath);
    this.initialNodes = structuredClone(this.state.initialNodes ?? options.nodes);
    this.appliedConfiguration = structuredClone(this.state.snapshotConfiguration ?? { phase: "final", voters: this.initialNodes });
    if (this.state.snapshot) this.stateMachine.restoreSnapshot(this.state.snapshot);
    this.lastApplied = this.state.snapshotIndex ?? 0;
    this.membershipTimeoutMs = options.membershipTimeoutMs ?? Math.max(10_000, this.electionTimeoutMaxMs * 4);
    if (!hasState && options.learner) this.persist({ ...this.state, learner: true, initialNodes: this.initialNodes });
    const identity = configurationNodes(this.configuration).find((node) => node.id === this.address.id);
    if (!this.state.learner && identity && !sameAddress(identity, this.address)) throw new Error("Node identity does not match its configured address");
    this.currentRole = this.canVote ? "FOLLOWER" : "LEARNER";
  }

  get role(): NodeRole {
    return this.currentRole;
  }

  get currentTerm(): number {
    return this.state.currentTerm;
  }

  get votedFor(): string | null {
    return this.state.votedFor;
  }

  get commitIndex(): number {
    return this.state.commitIndex;
  }

  get log(): readonly LogEntry[] {
    return this.state.log;
  }

  get snapshotIndex(): number { return this.state.snapshotIndex ?? 0; }
  private get snapshotTerm(): number { return this.state.snapshotTerm ?? 0; }
  private get lastIndex(): number { return this.snapshotIndex + this.state.log.length; }
  private entryAt(index: number): LogEntry | undefined { return this.state.log[index - this.snapshotIndex - 1]; }
  private termAt(index: number): number {
    return index === this.snapshotIndex ? this.snapshotTerm : this.entryAt(index)?.term ?? 0;
  }

  get store() {
    return this.stateMachine.store;
  }

  get configuration(): ClusterConfiguration {
    return structuredClone(configurationFromLog(this.initialNodes, this.state.log, this.state.commitIndex,
      this.state.snapshotConfiguration));
  }

  get nodes(): NodeAddress[] {
    const nodes = new Map([...this.retiring.values()].map(({ address }) => [address.id, address]));
    for (const node of [...this.learners.values(), ...configurationNodes(this.configuration)]) nodes.set(node.id, node);
    if (!nodes.has(this.address.id)) nodes.set(this.address.id, this.address);
    return [...nodes.values()];
  }

  get voterIds(): string[] {
    return configurationNodes(this.configuration).map((node) => node.id);
  }

  get joinRequest(): ClusterChangeRequest {
    return { address: this.address, learner: Boolean(this.state.learner), admissionIndex: this.state.admissionIndex };
  }

  status(): NodeStatusResponse {
    const isLeader = this.currentRole === "LEADER";
    const heartbeatAt = isLeader ? this.lastHeartbeatSentAt : this.lastHeartbeatAt;
    return {
      address: { ...this.address },
      role: this.currentRole,
      term: this.currentTerm,
      leader: this.leaderAddress ? { ...this.leaderAddress } : null,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      lastLogIndex: this.lastIndex,
      snapshotIndex: this.snapshotIndex,
      snapshotTerm: this.snapshotTerm,
      configuration: this.configuration,
      heartbeat: heartbeatAt === null ? null : {
        direction: isLeader ? "sent" : "received",
        at: heartbeatAt,
      },
    };
  }

  private get canVote(): boolean { return !this.state.learner && this.isVoter(this.address.id); }

  private sameLeadership(term: number, configuration?: ClusterConfiguration): boolean {
    return !this.stopped && this.currentRole === "LEADER" && this.currentTerm === term &&
      (!configuration || configurationKey(configuration) === configurationKey(this.configuration));
  }

  private quorumDescription(configuration = this.configuration): string {
    const describe = (nodes: NodeAddress[]) => `${quorumSize(nodes.length)}/${nodes.length}`;
    return configuration.phase === "final" ? describe(configuration.voters)
      : `${describe(configuration.oldVoters)} old AND ${describe(configuration.newVoters)} new`;
  }

  private voterHasConfiguration(id: string, configuration: ClusterConfiguration, matchedIndex: number): boolean {
    if (configuration.phase === "final" || configuration.oldVoters.some((node) => node.id === id)) return true;
    const joint = [...this.state.log].reverse().find((entry) => entry.config && configurationKey(entry.config) === configurationKey(configuration));
    return (joint !== undefined && matchedIndex >= joint.index) ||
      (this.state.snapshotConfiguration?.phase === "joint" &&
        configurationKey(this.state.snapshotConfiguration) === configurationKey(configuration) &&
        matchedIndex >= this.snapshotIndex);
  }

  private isAdmittingJoint(entry: LogEntry): boolean {
    return this.state.admissionIndex !== undefined && entry.index >= this.state.admissionIndex &&
      (this.state.admissionTerm === undefined || entry.term === this.state.admissionTerm) &&
      entry.type === "config" && entry.config?.phase === "joint" &&
      entry.config.newVoters.some((node) => sameAddress(node, this.address));
  }

  private isVoter(id: string): boolean {
    return this.voterIds.includes(id);
  }

  private get peers(): NodeAddress[] {
    return this.nodes.filter((node) => node.id !== this.address.id);
  }

  async start(): Promise<void> {
    this.stopped = false;
    this.running = true;
    logAction(this.address, this.currentRole,
      `started at term ${this.currentTerm} with ${this.state.log.length} log entries (commitIndex ${this.state.commitIndex})`);
    // The KVStore is in-memory, so rebuild it from the persisted committed prefix.
    this.applyCommitted();
    this.resetElectionTimer();
  }

  stop(): void {
    this.stopped = true;
    this.running = false;
    this.stopHeartbeat();
    this.clearElectionTimer();
    for (const group of [...this.waiters.values()]) {
      for (const settle of [...group]) settle({ ok: false, error: "NOT_LEADER", leader: null });
    }
  }

  stopHeartbeat(): void {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = undefined;
  }

  private clearElectionTimer(): void {
    if (this.electionTimer) clearTimeout(this.electionTimer);
    this.electionTimer = undefined;
  }

  private resetElectionTimer(): void {
    this.clearElectionTimer();
    if (!this.running || this.currentRole === "LEADER" || !this.canVote) return;
    const timeout = randomElectionTimeout(this.electionTimeoutMinMs, this.electionTimeoutMaxMs, this.random);
    this.electionTimer = setTimeout(() => {
      logAction(this.address, this.currentRole, `election timeout after ${timeout} ms without a Leader`);
      this.startElection().catch((error) => {
        logAction(this.address, this.currentRole, `election failed (${String(error)})`);
      });
    }, timeout);
    this.electionTimer.unref();
  }

  private persist(nextState: RaftPersistentState): void {
    if (nextState.snapshot || nextState.log.some((entry) => entry.type === "config")) {
      nextState = { ...nextState, initialNodes: this.initialNodes };
    }
    saveState(this.statePath, nextState);
    this.state = nextState;
  }

  async startElection(): Promise<boolean> {
    if (this.stopped || this.currentRole === "LEADER" || !this.canVote) return false;
    const term = this.currentTerm + 1;
    this.persist({ ...this.state, currentTerm: term, votedFor: this.address.id });
    this.currentRole = "CANDIDATE";
    this.leaderId = null;
    this.leaderAddress = null;
    this.resetElectionTimer();

    const configuration = this.configuration;
    const voters = configurationNodes(configuration).map((node) => node.id);
    const quorum = this.quorumDescription(configuration);
    const granted = new Set([this.address.id]);
    logAction(this.address, this.currentRole, `starting election for term ${term} (voted for self, need ${quorum})`);
    if (configurationHasQuorum(granted, configuration)) {
      this.becomeLeader(granted.size);
      return true;
    }

    const request: RequestVoteRequest = { term, candidateId: this.address.id,
      ...lastLogPosition(this.state.log, this.snapshotIndex, this.snapshotTerm) };
    const stillCandidate = () => this.currentRole === "CANDIDATE" && this.currentTerm === term &&
      configurationKey(this.configuration) === configurationKey(configuration);
    await Promise.all(this.peers.filter((peer) => this.isVoter(peer.id)).map(async (peer) => {
      logAction(this.address, this.currentRole, `requesting vote from ${peer.id} for term ${term}`);
      const result = await rpc(peer, "POST", "/raft/request-vote", request, isRequestVoteResponse, this.rpcTimeoutMs);
      if (this.stopped) return;
      // A higher term is authoritative even after this election has already ended.
      if (result.ok && result.value.term > this.currentTerm) {
        this.observeHigherTerm(result.value.term, `vote response from ${peer.id}`);
        return;
      }
      if (!stillCandidate()) return;
      if (!result.ok) {
        logAction(this.address, this.currentRole, `vote request to ${peer.id} failed (${result.error.kind})`);
        return;
      }
      if (result.value.term !== term) {
        logAction(this.address, this.currentRole,
          `ignored vote response from ${peer.id} for stale term ${result.value.term} (election term ${term})`);
        return;
      }
      if (!result.value.voteGranted) {
        logAction(this.address, this.currentRole, `vote denied by ${peer.id} for term ${term}`);
        return;
      }
      granted.add(peer.id);
      logAction(this.address, this.currentRole, `vote granted by ${peer.id} for term ${term} (${granted.size} ACK; need ${quorum})`);
      if (configurationHasQuorum(granted, configuration)) this.becomeLeader(granted.size);
    }));

    if (stillCandidate()) {
      logAction(this.address, this.currentRole,
        `election for term ${term} has no quorum yet (${granted.size} ACK; need ${quorum}); retrying after timeout`);
    }
    return this.role === "LEADER" && this.currentTerm === term;
  }

  private becomeLeader(votes: number): void {
    this.currentRole = "LEADER";
    this.leaderId = this.address.id;
    this.leaderAddress = this.address;
    this.clearElectionTimer();
    logAction(this.address, this.currentRole,
      `won election for term ${this.currentTerm} with ${votes}/${this.voterIds.length} votes`);
    for (const peer of this.peers) {
      this.nextIndex.set(peer.id, this.lastIndex + 1);
      this.matchIndex.set(peer.id, 0);
    }
    // A current-term noop lets entries from earlier terms commit (Raft §5.4.2).
    const index = this.appendToLog({ type: "noop" });
    logAction(this.address, this.currentRole, `appended noop #${index} for term ${this.currentTerm}`);
    this.advanceCommitIndex();
    this.stopHeartbeat();
    this.replicateToPeers();
    this.heartbeatTimer = setInterval(() => this.replicateToPeers(), this.heartbeatIntervalMs);
    this.heartbeatTimer.unref();
    this.queueConfigurationRecovery();
  }

  private becomeFollower(leaderId: string | null): void {
    if (this.currentRole === "LEADER") this.stopHeartbeat();
    this.currentRole = this.canVote ? "FOLLOWER" : "LEARNER";
    this.leaderId = leaderId;
    this.leaderAddress = this.nodes.find((node) => node.id === leaderId) ?? null;
    this.resetElectionTimer();
    // Pending entries may still commit under the next Leader; the client retries the same seq there.
    for (const group of [...this.waiters.values()]) {
      for (const settle of [...group]) settle({ ok: false, error: "NOT_LEADER", leader: this.leaderAddress });
    }
  }

  private observeHigherTerm(term: number, source: string): void {
    const wasRole = this.currentRole;
    this.persist({ ...this.state, currentTerm: term, votedFor: null });
    this.becomeFollower(null);
    logAction(this.address, this.currentRole, `observed term ${term} from ${source}${roleChange(wasRole, this.currentRole)}`);
  }

  handleRequestVote(request: RequestVoteRequest): RequestVoteResponse {
    // Retired/unknown servers cannot disrupt the current cluster by increasing its term.
    if (!this.isVoter(request.candidateId)) return { term: this.currentTerm, voteGranted: false };
    const previousTerm = this.currentTerm;
    const decision = decideVote(this.state, request,
      this.canVote && this.isVoter(request.candidateId));
    // Persist term/vote before replying so a restart can never vote twice in one term.
    if (decision.nextState !== this.state) this.persist(decision.nextState);
    if (this.currentTerm > previousTerm) {
      this.observedTermFromVote(previousTerm, request.candidateId);
    }
    if (decision.response.voteGranted) {
      this.resetElectionTimer();
      logAction(this.address, this.currentRole, `granted vote to ${request.candidateId} for term ${request.term}`);
    } else {
      logAction(this.address, this.currentRole,
        `rejected vote for ${request.candidateId} in term ${request.term} (${decision.reason})`);
    }
    return decision.response;
  }

  private observedTermFromVote(previousTerm: number, candidateId: string): void {
    const wasRole = this.currentRole;
    this.becomeFollower(null);
    logAction(this.address, this.currentRole,
      `term ${previousTerm} -> ${this.currentTerm} from ${candidateId}'s vote request${roleChange(wasRole, this.currentRole)}`);
  }

  handleAppendEntries(request: AppendEntriesRequest): AppendEntriesResponse {
    const fail = (hint = this.lastIndex): AppendEntriesResponse => ({
      term: this.currentTerm,
      success: false,
      matchIndex: hint,
    });
    if (!Number.isSafeInteger(request.term) || request.term < 0 || request.term < this.currentTerm) return fail();

    if (request.term > this.currentTerm) {
      this.persist({ ...this.state, currentTerm: request.term, votedFor: null });
    }

    // A current-term AppendEntries can only come from that term's elected Leader.
    if (this.currentRole === "LEADER" || this.currentRole === "CANDIDATE" || this.leaderId !== request.leaderId) {
      const wasRole = this.currentRole;
      this.becomeFollower(request.leaderId);
      logAction(this.address, this.currentRole,
        `recognized ${request.leaderId} as Leader for term ${this.currentTerm}${roleChange(wasRole, this.currentRole)}`);
    } else {
      this.resetElectionTimer();
    }

    if (this.state.learner && this.state.admissionIndex === undefined) {
      logAction(this.address, this.currentRole, "rejected AppendEntries before learner admission");
      return fail(0);
    }

    if (!Number.isSafeInteger(request.prevLogIndex) || request.prevLogIndex < 0 ||
        !Number.isSafeInteger(request.prevLogTerm) || request.prevLogTerm < 0 ||
        !Number.isSafeInteger(request.leaderCommit) || request.leaderCommit < 0 ||
        !entriesAreWellFormed(request.entries, request.prevLogIndex, request.prevLogTerm, request.term)) return fail();

    const check = checkPrevLog(this.state.log, this.state.commitIndex, request.prevLogIndex, request.prevLogTerm,
      this.snapshotIndex, this.snapshotTerm);
    if (!check.ok) {
      logAction(this.address, this.currentRole,
        `log mismatch at prevLogIndex ${request.prevLogIndex} from ${request.leaderId}; asking to resend after #${check.hint}`);
      return fail(check.hint);
    }

    const log = mergeEntries(this.state.log, request.entries, this.snapshotIndex);
    const lastNewIndex = request.prevLogIndex + request.entries.length;
    const commitIndex = Math.max(this.state.commitIndex, Math.min(request.leaderCommit, lastNewIndex));
    if (!validConfigurationHistory(this.initialNodes, log, commitIndex, this.state.snapshotConfiguration)) return fail();
    // A shorter heartbeat does not confirm the follower's remaining uncommitted suffix.
    const admission = this.state.learner ? log.find((entry) =>
      entry.index <= lastNewIndex && this.isAdmittingJoint(entry)) : undefined;
    if (log !== this.state.log || commitIndex !== this.state.commitIndex || admission) {
      this.persist({ ...this.state, log: [...log], commitIndex, ...(admission ? { learner: false } : {}) });
      if (admission) logAction(this.address, this.currentRole, `joint configuration #${admission.index} received after catch-up; voting enabled`);
    }
    this.lastHeartbeatAt = Date.now();
    logAction(this.address, this.currentRole, request.entries.length === 0
      ? `heartbeat accepted from ${request.leaderId} (term ${this.currentTerm})`
      : `appended ${range(request.entries[0].index, lastNewIndex)} from ${request.leaderId} (term ${this.currentTerm})`);
    this.applyCommitted();
    return { term: this.currentTerm, success: true, matchIndex: lastNewIndex };
  }

  handleInstallSnapshot(request: InstallSnapshotRequest): InstallSnapshotResponse {
    const reject = (): InstallSnapshotResponse => ({ term: this.currentTerm, accepted: false });
    if (request.term < this.currentTerm || nodeListKey(request.initialNodes) !== nodeListKey(this.initialNodes)) return reject();
    if (request.term > this.currentTerm) this.persist({ ...this.state, currentTerm: request.term, votedFor: null });
    this.becomeFollower(request.leaderId);
    this.lastHeartbeatAt = Date.now();
    if (request.snapshotIndex <= this.state.commitIndex) return reject();
    const compatible = this.termAt(request.snapshotIndex) === request.snapshotTerm;
    const log = compatible ? this.state.log.filter((entry) => entry.index > request.snapshotIndex) : [];
    const commitIndex = compatible ? Math.max(this.state.commitIndex, request.snapshotIndex) : request.snapshotIndex;
    const promoted = this.state.learner && this.state.admissionIndex !== undefined &&
      request.snapshotIndex >= this.state.admissionIndex &&
      configurationNodes(request.snapshotConfiguration).some((node) => sameAddress(node, this.address));
    this.persist({ ...this.state, snapshotIndex: request.snapshotIndex, snapshotTerm: request.snapshotTerm,
      snapshot: structuredClone(request.snapshot), snapshotConfiguration: structuredClone(request.snapshotConfiguration),
      log, commitIndex, ...(promoted ? { learner: false } : {}) });
    this.stateMachine.restoreSnapshot(request.snapshot);
    this.appliedConfiguration = structuredClone(request.snapshotConfiguration);
    this.lastApplied = request.snapshotIndex;
    this.applyCommitted();
    logAction(this.address, this.currentRole, `installed snapshot #${request.snapshotIndex} from ${request.leaderId}`);
    return { term: this.currentTerm, accepted: true };
  }

  compactCommitted(): void {
    if (this.lastApplied <= this.snapshotIndex) return;
    const index = this.lastApplied;
    const term = this.termAt(index);
    this.persist({ ...this.state, snapshotIndex: index, snapshotTerm: term,
      snapshot: this.stateMachine.exportSnapshot(), snapshotConfiguration: structuredClone(this.appliedConfiguration),
      log: this.state.log.filter((entry) => entry.index > index), initialNodes: this.initialNodes });
    logAction(this.address, this.currentRole, `compacted committed prefix through #${index}`);
  }

  private redirect<T>(operation: string): ClientResponse<T> {
    logAction(this.address, this.currentRole, this.leaderAddress
      ? `rejected ${operation}; redirecting client to Leader ${this.leaderAddress.id}`
      : `rejected ${operation}; Leader is currently unknown`);
    return { ok: false, error: "NOT_LEADER", leader: this.leaderAddress };
  }

  handleAdmitLearner(request: AdmitLearnerRequest): AdmitLearnerResponse {
    const reject = (error: string): AdmitLearnerResponse => ({ term: this.currentTerm, accepted: false, error });
    if (!sameAddress(request.address, this.address)) return reject("IDENTITY_MISMATCH");
    if (request.term < this.currentTerm) return reject("STALE_TERM");
    if ((this.lastIndex > 0) && nodeListKey(request.initialNodes) !== nodeListKey(this.initialNodes)) {
      return reject("CLUSTER_MISMATCH");
    }
    // Retry/reorder must not roll back an admission or demote an already promoted voter.
    // Older state files lack admissionTerm; their admitting joint entry supplies the term.
    const admissionIndex = this.state.admissionIndex;
    const admissionTerm = this.state.admissionTerm ?? (admissionIndex === undefined ? undefined :
      this.state.log.find((entry) => entry.index >= admissionIndex && entry.config?.phase === "joint" &&
        entry.config.newVoters.some((node) => sameAddress(node, this.address)))?.term);
    if (admissionIndex !== undefined && admissionTerm === request.term && request.admissionIndex <= admissionIndex) {
      logAction(this.address, this.currentRole, `ignored duplicate/older learner admission #${request.admissionIndex} in term ${request.term}`);
      return { term: this.currentTerm, accepted: true };
    }
    this.initialNodes = structuredClone(request.initialNodes);
    this.persist({ ...this.state, currentTerm: request.term,
      votedFor: request.term > this.currentTerm ? null : this.state.votedFor,
      initialNodes: this.initialNodes, learner: true, admissionIndex: request.admissionIndex, admissionTerm: request.term });
    this.becomeFollower(request.leader.id);
    this.leaderAddress = request.leader;
    logAction(this.address, this.currentRole, `admitted as learner; promotion requires the joint configuration at or after #${request.admissionIndex}`);
    return { term: this.currentTerm, accepted: true };
  }

  join(request: ClusterChangeRequest): Promise<ClusterChangeResponse> { return this.changeMembership("add", request); }
  add(request: ClusterChangeRequest): Promise<ClusterChangeResponse> { return this.changeMembership("add", request); }
  remove(request: ClusterChangeRequest): Promise<ClusterChangeResponse> { return this.changeMembership("remove", request); }

  private changeMembership(operation: "add" | "remove", input: ClusterChangeRequest): Promise<ClusterChangeResponse> {
    if (this.currentRole !== "LEADER" || this.stopped) return Promise.resolve(this.redirect(`membership ${operation}`));
    if (!isNodeAddress(input.address)) return Promise.resolve({ ok: false, error: "BAD_REQUEST" });
    const request = structuredClone(input);
    const term = this.currentTerm;
    const key = JSON.stringify([term, operation, request.address.id, addressKey(request.address)]);
    const pending = this.membershipRequests.get(key);
    if (pending) return pending;
    logAction(this.address, this.currentRole, `queued ${operation} member ${request.address.id}`);
    const task = this.membershipTail.then(async (): Promise<ClusterChangeResponse> => {
      if (!this.sameLeadership(term)) return this.redirect(`membership ${operation}`);
      const recovered = await this.completeConfiguration(term);
      if (!recovered.ok) return recovered;
      if (!this.sameLeadership(term)) return this.redirect(`membership ${operation}`);
      const barrier = await this.requestLog();
      if (!barrier.ok) return barrier;
      const configuration = this.configuration;
      if (configuration.phase !== "final") return { ok: false, error: "NO_QUORUM" };
      const existing = configuration.voters.find((node) => node.id === request.address.id);
      if (existing && !sameAddress(existing, request.address)) return { ok: false, error: "ADDRESS_CONFLICT" };
      if (operation === "remove") {
        if (!existing) {
          if (this.learners.delete(request.address.id)) {
            this.nextIndex.delete(request.address.id);
            this.matchIndex.delete(request.address.id);
            logAction(this.address, this.currentRole, `dropped learner ${request.address.id}`);
          }
          return { ok: true, result: { phase: "final" } };
        }
        if (configuration.voters.length === 1) return { ok: false, error: "LAST_VOTER" };
        return this.transition(configuration.voters.filter((node) => node.id !== request.address.id), term);
      }
      if (existing) {
        if (request.learner && request.admissionIndex === undefined) return { ok: false, error: "STATE_REQUIRED" };
        if (existing.id !== this.address.id && !await this.catchUp(existing, term)) {
          return this.sameLeadership(term) ? { ok: false, error: "CATCHUP_TIMEOUT" } : this.redirect("join");
        }
        return { ok: true, result: { phase: "final" } };
      }
      if ([...configuration.voters, ...this.learners.values()].some((node) =>
        node.id !== request.address.id && addressKey(node) === addressKey(request.address))) {
        return { ok: false, error: "ADDRESS_CONFLICT" };
      }
      const admission: AdmitLearnerRequest = {
        term, leader: this.address, address: request.address,
        initialNodes: this.initialNodes, admissionIndex: this.lastIndex + 1,
      };
      const admitted = await rpc(request.address, "POST", "/raft/admit-learner", admission, isAdmitLearnerResponse, this.rpcTimeoutMs);
      if (this.stopped) return this.redirect("add member");
      if (admitted.ok && admitted.value.term > this.currentTerm) this.observeHigherTerm(admitted.value.term, "learner admission");
      if (!this.sameLeadership(term)) return this.redirect("add member");
      if (!admitted.ok) return { ok: false, error: "LEARNER_UNAVAILABLE" };
      if (!admitted.value.accepted) return { ok: false, error: admitted.value.error ?? "ADMISSION_REJECTED" };
      this.learners.set(request.address.id, request.address);
      this.retiring.delete(request.address.id);
      this.nextIndex.set(request.address.id, 1);
      this.matchIndex.set(request.address.id, 0);
      logAction(this.address, this.currentRole, `catching up learner ${request.address.id}; voters remain ${this.voterIds.join(", ")}`);
      // Recheck after every await: writes may advance commitIndex while the learner catches up.
      do {
        if (!await this.catchUp(request.address, term)) {
          return this.sameLeadership(term) ? { ok: false, error: "CATCHUP_TIMEOUT" } : this.redirect("add member");
        }
      } while (this.sameLeadership(term) && (this.matchIndex.get(request.address.id) ?? 0) < this.state.commitIndex);
      if (!this.sameLeadership(term)) return this.redirect("add member");
      return this.transition([...configuration.voters, request.address], term);
    });
    this.membershipRequests.set(key, task);
    this.membershipTail = task.then(() => undefined, () => undefined);
    void task.then(() => this.membershipRequests.delete(key), () => this.membershipRequests.delete(key));
    return task;
  }

  private async catchUp(peer: NodeAddress, term: number): Promise<boolean> {
    const deadline = Date.now() + this.membershipTimeoutMs;
    while (this.sameLeadership(term) && Date.now() < deadline) {
      if ((this.matchIndex.get(peer.id) ?? 0) >= this.state.commitIndex) return true;
      void this.replicate(peer);
      await new Promise((resolve) => setTimeout(resolve, Math.min(25, this.rpcTimeoutMs)));
    }
    return false;
  }

  private async commitConfiguration(config: ClusterConfiguration, term: number, existingIndex?: number): Promise<ClusterChangeResponse> {
    if (!this.sameLeadership(term)) return this.redirect("configuration");
    const index = existingIndex ?? this.appendToLog({ type: "config", config: structuredClone(config) });
    const entryTerm = this.termAt(index);
    logAction(this.address, this.currentRole, `replicating ${config.phase} configuration #${index}; need ${this.quorumDescription()}`);
    const applied = this.waitForApply(index);
    this.advanceCommitIndex();
    this.replicateToPeers();
    await applied;
    const entry = this.entryAt(index);
    if (this.lastApplied >= index && ((entry?.term === entryTerm && entry.config &&
      configurationKey(entry.config) === configurationKey(config)) ||
      (index === this.snapshotIndex && this.state.snapshotConfiguration &&
        configurationKey(this.state.snapshotConfiguration) === configurationKey(config)))) {
      return { ok: true, result: { phase: config.phase } };
    }
    return this.sameLeadership(term) ? { ok: false, error: "NO_QUORUM" } : this.redirect("configuration");
  }

  private async transition(newVoters: NodeAddress[], term: number): Promise<ClusterChangeResponse> {
    const old = this.configuration;
    if (!this.sameLeadership(term)) return this.redirect("membership transition");
    if (old.phase !== "final") return { ok: false, error: "NO_QUORUM" };
    const joint: ClusterConfiguration = { phase: "joint", oldVoters: old.voters, newVoters };
    const result = await this.commitConfiguration(joint, term);
    if (!result.ok) return result;
    return this.completeConfiguration(term);
  }

  private async completeConfiguration(term: number): Promise<ClusterChangeResponse> {
    if (!this.sameLeadership(term)) return this.redirect("configuration recovery");
    const noop = this.state.log.find((entry) => entry.term === term);
    if (!noop && !(this.snapshotTerm === term && this.lastApplied >= this.snapshotIndex)) return { ok: false, error: "NO_QUORUM" };
    const ready = this.waitForApply(noop?.index ?? this.snapshotIndex);
    this.replicateToPeers();
    await ready;
    if (!this.sameLeadership(term)) return this.redirect("configuration recovery");
    if (this.lastApplied < (noop?.index ?? this.snapshotIndex)) return { ok: false, error: "NO_QUORUM" };
    const current = this.configuration;
    if (current.phase === "final") return { ok: true, result: { phase: "final" } };
    const joint = [...this.state.log].reverse().find((entry) => entry.type === "config" && entry.config?.phase === "joint");
    const jointIndex = joint?.index ?? this.snapshotIndex;
    const committed = await this.commitConfiguration(current, term, jointIndex);
    if (!committed.ok) return committed;
    if (!this.sameLeadership(term)) return this.redirect("configuration recovery");
    const existing = this.state.log.find((entry) => entry.index > jointIndex && entry.type === "config" && entry.config?.phase === "final");
    return this.commitConfiguration({ phase: "final", voters: current.newVoters }, term, existing?.index);
  }

  private queueConfigurationRecovery(): void {
    if (this.recoveryQueued || this.stopped || this.currentRole !== "LEADER" || this.configuration.phase !== "joint") return;
    this.recoveryQueued = true;
    const term = this.currentTerm;
    const task = this.membershipTail.then(() => this.completeConfiguration(term));
    this.membershipTail = task.then(() => undefined, () => undefined);
    void task.then((result) => {
      this.recoveryQueued = false;
      if (!result.ok) logAction(this.address, this.currentRole, `configuration recovery deferred (${result.error})`);
    }, (error) => {
      this.recoveryQueued = false;
      logAction(this.address, this.currentRole, `configuration recovery failed (${String(error)})`);
    });
  }

  async execute(request: ExecuteRequest): Promise<ClientResponse<unknown>> {
    if (this.currentRole !== "LEADER") return this.redirect(`execute ${request.command}`);
    if (!isExecuteRequest(request)) return { ok: false, error: "BAD_REQUEST" };
    if (request.command === "ping") return this.ping();
    const { command } = request;
    if (command !== "transaction" && request.args.length !== commandArity[command]) {
      return { ok: false, error: "BAD_REQUEST" };
    }

    // Reads go through the log too, so every answer reflects a majority-committed state (R5, R9).
    const index = this.appendToLog(command === "transaction"
      ? { type: "transaction", operations: request.operations, clientId: request.clientId, seq: request.seq }
      : { type: "command", command, args: request.args, clientId: request.clientId, seq: request.seq });
    logAction(this.address, this.currentRole,
      `appended #${index} ${describe(this.entryAt(index)!)} from client ${request.clientId} seq ${request.seq}`);
    const response = this.waitForApply(index);
    this.advanceCommitIndex();
    this.replicateToPeers();
    return response;
  }

  async requestLog(): Promise<RequestLogResponse> {
    if (this.currentRole !== "LEADER") return this.redirect("request_log");
    const term = this.currentTerm;
    const configuration = this.configuration;
    const stillLeader = () => this.sameLeadership(term, configuration);
    const changed = (): RequestLogResponse => this.sameLeadership(term)
      ? { ok: false, error: "NO_QUORUM" } : this.redirect("request_log");

    // Raft §8: learn the committed prefix by committing an entry from this term first.
    const currentTermEntry = this.state.log.find((entry) => entry.term === term);
    if (!currentTermEntry && this.snapshotTerm !== term) return { ok: false, error: "NO_QUORUM" };
    if (this.lastApplied < (currentTermEntry?.index ?? this.snapshotIndex)) {
      const applied = this.waitForApply(currentTermEntry?.index ?? this.snapshotIndex);
      this.replicateToPeers();
      await applied;
      if (!stillLeader()) return changed();
      if (this.lastApplied < (currentTermEntry?.index ?? this.snapshotIndex)) return { ok: false, error: "NO_QUORUM" };
    }

    // Every read needs its own current-term quorum; previous matchIndex values are insufficient.
    const confirmed = await this.confirmReadQuorum(term, configuration);
    if (!stillLeader()) return changed();
    if (!confirmed) return { ok: false, error: "NO_QUORUM" };
    const safeReadIndex = this.state.commitIndex;
    if (this.lastApplied < safeReadIndex) await this.waitForApply(safeReadIndex);
    if (!stillLeader()) return changed();
    if (this.lastApplied < safeReadIndex) return { ok: false, error: "NO_QUORUM" };

    logAction(this.address, this.currentRole,
      `serving request_log after quorum (${this.state.log.length} entries, commitIndex ${this.state.commitIndex})`);
    return { ok: true, result: { log: structuredClone(this.state.log), commitIndex: this.state.commitIndex,
      snapshotIndex: this.snapshotIndex, snapshotTerm: this.snapshotTerm } };
  }

  private async confirmReadQuorum(term: number, configuration = this.configuration): Promise<boolean> {
    const voters = configurationNodes(configuration).map((node) => node.id);
    const index = this.state.commitIndex;
    const request: AppendEntriesRequest = {
      term, leaderId: this.address.id, prevLogIndex: index,
      prevLogTerm: this.termAt(index), entries: [], leaderCommit: index,
    };
    logAction(this.address, this.currentRole, `confirming read quorum at #${index} for term ${term}`);
    const acknowledgments = await Promise.all(this.peers.filter((peer) => voters.includes(peer.id)).map(async (peer) => {
      const result = await rpc(peer, "POST", "/raft/append-entries", request, isAppendEntriesResponse, this.rpcTimeoutMs);
      if (this.stopped) return [];
      if (!result.ok) {
        logAction(this.address, this.currentRole, `read heartbeat to ${peer.id} failed (${result.error.kind})`);
        return [];
      }
      if (result.value.term > this.currentTerm) {
        this.observeHigherTerm(result.value.term, `read heartbeat response from ${peer.id}`);
      }
      if (!this.sameLeadership(term, configuration) ||
          result.value.term !== term || !result.value.success ||
          !this.voterHasConfiguration(peer.id, configuration, Math.max(index, this.matchIndex.get(peer.id) ?? 0))) {
        logAction(this.address, this.currentRole, `read heartbeat from ${peer.id} did not confirm term ${term}`);
        return [];
      }
      logAction(this.address, this.currentRole, `read heartbeat ACK from ${peer.id} (term ${term})`);
      return [peer.id];
    }));
    const acknowledged = new Set([this.address.id, ...acknowledgments.flat()]);
    const confirmed = this.sameLeadership(term, configuration) && configurationHasQuorum(acknowledged, configuration);
    logAction(this.address, this.currentRole,
      `read quorum ${confirmed ? "confirmed" : "unavailable"} (${acknowledged.size} ACK; need ${this.quorumDescription(configuration)})`);
    return confirmed;
  }

  async ping(): Promise<ClientResponse<"PONG">> {
    if (this.currentRole !== "LEADER") return this.redirect("ping");
    const term = this.currentTerm;
    const configuration = this.configuration;
    const outcomes = await Promise.all(this.peers.map(async (peer) =>
      [peer.id, await this.sendAppendEntries(peer)] as const));
    if (!this.sameLeadership(term)) return this.redirect("ping");
    const acknowledged = new Set([this.address.id,
      ...outcomes.filter(([id, outcome]) => outcome === "success" &&
        this.voterHasConfiguration(id, configuration, this.matchIndex.get(id) ?? 0)).map(([id]) => id)]);
    const quorum = this.quorumDescription(configuration);
    if (!this.sameLeadership(term, configuration) || !configurationHasQuorum(acknowledged, configuration)) {
      logAction(this.address, this.currentRole, `ping unavailable (${acknowledged.size} ACK; need ${quorum})`);
      return { ok: false, error: "NO_QUORUM" };
    }
    logAction(this.address, this.currentRole, `ping quorum reached (${acknowledged.size} ACK; need ${quorum})`);
    return { ok: true, result: "PONG" };
  }

  private appendToLog(fields: Omit<LogEntry, "index" | "term">): number {
    const index = this.lastIndex + 1;
    this.persist({ ...this.state, log: [...this.state.log, { index, term: this.currentTerm, ...fields }] });
    return index;
  }

  private waitForApply(index: number): Promise<ClientResponse<unknown>> {
    if (this.lastApplied >= index) return Promise.resolve({ ok: true, result: null });
    return new Promise((resolve) => {
      const group = this.waiters.get(index) ?? new Set<ApplyWaiter>();
      const settle = (response: ClientResponse<unknown>) => {
        clearTimeout(timer);
        group.delete(settle);
        if (group.size === 0) this.waiters.delete(index);
        resolve(response);
      };
      // Outcome unknown: the entry may still commit later, so the client retries the same seq.
      const timer = setTimeout(() => {
        logAction(this.address, this.currentRole, `#${index} not committed in time; answering NO_QUORUM`);
        settle({ ok: false, error: "NO_QUORUM" });
      }, this.electionTimeoutMinMs);
      group.add(settle);
      this.waiters.set(index, group);
    });
  }

  private advanceCommitIndex(): void {
    if (this.currentRole !== "LEADER") return;
    const configuration = this.configuration;
    const commitIndex = nextCommitIndex(this.state.log, this.state.commitIndex, this.currentTerm, this.voterIds,
      (id) => id === this.address.id ? this.lastIndex : this.matchIndex.get(id) ?? 0,
      (ids) => configurationHasQuorum(ids, configuration), this.snapshotIndex);
    if (commitIndex === this.state.commitIndex) return;
    const from = this.state.commitIndex + 1;
    this.persist({ ...this.state, commitIndex });
    logAction(this.address, this.currentRole, `committed ${range(from, commitIndex)} (majority ACK)`);
    this.applyCommitted();
  }

  private applyCommitted(): void {
    while (this.lastApplied < this.state.commitIndex) {
      const entry = this.entryAt(++this.lastApplied)!;
      let response: ClientResponse<unknown> = this.stateMachine.apply(entry) ?? { ok: true, result: null };
      if (entry.type === "config" && entry.config) {
        const next = entry.config;
        const nextNodes = configurationNodes(next);
        if (next.phase === "final") {
          for (const old of configurationNodes(this.appliedConfiguration)) {
            if (!nextNodes.some((node) => node.id === old.id) && old.id !== this.address.id) {
              this.retiring.set(old.id, { address: old, index: entry.index });
            }
          }
          for (const node of nextNodes) { this.retiring.delete(node.id); this.learners.delete(node.id); }
        }
        this.appliedConfiguration = next;
        if (this.state.learner && this.isAdmittingJoint(entry)) {
          this.persist({ ...this.state, learner: false });
          logAction(this.address, this.currentRole, `promoted to voter by committed configuration #${entry.index}`);
        }
        logAction(this.address, this.currentRole, `applied ${next.phase} configuration #${entry.index}: ${nextNodes.map((node) => node.id).join(", ")}`);
        response = { ok: true, result: { phase: next.phase } };
      }
      if (entry.type === "command" || entry.type === "transaction") {
        logAction(this.address, this.currentRole, `applied #${entry.index} ${describe(entry)} -> ${
          response.ok ? JSON.stringify(response.result) : response.error}`);
      }
      for (const settle of [...(this.waiters.get(entry.index) ?? [])]) settle(response);
    }
    if (!this.canVote) {
      if (this.currentRole === "LEADER") {
        // Dispatch the final commit notice before retiring the removed Leader.
        for (const peer of this.peers) void this.sendAppendEntries(peer).catch((error) =>
          logAction(this.address, this.currentRole, `final commit notice to ${peer.id} failed (${String(error)})`));
        this.becomeFollower(null);
      } else { this.currentRole = "LEARNER"; this.clearElectionTimer(); }
    } else if (this.currentRole === "LEARNER") {
      this.currentRole = "FOLLOWER";
      this.resetElectionTimer();
    }
    this.queueConfigurationRecovery();
    if (this.lastApplied - this.snapshotIndex >= snapshotInterval) this.compactCommitted();
  }

  private replicateToPeers(): void {
    if (this.stopped || this.currentRole !== "LEADER") return;
    for (const peer of this.peers) void this.replicate(peer);
  }

  // One loop per peer: keeps sending until the peer catches up, so entries queued meanwhile go as one batch.
  private async replicate(peer: NodeAddress): Promise<void> {
    if (this.replicating.has(peer.id)) return;
    this.replicating.add(peer.id);
    const term = this.currentTerm;
    try {
      const deadline = Date.now() + this.membershipTimeoutMs;
      while (this.sameLeadership(term) && Date.now() < deadline && this.nodes.some((node) => node.id === peer.id)) {
        const before = this.nextIndex.get(peer.id);
        const outcome = await this.sendAppendEntries(peer);
        if (outcome === "failed" || (outcome === "mismatch" && this.nextIndex.get(peer.id) === before)) break;
        if ((this.nextIndex.get(peer.id) ?? 1) > this.lastIndex) break;
      }
    } catch (error) {
      logAction(this.address, this.currentRole, `replication to ${peer.id} failed (${String(error)})`);
    } finally {
      this.replicating.delete(peer.id);
    }
  }

  private async sendAppendEntries(peer: NodeAddress): Promise<SendOutcome> {
    const term = this.currentTerm;
    if (this.currentRole === "LEADER") this.lastHeartbeatSentAt = Date.now();
    const nextIndex = Math.min(this.nextIndex.get(peer.id) ?? 1, this.lastIndex + 1);
    if (nextIndex <= this.snapshotIndex) {
      const request: InstallSnapshotRequest = { term, leaderId: this.address.id,
        snapshotIndex: this.snapshotIndex, snapshotTerm: this.snapshotTerm,
        snapshot: structuredClone(this.state.snapshot!), snapshotConfiguration: structuredClone(this.state.snapshotConfiguration!),
        initialNodes: this.initialNodes };
      const result = await rpc(peer, "POST", "/raft/install-snapshot", request, isInstallSnapshotResponse, this.rpcTimeoutMs);
      if (this.stopped) return "failed";
      if (result.ok && result.value.term > this.currentTerm) {
        this.observeHigherTerm(result.value.term, `snapshot response from ${peer.id}`);
        return "failed";
      }
      if (!this.sameLeadership(term) || !result.ok || result.value.term !== term) return "failed";
      if (!result.value.accepted) {
        this.nextIndex.set(peer.id, this.snapshotIndex + 1);
        return "mismatch";
      }
      this.matchIndex.set(peer.id, Math.max(this.matchIndex.get(peer.id) ?? 0, this.snapshotIndex));
      this.nextIndex.set(peer.id, this.snapshotIndex + 1);
      logAction(this.address, this.currentRole, `snapshot #${this.snapshotIndex} ACK from ${peer.id}`);
      return "success";
    }
    const prevLogIndex = nextIndex - 1;
    const entries = this.state.log.slice(nextIndex - this.snapshotIndex - 1,
      nextIndex - this.snapshotIndex - 1 + maxEntriesPerRpc);
    const request: AppendEntriesRequest = {
      term,
      leaderId: this.address.id,
      prevLogIndex,
      prevLogTerm: this.termAt(prevLogIndex),
      entries,
      leaderCommit: this.state.commitIndex,
    };
    const kind = entries.length === 0
      ? "heartbeat"
      : `AppendEntries ${range(nextIndex, prevLogIndex + entries.length)}`;
    const result = await rpc(peer, "POST", "/raft/append-entries", request, isAppendEntriesResponse, this.rpcTimeoutMs);
    if (this.stopped) return "failed";
    if (result.ok && result.value.term > this.currentTerm) {
      this.observeHigherTerm(result.value.term, `${kind} response from ${peer.id}`);
      return "failed";
    }
    if (!this.sameLeadership(term)) return "failed";
    if (!result.ok) {
      logAction(this.address, this.currentRole, `${kind} to ${peer.id} failed (${result.error.kind})`);
      return "failed";
    }
    if (result.value.term !== term) return "failed";
    if (!result.value.success) {
      const retryFrom = Math.max(1, Math.min(nextIndex - 1, result.value.matchIndex + 1));
      this.nextIndex.set(peer.id, retryFrom);
      logAction(this.address, this.currentRole, `${peer.id} rejected ${kind} (log mismatch); retrying from #${retryFrom}`);
      return "mismatch";
    }
    const matchIndex = prevLogIndex + entries.length;
    this.matchIndex.set(peer.id, Math.max(this.matchIndex.get(peer.id) ?? 0, matchIndex));
    this.nextIndex.set(peer.id, (this.matchIndex.get(peer.id) ?? 0) + 1);
    const retiring = this.retiring.get(peer.id);
    if (retiring && request.leaderCommit >= retiring.index && matchIndex >= retiring.index) this.retiring.delete(peer.id);
    logAction(this.address, this.currentRole, entries.length === 0
      ? `heartbeat ACK from ${peer.id}`
      : `${peer.id} ACK ${kind} (matchIndex ${matchIndex})`);
    this.advanceCommitIndex();
    return "success";
  }
}
