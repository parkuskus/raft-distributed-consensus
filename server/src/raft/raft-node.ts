import type {
  AppendEntriesRequest,
  AppendEntriesResponse,
  ClientResponse,
  ExecuteRequest,
  LogEntry,
  NodeAddress,
  NodeRole,
  RequestLogResponse,
  RequestVoteRequest,
  RequestVoteResponse,
} from "@raft/shared";
import { isAppendEntriesResponse, isRequestVoteResponse } from "@raft/shared";
import { rpc } from "../http/rpc-client.js";
import { decideVote, hasQuorum, lastLogPosition, quorumSize, randomElectionTimeout } from "./election.js";
import { logAction } from "./logger.js";
import { checkPrevLog, entriesAreWellFormed, mergeEntries, nextCommitIndex } from "./replication.js";
import { loadState, saveState, type RaftPersistentState } from "./state-store.js";
import { commandArity, StateMachine } from "../app/state-machine.js";

const roleChange = (from: NodeRole) => from === "FOLLOWER" ? "" : `; ${from} -> FOLLOWER`;
const describe = (entry: LogEntry) => entry.type === "command"
  ? `${entry.command}(${(entry.args ?? []).map((arg) => JSON.stringify(arg)).join(", ")})`
  : entry.type;
const range = (from: number, to: number) => from === to ? `#${from}` : `#${from}..#${to}`;
const maxEntriesPerRpc = 64;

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
};

export class RaftNode {
  readonly address: NodeAddress;
  readonly nodes: NodeAddress[];
  readonly heartbeatIntervalMs: number;
  readonly rpcTimeoutMs: number;
  readonly electionTimeoutMinMs: number;
  readonly electionTimeoutMaxMs: number;
  private readonly statePath: string;
  private readonly random: () => number;
  private state: RaftPersistentState;
  private currentRole: NodeRole = "FOLLOWER";
  private running = false;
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

  constructor(options: RaftNodeOptions) {
    if (options.nodes.length === 0 || !options.nodes.some((node) => node.id === options.address.id)) {
      throw new Error("Local node must be included in the configured cluster");
    }
    this.address = { ...options.address };
    this.nodes = options.nodes.map((node) => ({ ...node }));
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 500;
    this.rpcTimeoutMs = options.rpcTimeoutMs ?? 1000;
    this.electionTimeoutMinMs = options.electionTimeoutMinMs ?? 2000;
    this.electionTimeoutMaxMs = options.electionTimeoutMaxMs ?? 4000;
    if (this.electionTimeoutMinMs > this.electionTimeoutMaxMs) {
      throw new Error("Election timeout minimum must not exceed its maximum");
    }
    this.random = options.random ?? Math.random;
    this.statePath = options.statePath;
    this.state = loadState(options.statePath);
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

  get store() {
    return this.stateMachine.store;
  }

  // Membership change replaces this with the active (possibly joint) configuration.
  get voterIds(): string[] {
    return this.nodes.map((node) => node.id);
  }

  private isVoter(id: string): boolean {
    return this.voterIds.includes(id);
  }

  private get peers(): NodeAddress[] {
    return this.nodes.filter((node) => node.id !== this.address.id);
  }

  async start(): Promise<void> {
    this.running = true;
    logAction(this.address, this.currentRole,
      `started at term ${this.currentTerm} with ${this.state.log.length} log entries (commitIndex ${this.state.commitIndex})`);
    // The KVStore is in-memory, so rebuild it from the persisted committed prefix.
    this.applyCommitted();
    this.resetElectionTimer();
  }

  stop(): void {
    this.running = false;
    this.stopHeartbeat();
    this.clearElectionTimer();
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
    if (!this.running || this.currentRole === "LEADER" || !this.isVoter(this.address.id)) return;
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
    saveState(this.statePath, nextState);
    this.state = nextState;
  }

  async startElection(): Promise<boolean> {
    if (this.currentRole === "LEADER" || !this.isVoter(this.address.id)) return false;
    const term = this.currentTerm + 1;
    this.persist({ ...this.state, currentTerm: term, votedFor: this.address.id });
    this.currentRole = "CANDIDATE";
    this.leaderId = null;
    this.leaderAddress = null;
    this.resetElectionTimer();

    const voters = this.voterIds;
    const quorum = quorumSize(voters.length);
    const granted = new Set([this.address.id]);
    logAction(this.address, this.currentRole, `starting election for term ${term} (voted for self, need ${quorum}/${voters.length})`);
    if (hasQuorum(granted, voters)) {
      this.becomeLeader(granted.size);
      return true;
    }

    const request: RequestVoteRequest = { term, candidateId: this.address.id, ...lastLogPosition(this.state.log) };
    const stillCandidate = () => this.currentRole === "CANDIDATE" && this.currentTerm === term;
    await Promise.all(this.peers.filter((peer) => this.isVoter(peer.id)).map(async (peer) => {
      logAction(this.address, this.currentRole, `requesting vote from ${peer.id} for term ${term}`);
      const result = await rpc(peer, "POST", "/raft/request-vote", request, isRequestVoteResponse, this.rpcTimeoutMs);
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
      logAction(this.address, this.currentRole, `vote granted by ${peer.id} for term ${term} (${granted.size}/${quorum})`);
      if (hasQuorum(granted, voters)) this.becomeLeader(granted.size);
    }));

    if (stillCandidate()) {
      logAction(this.address, this.currentRole,
        `election for term ${term} has no quorum yet (${granted.size}/${quorum}); retrying after timeout`);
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
      this.nextIndex.set(peer.id, this.state.log.length + 1);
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
  }

  private becomeFollower(leaderId: string | null): void {
    if (this.currentRole === "LEADER") this.stopHeartbeat();
    this.currentRole = "FOLLOWER";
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
    logAction(this.address, this.currentRole, `observed term ${term} from ${source}${roleChange(wasRole)}`);
  }

  handleRequestVote(request: RequestVoteRequest): RequestVoteResponse {
    const previousTerm = this.currentTerm;
    const decision = decideVote(this.state, request,
      this.isVoter(this.address.id) && this.isVoter(request.candidateId));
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
      `term ${previousTerm} -> ${this.currentTerm} from ${candidateId}'s vote request${roleChange(wasRole)}`);
  }

  handleAppendEntries(request: AppendEntriesRequest): AppendEntriesResponse {
    const fail = (hint = this.state.log.length): AppendEntriesResponse => ({
      term: this.currentTerm,
      success: false,
      matchIndex: hint,
    });
    if (!Number.isSafeInteger(request.term) || request.term < 0 || request.term < this.currentTerm) return fail();

    if (request.term > this.currentTerm) {
      this.persist({ ...this.state, currentTerm: request.term, votedFor: null });
    }

    // A current-term AppendEntries can only come from that term's elected Leader.
    if (this.currentRole !== "FOLLOWER" || this.leaderId !== request.leaderId) {
      const wasRole = this.currentRole;
      this.becomeFollower(request.leaderId);
      logAction(this.address, this.currentRole,
        `recognized ${request.leaderId} as Leader for term ${this.currentTerm}${roleChange(wasRole)}`);
    } else {
      this.resetElectionTimer();
    }

    if (!Number.isSafeInteger(request.prevLogIndex) || request.prevLogIndex < 0 ||
        !Number.isSafeInteger(request.prevLogTerm) || request.prevLogTerm < 0 ||
        !Number.isSafeInteger(request.leaderCommit) || request.leaderCommit < 0 ||
        !entriesAreWellFormed(request.entries, request.prevLogIndex, request.prevLogTerm, request.term)) return fail();

    const check = checkPrevLog(this.state.log, this.state.commitIndex, request.prevLogIndex, request.prevLogTerm);
    if (!check.ok) {
      logAction(this.address, this.currentRole,
        `log mismatch at prevLogIndex ${request.prevLogIndex} from ${request.leaderId}; asking to resend after #${check.hint}`);
      return fail(check.hint);
    }

    const log = mergeEntries(this.state.log, request.entries);
    const lastNewIndex = request.prevLogIndex + request.entries.length;
    const commitIndex = Math.max(this.state.commitIndex, Math.min(request.leaderCommit, lastNewIndex));
    if (log !== this.state.log || commitIndex !== this.state.commitIndex) {
      this.persist({ ...this.state, log: [...log], commitIndex });
    }
    this.lastHeartbeatAt = Date.now();
    logAction(this.address, this.currentRole, request.entries.length === 0
      ? `heartbeat accepted from ${request.leaderId} (term ${this.currentTerm})`
      : `appended ${range(request.entries[0].index, lastNewIndex)} from ${request.leaderId} (term ${this.currentTerm})`);
    this.applyCommitted();
    return { term: this.currentTerm, success: true, matchIndex: lastNewIndex };
  }

  private redirect<T>(operation: string): ClientResponse<T> {
    logAction(this.address, this.currentRole, this.leaderAddress
      ? `rejected ${operation}; redirecting client to Leader ${this.leaderAddress.id}`
      : `rejected ${operation}; Leader is currently unknown`);
    return { ok: false, error: "NOT_LEADER", leader: this.leaderAddress };
  }

  async execute(request: ExecuteRequest): Promise<ClientResponse<unknown>> {
    if (this.currentRole !== "LEADER") return this.redirect(`execute ${request.command}`);
    if (request.command === "ping") return this.ping();
    const { command } = request;
    if (request.args.length !== commandArity[command]) return { ok: false, error: "BAD_REQUEST" };

    // Reads go through the log too, so every answer reflects a majority-committed state (R5, R9).
    const index = this.appendToLog({
      type: "command", command, args: request.args, clientId: request.clientId, seq: request.seq,
    });
    logAction(this.address, this.currentRole,
      `appended #${index} ${describe(this.state.log[index - 1])} from client ${request.clientId} seq ${request.seq}`);
    const response = this.waitForApply(index);
    this.advanceCommitIndex();
    this.replicateToPeers();
    return response;
  }

  async requestLog(): Promise<RequestLogResponse> {
    if (this.currentRole !== "LEADER") return this.redirect("request_log");
    const term = this.currentTerm;
    const stillLeader = () => this.currentRole === "LEADER" && this.currentTerm === term;

    // Raft §8: learn the committed prefix by committing an entry from this term first.
    const currentTermEntry = this.state.log.find((entry) => entry.term === term);
    if (!currentTermEntry) return { ok: false, error: "NO_QUORUM" };
    if (this.lastApplied < currentTermEntry.index) {
      const applied = this.waitForApply(currentTermEntry.index);
      this.replicateToPeers();
      await applied;
      if (!stillLeader()) return this.redirect("request_log");
      if (this.lastApplied < currentTermEntry.index) return { ok: false, error: "NO_QUORUM" };
    }

    // Every read needs its own current-term quorum; previous matchIndex values are insufficient.
    const confirmed = await this.confirmReadQuorum(term);
    if (!stillLeader()) return this.redirect("request_log");
    if (!confirmed) return { ok: false, error: "NO_QUORUM" };
    const safeReadIndex = this.state.commitIndex;
    if (this.lastApplied < safeReadIndex) await this.waitForApply(safeReadIndex);
    if (!stillLeader()) return this.redirect("request_log");
    if (this.lastApplied < safeReadIndex) return { ok: false, error: "NO_QUORUM" };

    logAction(this.address, this.currentRole,
      `serving request_log after quorum (${this.state.log.length} entries, commitIndex ${this.state.commitIndex})`);
    return { ok: true, result: { log: structuredClone(this.state.log), commitIndex: this.state.commitIndex } };
  }

  private async confirmReadQuorum(term: number): Promise<boolean> {
    const voters = this.voterIds;
    const index = this.state.commitIndex;
    const request: AppendEntriesRequest = {
      term, leaderId: this.address.id, prevLogIndex: index,
      prevLogTerm: this.state.log[index - 1]?.term ?? 0, entries: [], leaderCommit: index,
    };
    logAction(this.address, this.currentRole, `confirming read quorum at #${index} for term ${term}`);
    const acknowledgments = await Promise.all(this.peers.filter((peer) => voters.includes(peer.id)).map(async (peer) => {
      const result = await rpc(peer, "POST", "/raft/append-entries", request, isAppendEntriesResponse, this.rpcTimeoutMs);
      if (!result.ok) {
        logAction(this.address, this.currentRole, `read heartbeat to ${peer.id} failed (${result.error.kind})`);
        return [];
      }
      if (result.value.term > this.currentTerm) {
        this.observeHigherTerm(result.value.term, `read heartbeat response from ${peer.id}`);
      }
      if (this.currentRole !== "LEADER" || this.currentTerm !== term ||
          result.value.term !== term || !result.value.success) {
        logAction(this.address, this.currentRole, `read heartbeat from ${peer.id} did not confirm term ${term}`);
        return [];
      }
      logAction(this.address, this.currentRole, `read heartbeat ACK from ${peer.id} (term ${term})`);
      return [peer.id];
    }));
    const acknowledged = new Set([this.address.id, ...acknowledgments.flat()]);
    const confirmed = this.currentRole === "LEADER" && this.currentTerm === term && hasQuorum(acknowledged, voters);
    logAction(this.address, this.currentRole,
      `read quorum ${confirmed ? "confirmed" : "unavailable"} (${acknowledged.size}/${quorumSize(voters.length)})`);
    return confirmed;
  }

  async ping(): Promise<ClientResponse<"PONG">> {
    if (this.currentRole !== "LEADER") return this.redirect("ping");
    const outcomes = await Promise.all(this.peers.map(async (peer) =>
      [peer.id, await this.sendAppendEntries(peer)] as const));
    if (this.currentRole !== "LEADER") return this.redirect("ping");
    const acknowledged = new Set([this.address.id,
      ...outcomes.filter(([, outcome]) => outcome !== "failed").map(([id]) => id)]);
    const quorum = quorumSize(this.voterIds.length);
    if (!hasQuorum(acknowledged, this.voterIds)) {
      logAction(this.address, this.currentRole, `ping unavailable (${acknowledged.size}/${quorum} quorum)`);
      return { ok: false, error: "NO_QUORUM" };
    }
    logAction(this.address, this.currentRole, `ping quorum reached (${acknowledged.size}/${quorum})`);
    return { ok: true, result: "PONG" };
  }

  private appendToLog(fields: Omit<LogEntry, "index" | "term">): number {
    const index = this.state.log.length + 1;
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
    const commitIndex = nextCommitIndex(this.state.log, this.state.commitIndex, this.currentTerm, this.voterIds,
      (id) => id === this.address.id ? this.state.log.length : this.matchIndex.get(id) ?? 0);
    if (commitIndex === this.state.commitIndex) return;
    const from = this.state.commitIndex + 1;
    this.persist({ ...this.state, commitIndex });
    logAction(this.address, this.currentRole, `committed ${range(from, commitIndex)} (majority ACK)`);
    this.applyCommitted();
  }

  private applyCommitted(): void {
    while (this.lastApplied < this.state.commitIndex) {
      const entry = this.state.log[this.lastApplied++];
      const response = this.stateMachine.apply(entry) ?? { ok: true, result: null };
      if (entry.type === "command") {
        logAction(this.address, this.currentRole, `applied #${entry.index} ${describe(entry)} -> ${
          response.ok ? JSON.stringify(response.result) : response.error}`);
      }
      for (const settle of [...(this.waiters.get(entry.index) ?? [])]) settle(response);
    }
  }

  private replicateToPeers(): void {
    if (this.currentRole !== "LEADER") return;
    for (const peer of this.peers) void this.replicate(peer);
  }

  // One loop per peer: keeps sending until the peer catches up, so entries queued meanwhile go as one batch.
  private async replicate(peer: NodeAddress): Promise<void> {
    if (this.replicating.has(peer.id)) return;
    this.replicating.add(peer.id);
    const term = this.currentTerm;
    try {
      while (this.currentRole === "LEADER" && this.currentTerm === term) {
        const before = this.nextIndex.get(peer.id);
        const outcome = await this.sendAppendEntries(peer);
        if (outcome === "failed" || (outcome === "mismatch" && this.nextIndex.get(peer.id) === before)) break;
        if ((this.nextIndex.get(peer.id) ?? 1) > this.state.log.length) break;
      }
    } catch (error) {
      logAction(this.address, this.currentRole, `replication to ${peer.id} failed (${String(error)})`);
    } finally {
      this.replicating.delete(peer.id);
    }
  }

  private async sendAppendEntries(peer: NodeAddress): Promise<SendOutcome> {
    const term = this.currentTerm;
    const nextIndex = Math.min(this.nextIndex.get(peer.id) ?? 1, this.state.log.length + 1);
    const prevLogIndex = nextIndex - 1;
    const entries = this.state.log.slice(prevLogIndex, prevLogIndex + maxEntriesPerRpc);
    const request: AppendEntriesRequest = {
      term,
      leaderId: this.address.id,
      prevLogIndex,
      prevLogTerm: this.state.log[prevLogIndex - 1]?.term ?? 0,
      entries,
      leaderCommit: this.state.commitIndex,
    };
    const kind = entries.length === 0
      ? "heartbeat"
      : `AppendEntries ${range(nextIndex, prevLogIndex + entries.length)}`;
    const result = await rpc(peer, "POST", "/raft/append-entries", request, isAppendEntriesResponse, this.rpcTimeoutMs);
    if (this.currentRole !== "LEADER" || this.currentTerm !== term) return "failed";
    if (!result.ok) {
      logAction(this.address, this.currentRole, `${kind} to ${peer.id} failed (${result.error.kind})`);
      return "failed";
    }
    if (result.value.term > term) {
      this.observeHigherTerm(result.value.term, `${kind} response from ${peer.id}`);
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
    logAction(this.address, this.currentRole, entries.length === 0
      ? `heartbeat ACK from ${peer.id}`
      : `${peer.id} ACK ${kind} (matchIndex ${matchIndex})`);
    this.advanceCommitIndex();
    return "success";
  }
}
