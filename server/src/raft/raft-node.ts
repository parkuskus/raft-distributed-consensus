import type {
  AppendEntriesRequest,
  AppendEntriesResponse,
  ClientResponse,
  ExecuteRequest,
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
import { loadState, saveState, type RaftPersistentState } from "./state-store.js";

const roleChange = (from: NodeRole) => from === "FOLLOWER" ? "" : `; ${from} -> FOLLOWER`;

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
  private heartbeatInFlight = false;
  private leaderId: string | null = null;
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
    logAction(this.address, this.currentRole, `started at term ${this.currentTerm}`);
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
      if (!stillCandidate()) return;
      if (!result.ok) {
        logAction(this.address, this.currentRole, `vote request to ${peer.id} failed (${result.error.kind})`);
        return;
      }
      if (result.value.term > this.currentTerm) {
        this.observeHigherTerm(result.value.term, `vote response from ${peer.id}`);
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
    this.stopHeartbeat();
    void this.sendPeriodicHeartbeat();
    this.heartbeatTimer = setInterval(() => void this.sendPeriodicHeartbeat(), this.heartbeatIntervalMs);
    this.heartbeatTimer.unref();
  }

  private becomeFollower(leaderId: string | null): void {
    if (this.currentRole === "LEADER") this.stopHeartbeat();
    this.currentRole = "FOLLOWER";
    this.leaderId = leaderId;
    this.leaderAddress = this.nodes.find((node) => node.id === leaderId) ?? null;
    this.resetElectionTimer();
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
    const lastEntry = this.state.log[this.state.log.length - 1];
    const fail = (): AppendEntriesResponse => ({
      term: this.currentTerm,
      success: false,
      matchIndex: lastEntry?.index ?? 0,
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

    // shortcut: entries stay rejected until log replication is implemented.
    if (request.entries.length !== 0 ||
        !Number.isSafeInteger(request.prevLogIndex) || request.prevLogIndex < 0 ||
        !Number.isSafeInteger(request.prevLogTerm) || request.prevLogTerm < 0 ||
        !Number.isSafeInteger(request.leaderCommit) || request.leaderCommit < 0) return fail();

    const matchedEntry = request.prevLogIndex === 0
      ? undefined
      : this.state.log[request.prevLogIndex - 1];
    if ((request.prevLogIndex === 0 && request.prevLogTerm !== 0) ||
        (request.prevLogIndex > 0 && matchedEntry?.term !== request.prevLogTerm)) return fail();

    const commitIndex = Math.max(this.state.commitIndex, Math.min(request.leaderCommit, request.prevLogIndex));
    if (commitIndex !== this.state.commitIndex) this.persist({ ...this.state, commitIndex });
    this.lastHeartbeatAt = Date.now();
    logAction(this.address, this.currentRole, `heartbeat accepted from ${request.leaderId} (term ${this.currentTerm})`);
    return { term: this.currentTerm, success: true, matchIndex: request.prevLogIndex };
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
    return { ok: false, error: "NOT_IMPLEMENTED" };
  }

  async requestLog(): Promise<RequestLogResponse> {
    if (this.currentRole !== "LEADER") return this.redirect("request_log");
    return { ok: false, error: "NOT_IMPLEMENTED" };
  }

  async ping(): Promise<ClientResponse<"PONG">> {
    if (this.currentRole !== "LEADER") return this.redirect("ping");
    const acknowledged = await this.probeVoters();
    if (this.currentRole !== "LEADER") return this.redirect("ping");
    const quorum = quorumSize(this.voterIds.length);
    if (!hasQuorum(acknowledged, this.voterIds)) {
      logAction(this.address, this.currentRole, `ping unavailable (${acknowledged.size}/${quorum} quorum)`);
      return { ok: false, error: "NO_QUORUM" };
    }
    logAction(this.address, this.currentRole, `ping quorum reached (${acknowledged.size}/${quorum})`);
    return { ok: true, result: "PONG" };
  }

  private async sendPeriodicHeartbeat(): Promise<void> {
    if (this.heartbeatInFlight || this.currentRole !== "LEADER") return;
    this.heartbeatInFlight = true;
    try {
      await this.probeVoters();
    } catch (error) {
      logAction(this.address, this.currentRole, `heartbeat round failed (${String(error)})`);
    } finally {
      this.heartbeatInFlight = false;
    }
  }

  private async probeVoters(): Promise<Set<string>> {
    const request: AppendEntriesRequest = {
      term: this.currentTerm,
      leaderId: this.address.id,
      prevLogIndex: 0,
      prevLogTerm: 0,
      entries: [],
      leaderCommit: this.state.commitIndex,
    };
    const responses = await Promise.all(this.peers.map(async (peer) => ({
      peer,
      result: await rpc(
        peer,
        "POST",
        "/raft/append-entries",
        request,
        isAppendEntriesResponse,
        this.rpcTimeoutMs,
      ),
    })));
    const acknowledged = new Set([this.address.id]);
    for (const { peer, result } of responses) {
      if (this.currentRole !== "LEADER" || this.currentTerm !== request.term) break;
      if (!result.ok) {
        logAction(this.address, this.currentRole, `heartbeat to ${peer.id} failed (${result.error.kind})`);
        continue;
      }
      if (result.value.term > this.currentTerm) {
        this.observeHigherTerm(result.value.term, `heartbeat response from ${peer.id}`);
        break;
      }
      if (result.value.success && result.value.term === this.currentTerm) {
        acknowledged.add(peer.id);
        logAction(this.address, this.currentRole, `heartbeat ACK from ${peer.id}`);
      }
    }
    return acknowledged;
  }
}
