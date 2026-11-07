import type {
  AppendEntriesRequest,
  AppendEntriesResponse,
  ClientResponse,
  ExecuteRequest,
  NodeAddress,
  NodeRole,
} from "@raft/shared";
import { isAppendEntriesResponse } from "@raft/shared";
import { rpc } from "../http/rpc-client.js";
import { logAction } from "./logger.js";
import { loadState, saveState, type RaftPersistentState } from "./state-store.js";

type RaftNodeOptions = {
  address: NodeAddress;
  nodes: NodeAddress[];
  statePath: string;
  heartbeatIntervalMs?: number;
  rpcTimeoutMs?: number;
};

export class RaftNode {
  readonly address: NodeAddress;
  readonly nodes: NodeAddress[];
  readonly bootstrapLeader: NodeAddress;
  readonly heartbeatIntervalMs: number;
  readonly rpcTimeoutMs: number;
  private state: RaftPersistentState;
  private currentRole: NodeRole;
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private heartbeatInFlight = false;
  leaderAddress: NodeAddress | null;
  lastHeartbeatAt: number | null = null;

  constructor(options: RaftNodeOptions) {
    if (options.nodes.length === 0 || !options.nodes.some((node) => node.id === options.address.id)) {
      throw new Error("Local node must be included in the configured cluster");
    }
    this.address = { ...options.address };
    this.nodes = options.nodes.map((node) => ({ ...node }));
    this.bootstrapLeader = this.nodes[0];
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 500;
    this.rpcTimeoutMs = options.rpcTimeoutMs ?? 1000;
    this.state = loadState(options.statePath);
    this.statePath = options.statePath;
    this.currentRole = this.address.id === this.bootstrapLeader.id && this.currentTerm === 0
      ? "LEADER"
      : "FOLLOWER";
    this.leaderAddress = this.currentRole === "LEADER"
      ? this.address
      : this.address.id === this.bootstrapLeader.id ? null : this.bootstrapLeader;
  }

  private readonly statePath: string;

  get role(): NodeRole {
    return this.currentRole;
  }

  get currentTerm(): number {
    return this.state.currentTerm;
  }

  async start(): Promise<void> {
    logAction(this.address, this.currentRole, `started at term ${this.currentTerm}`);
    if (this.currentRole !== "LEADER" || this.heartbeatTimer) return;
    void this.sendPeriodicHeartbeat();
    this.heartbeatTimer = setInterval(() => void this.sendPeriodicHeartbeat(), this.heartbeatIntervalMs);
    this.heartbeatTimer.unref();
  }

  stopHeartbeat(): void {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = undefined;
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
      const nextState = { ...this.state, currentTerm: request.term, votedFor: null };
      saveState(this.statePath, nextState);
      this.state = nextState;
      this.currentRole = "FOLLOWER";
      this.leaderAddress = request.leaderId === this.bootstrapLeader.id ? this.bootstrapLeader : null;
    }

    if (request.leaderId !== this.bootstrapLeader.id || request.entries.length !== 0 ||
        !Number.isSafeInteger(request.prevLogIndex) || request.prevLogIndex < 0 ||
        !Number.isSafeInteger(request.prevLogTerm) || request.prevLogTerm < 0 ||
        !Number.isSafeInteger(request.leaderCommit) || request.leaderCommit < 0) return fail();

    const matchedEntry = request.prevLogIndex === 0
      ? undefined
      : this.state.log[request.prevLogIndex - 1];
    if ((request.prevLogIndex === 0 && request.prevLogTerm !== 0) ||
        (request.prevLogIndex > 0 && matchedEntry?.term !== request.prevLogTerm)) return fail();

    const nextState = {
      ...this.state,
      currentTerm: Math.max(this.currentTerm, request.term),
      commitIndex: Math.max(this.state.commitIndex, Math.min(request.leaderCommit, request.prevLogIndex)),
    };
    if (nextState.commitIndex !== this.state.commitIndex) {
      saveState(this.statePath, nextState);
      this.state = nextState;
    }
    this.leaderAddress = this.bootstrapLeader;
    this.lastHeartbeatAt = Date.now();
    logAction(this.address, this.currentRole, `heartbeat accepted from ${this.bootstrapLeader.id}`);
    return { term: this.currentTerm, success: true, matchIndex: request.prevLogIndex };
  }

  async execute(request: ExecuteRequest): Promise<ClientResponse<unknown>> {
    if (this.currentRole !== "LEADER") {
      return { ok: false, error: "NOT_LEADER", leader: this.leaderAddress };
    }
    if (request.command === "ping") return this.ping();
    return { ok: false, error: "NOT_IMPLEMENTED" };
  }

  async ping(): Promise<ClientResponse<"PONG">> {
    if (this.currentRole !== "LEADER") {
      return { ok: false, error: "NOT_LEADER", leader: this.leaderAddress };
    }
    const acknowledgements = await this.probeVoters();
    if (this.currentRole !== "LEADER") {
      return { ok: false, error: "NOT_LEADER", leader: this.leaderAddress };
    }
    const quorum = Math.floor(this.nodes.length / 2) + 1;
    if (acknowledgements < quorum) {
      logAction(this.address, this.currentRole, `ping unavailable (${acknowledgements}/${quorum} quorum)`);
      return { ok: false, error: "NO_QUORUM" };
    }
    logAction(this.address, this.currentRole, `ping quorum reached (${acknowledgements}/${quorum})`);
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

  private async probeVoters(): Promise<number> {
    const request: AppendEntriesRequest = {
      term: this.currentTerm,
      leaderId: this.address.id,
      prevLogIndex: 0,
      prevLogTerm: 0,
      entries: [],
      leaderCommit: this.state.commitIndex,
    };
    const peers = this.nodes.filter((node) => node.id !== this.address.id);
    const responses = await Promise.all(peers.map(async (peer) => ({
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
    let acknowledgements = 1;
    for (const { peer, result } of responses) {
      if (!result.ok) {
        logAction(this.address, this.currentRole, `heartbeat to ${peer.id} failed (${result.error.kind})`);
        continue;
      }
      if (result.value.term > this.currentTerm) {
        this.observeHigherTerm(result.value.term);
        continue;
      }
      if (result.value.success && result.value.term === this.currentTerm) {
        acknowledgements++;
        logAction(this.address, this.currentRole, `heartbeat ACK from ${peer.id}`);
      }
    }
    return acknowledgements;
  }

  private observeHigherTerm(term: number): void {
    const nextState = { ...this.state, currentTerm: term, votedFor: null };
    saveState(this.statePath, nextState);
    this.state = nextState;
    this.currentRole = "FOLLOWER";
    this.leaderAddress = null;
    this.stopHeartbeat();
    logAction(this.address, this.currentRole, `stepped down for term ${term}`);
  }
}
