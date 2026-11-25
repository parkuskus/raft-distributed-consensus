import type { LogEntry, RequestVoteRequest, RequestVoteResponse } from "@raft/shared";
import type { RaftPersistentState } from "./state-store.js";

export type LogPosition = { lastLogIndex: number; lastLogTerm: number };

export type VoteDecision = {
  response: RequestVoteResponse;
  nextState: RaftPersistentState;
  reason: "granted" | "stale-term" | "not-voter" | "already-voted" | "log-behind";
};

export function quorumSize(voterCount: number): number {
  return Math.floor(voterCount / 2) + 1;
}

export function hasQuorum(grantedVoterIds: Iterable<string>, voterIds: readonly string[]): boolean {
  const voters = new Set(voterIds);
  let granted = 0;
  for (const id of new Set(grantedVoterIds)) if (voters.has(id)) granted++;
  return granted >= quorumSize(voters.size);
}

export function randomElectionTimeout(minMs: number, maxMs: number, random: () => number = Math.random): number {
  return minMs + Math.floor(random() * (maxMs - minMs + 1));
}

export function lastLogPosition(log: readonly LogEntry[], snapshotIndex = 0, snapshotTerm = 0): LogPosition {
  const last = log[log.length - 1];
  return { lastLogIndex: last?.index ?? snapshotIndex, lastLogTerm: last?.term ?? snapshotTerm };
}

// Election restriction: a later last term wins, then a longer log on equal terms.
export function isLogUpToDate(candidate: LogPosition, local: LogPosition): boolean {
  if (candidate.lastLogTerm !== local.lastLogTerm) return candidate.lastLogTerm > local.lastLogTerm;
  return candidate.lastLogIndex >= local.lastLogIndex;
}

// eligible: both this node and the candidate are voters in the active configuration.
export function decideVote(
  state: RaftPersistentState,
  request: RequestVoteRequest,
  eligible: boolean,
): VoteDecision {
  const nextState = request.term > state.currentTerm
    ? { ...state, currentTerm: request.term, votedFor: null }
    : state;
  const reject = (reason: VoteDecision["reason"]): VoteDecision => ({
    response: { term: nextState.currentTerm, voteGranted: false },
    nextState,
    reason,
  });

  if (request.term < state.currentTerm) return reject("stale-term");
  if (!eligible) return reject("not-voter");
  if (nextState.votedFor !== null && nextState.votedFor !== request.candidateId) return reject("already-voted");
  if (!isLogUpToDate(request, lastLogPosition(state.log, state.snapshotIndex, state.snapshotTerm))) return reject("log-behind");

  return {
    response: { term: nextState.currentTerm, voteGranted: true },
    nextState: { ...nextState, votedFor: request.candidateId },
    reason: "granted",
  };
}
