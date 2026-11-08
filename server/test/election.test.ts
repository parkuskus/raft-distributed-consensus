import assert from "node:assert/strict";
import { test } from "node:test";
import type { LogEntry, RequestVoteRequest } from "@raft/shared";
import {
  decideVote,
  hasQuorum,
  isLogUpToDate,
  lastLogPosition,
  quorumSize,
  randomElectionTimeout,
} from "../src/raft/election.ts";
import type { RaftPersistentState } from "../src/raft/state-store.ts";

const entry = (index: number, term: number): LogEntry => ({ index, term, type: "noop" });
const state = (overrides: Partial<RaftPersistentState> = {}): RaftPersistentState => ({
  currentTerm: 2,
  votedFor: null,
  log: [],
  commitIndex: 0,
  ...overrides,
});
const vote = (overrides: Partial<RequestVoteRequest> = {}): RequestVoteRequest => ({
  term: 3,
  candidateId: "node-2",
  lastLogIndex: 0,
  lastLogTerm: 0,
  ...overrides,
});

test("quorum is floor(voters / 2) + 1", () => {
  assert.deepEqual([1, 2, 3, 4, 5, 6].map(quorumSize), [1, 2, 2, 3, 3, 4]);
});

test("hasQuorum counts distinct voters only", () => {
  const voters = ["node-1", "node-2", "node-3", "node-4"];
  assert.equal(hasQuorum(["node-1", "node-2"], voters), false);
  assert.equal(hasQuorum(["node-1", "node-2", "node-2"], voters), false);
  assert.equal(hasQuorum(["node-1", "node-2", "learner-5"], voters), false);
  assert.equal(hasQuorum(["node-1", "node-2", "node-4"], voters), true);
});

test("randomElectionTimeout stays inside the inclusive range", () => {
  assert.equal(randomElectionTimeout(2000, 4000, () => 0), 2000);
  assert.equal(randomElectionTimeout(2000, 4000, () => 0.999999), 4000);
  assert.equal(randomElectionTimeout(2000, 2000, () => 0.5), 2000);
  for (let i = 0; i < 1000; i++) {
    const timeout = randomElectionTimeout(150, 300);
    assert.ok(timeout >= 150 && timeout <= 300);
  }
});

test("lastLogPosition reports zeros for an empty log", () => {
  assert.deepEqual(lastLogPosition([]), { lastLogIndex: 0, lastLogTerm: 0 });
  assert.deepEqual(lastLogPosition([entry(1, 1), entry(2, 3)]), { lastLogIndex: 2, lastLogTerm: 3 });
});

test("log up-to-date check compares last term before last index", () => {
  assert.equal(isLogUpToDate({ lastLogIndex: 1, lastLogTerm: 3 }, { lastLogIndex: 9, lastLogTerm: 2 }), true);
  assert.equal(isLogUpToDate({ lastLogIndex: 9, lastLogTerm: 2 }, { lastLogIndex: 1, lastLogTerm: 3 }), false);
  assert.equal(isLogUpToDate({ lastLogIndex: 5, lastLogTerm: 2 }, { lastLogIndex: 5, lastLogTerm: 2 }), true);
  assert.equal(isLogUpToDate({ lastLogIndex: 4, lastLogTerm: 2 }, { lastLogIndex: 5, lastLogTerm: 2 }), false);
});

test("vote is granted to an up-to-date candidate with a newer term", () => {
  const decision = decideVote(state({ votedFor: "node-3" }), vote(), true);
  assert.deepEqual(decision.response, { term: 3, voteGranted: true });
  assert.deepEqual(decision.nextState, state({ currentTerm: 3, votedFor: "node-2" }));
  assert.equal(decision.reason, "granted");
});

test("stale-term candidate is rejected without changing state", () => {
  const current = state({ currentTerm: 5 });
  const decision = decideVote(current, vote({ term: 4 }), true);
  assert.deepEqual(decision.response, { term: 5, voteGranted: false });
  assert.equal(decision.nextState, current);
  assert.equal(decision.reason, "stale-term");
});

test("only one vote is granted per term", () => {
  const current = state({ currentTerm: 3, votedFor: "node-3" });
  assert.equal(decideVote(current, vote(), true).reason, "already-voted");
  assert.equal(decideVote(current, vote({ candidateId: "node-3" }), true).response.voteGranted, true);
});

test("candidate with a less up-to-date log is rejected but the newer term is adopted", () => {
  const current = state({ log: [entry(1, 1), entry(2, 2)] });
  const decision = decideVote(current, vote({ lastLogIndex: 5, lastLogTerm: 1 }), true);
  assert.deepEqual(decision.response, { term: 3, voteGranted: false });
  assert.equal(decision.nextState.currentTerm, 3);
  assert.equal(decision.nextState.votedFor, null);
  assert.equal(decision.reason, "log-behind");
});

test("non-voter candidates never receive a vote", () => {
  const decision = decideVote(state(), vote({ candidateId: "learner-5" }), false);
  assert.equal(decision.response.voteGranted, false);
  assert.equal(decision.reason, "not-voter");
});
