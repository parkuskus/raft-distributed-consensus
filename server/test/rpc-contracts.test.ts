import assert from "node:assert/strict";
import {
  isAppendEntriesResponse,
  isClusterChangeResponse,
  isExecuteResponse,
  isRequestLogResponse,
  isRequestVoteResponse,
} from "@raft/shared";
import { test } from "node:test";

const entry = {
  index: 1,
  term: 2,
  type: "command",
  command: "set",
  args: ["key", "value"],
  clientId: "client-a",
  seq: 1,
};
const leader = { id: "node-2", host: "127.0.0.1", port: 7002 };

test("AppendEntries response validator requires all fields and correct types", () => {
  assert.equal(isAppendEntriesResponse({ term: 2, success: true, matchIndex: 1 }), true);
  assert.equal(isAppendEntriesResponse({ term: 2, success: true }), false);
  assert.equal(isAppendEntriesResponse({ term: -1, success: true, matchIndex: 1 }), false);
});

test("RequestVote response validator checks term and vote result", () => {
  assert.equal(isRequestVoteResponse({ term: 2, voteGranted: false }), true);
  assert.equal(isRequestVoteResponse({ term: 2, voteGranted: "false" }), false);
});

test("Execute response validator accepts success and redirect errors only with valid fields", () => {
  assert.equal(isExecuteResponse({ ok: true, result: "PONG" }), true);
  assert.equal(isExecuteResponse({ ok: false, error: "NOT_LEADER", leader }), true);
  assert.equal(isExecuteResponse({ ok: false, error: 4 }), false);
  assert.equal(isExecuteResponse({ ok: false, error: "NOT_LEADER", leader: { port: -1 } }), false);
  assert.equal(isExecuteResponse({ ok: true }), false);
});

test("request-log response validates log entries and commit index", () => {
  assert.equal(isRequestLogResponse({ ok: true, result: { log: [entry], commitIndex: 1 } }), true);
  assert.equal(isRequestLogResponse({ ok: true, result: { log: [entry], commitIndex: 2 } }), true);
  assert.equal(isRequestLogResponse({ ok: true, result: { log: [{ ...entry, term: "2" }], commitIndex: 1 } }), false);
  assert.equal(isRequestLogResponse({ ok: true, result: { log: [], commitIndex: -1 } }), false);
});

test("compacted request-log response validates its absolute retained boundary", () => {
  assert.equal(isRequestLogResponse({ ok: true, result: {
    snapshotIndex: 3, snapshotTerm: 1, commitIndex: 4,
    log: [{ index: 4, term: 2, type: "noop" }],
  } }), true);
  for (const result of [
    { snapshotIndex: 3, snapshotTerm: 1, commitIndex: 2, log: [] },
    { snapshotIndex: 3, snapshotTerm: 1, commitIndex: 4, log: [{ index: 3, term: 2, type: "noop" }] },
    { snapshotIndex: 3, commitIndex: 3, log: [] },
  ]) assert.equal(isRequestLogResponse({ ok: true, result }), false);
});

test("cluster-change response validates optional phase and application errors", () => {
  assert.equal(isClusterChangeResponse({ ok: true, result: { phase: "joint" } }), true);
  assert.equal(isClusterChangeResponse({ ok: true, result: {} }), true);
  assert.equal(isClusterChangeResponse({ ok: true, result: { phase: "unknown" } }), false);
  assert.equal(isClusterChangeResponse({ ok: false, error: "NOT_LEADER", leader }), true);
});
