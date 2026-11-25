import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { isClusterConfiguration, isLogEntry, type ClusterConfiguration, type LogEntry } from "@raft/shared";
import { configurationFromLog, configurationHasQuorum, validConfigurationHistory } from "../src/raft/configuration.ts";
import { nextCommitIndex } from "../src/raft/replication.ts";
import { loadState, saveState } from "../src/raft/state-store.ts";

const [a, b, c, d, e] = ["a", "b", "c", "d", "e"].map((id, index) => ({ id, host: "127.0.0.1", port: 7001 + index }));
const oldVoters = [a, b, c];
const newVoters = [c, d, e];
const joint: ClusterConfiguration = { phase: "joint", oldVoters, newVoters };
const final: ClusterConfiguration = { phase: "final", voters: newVoters };
const log: LogEntry[] = [
  { index: 1, term: 2, type: "config", config: joint },
  { index: 2, term: 2, type: "config", config: final },
];

test("joint quorum requires a separate majority on both sides, counting overlapping voters on each", () => {
  assert.equal(configurationHasQuorum(["a", "b", "c"], joint), false);
  assert.equal(configurationHasQuorum(["c", "d", "e"], joint), false);
  assert.equal(configurationHasQuorum(["a", "c", "d"], joint), true);
  assert.equal(configurationHasQuorum(["a", "b", "d", "e"], joint), true);
  assert.equal(configurationHasQuorum(["a", "a", "d", "outsider"], joint), false);
});

test("joint rules apply immediately and stay active until the final entry commits", () => {
  assert.deepEqual(configurationFromLog(oldVoters, log.slice(0, 1), 0), joint);
  assert.deepEqual(configurationFromLog(oldVoters, log, 1), joint);
  assert.deepEqual(configurationFromLog(oldVoters, log, 2), final);
  assert.deepEqual(configurationFromLog(oldVoters, [], 0), { phase: "final", voters: oldVoters });
});

test("snapshot joint configuration keeps both quorums while final suffix is pending", () => {
  const suffix = [{ ...log[1], index: 11 }];
  assert.equal(validConfigurationHistory(oldVoters, suffix, 10, joint), true);
  assert.deepEqual(configurationFromLog(oldVoters, suffix, 10, joint), joint);
  assert.deepEqual(configurationFromLog(oldVoters, suffix, 11, joint), final);
  assert.equal(configurationHasQuorum(["a", "b", "c"], configurationFromLog(oldVoters, suffix, 10, joint)), false);
  assert.equal(nextCommitIndex(suffix, 10, 2, ["a", "b", "c", "d", "e"],
    (id) => ["a", "b", "c"].includes(id) ? 11 : 10,
    (ids) => configurationHasQuorum(ids, joint), 10), 10);
});

test("replication cannot commit with ACKs from only one side of joint consensus", () => {
  const voters = ["a", "b", "c", "d", "e"];
  const quorum = (ids: Iterable<string>) => configurationHasQuorum(ids, joint);
  assert.equal(nextCommitIndex(log, 0, 2, voters, (id) => ["a", "b", "c"].includes(id) ? 2 : 0, quorum), 0);
  assert.equal(nextCommitIndex(log, 0, 2, voters, (id) => ["a", "c", "d"].includes(id) ? 2 : 0, quorum), 2);
});

test("configuration history rejects skipped phases, overlapping transitions, and inconsistent old voters", () => {
  assert.equal(validConfigurationHistory(oldVoters, log, 0), true);
  assert.equal(validConfigurationHistory(oldVoters, [log[1]], 0), false);
  assert.equal(validConfigurationHistory(oldVoters, [log[0], { ...log[0], index: 2 }], 0), false);
  assert.equal(validConfigurationHistory([a, b], log, 0), false);
  const next: LogEntry = { index: 3, term: 2, type: "config", config: { phase: "joint", oldVoters: newVoters, newVoters: [c, d] } };
  assert.equal(validConfigurationHistory(oldVoters, [...log, next], 1), false);
  assert.equal(validConfigurationHistory(oldVoters, [...log, next], 2), true);
});

test("configuration validation rejects empty/duplicate voters and identity rebinding", () => {
  assert.equal(isClusterConfiguration({ phase: "final", voters: [] }), false);
  assert.equal(isClusterConfiguration({ phase: "final", voters: [a, a] }), false);
  assert.equal(isClusterConfiguration({ ...joint, newVoters: [{ ...a, port: 8000 }] }), false);
  assert.equal(isLogEntry({ index: 1, term: 1, type: "config" }), false);
  assert.equal(isLogEntry(log[0]), true);
});

test("persistent state preserves bootstrap voters, learner admission, and an unfinished transition", () => {
  const directory = mkdtempSync(join(tmpdir(), "raft-config-state-"));
  try {
    const path = join(directory, "state.json");
    saveState(path, { currentTerm: 2, votedFor: null, log, commitIndex: 1,
      initialNodes: oldVoters, learner: true, admissionIndex: 3, admissionTerm: 2 });
    const state = loadState(path);
    assert.deepEqual(configurationFromLog(state.initialNodes!, state.log, state.commitIndex), joint);
    assert.equal(state.learner, true);
    assert.equal(state.admissionIndex, 3);
    assert.equal(state.admissionTerm, 2);
    assert.throws(() => saveState(path, { ...state, admissionTerm: 3 }), /Invalid Raft state/);
    assert.throws(() => saveState(path, { ...state, admissionIndex: undefined }), /Invalid Raft state/);
    assert.throws(() => saveState(path, { ...state, log: [log[1]] }), /Invalid Raft state/);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
