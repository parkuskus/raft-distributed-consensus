import assert from "node:assert/strict";
import { test } from "node:test";
import { readTimingConfig } from "../src/timing-config.js";

test("timing config defaults to the team's agreed heartbeat, RPC, and election timeouts", () => {
  assert.deepEqual(readTimingConfig({}), {
    heartbeatIntervalMs: 500,
    rpcTimeoutMs: 1000,
    electionTimeoutMinMs: 2000,
    electionTimeoutMaxMs: 4000,
  });
});

test("timing config accepts positive integer environment overrides", () => {
  assert.deepEqual(readTimingConfig({
    RAFT_HEARTBEAT_INTERVAL_MS: "750",
    RAFT_RPC_TIMEOUT_MS: "1250",
    RAFT_ELECTION_TIMEOUT_MIN_MS: "3000",
    RAFT_ELECTION_TIMEOUT_MAX_MS: "6000",
  }), {
    heartbeatIntervalMs: 750,
    rpcTimeoutMs: 1250,
    electionTimeoutMinMs: 3000,
    electionTimeoutMaxMs: 6000,
  });
});

test("timing config rejects non-positive or non-integer overrides", () => {
  for (const value of ["0", "-1", "1.5", "abc", "9007199254740992"]) {
    assert.throws(() => readTimingConfig({ RAFT_HEARTBEAT_INTERVAL_MS: value }), /RAFT_HEARTBEAT_INTERVAL_MS/);
    assert.throws(() => readTimingConfig({ RAFT_ELECTION_TIMEOUT_MIN_MS: value }), /RAFT_ELECTION_TIMEOUT_MIN_MS/);
  }
});

test("timing config rejects an inverted election timeout range", () => {
  assert.throws(() => readTimingConfig({
    RAFT_ELECTION_TIMEOUT_MIN_MS: "5000",
    RAFT_ELECTION_TIMEOUT_MAX_MS: "4000",
  }), /must not exceed/);
});

test("timing config requires the election timeout to exceed the heartbeat interval", () => {
  assert.throws(() => readTimingConfig({
    RAFT_HEARTBEAT_INTERVAL_MS: "2000",
    RAFT_ELECTION_TIMEOUT_MIN_MS: "2000",
  }), /greater than RAFT_HEARTBEAT_INTERVAL_MS/);
});
