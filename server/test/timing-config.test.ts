import assert from "node:assert/strict";
import { test } from "node:test";
import { readTimingConfig } from "../src/timing-config.js";

test("timing config defaults to the team's agreed heartbeat and RPC timeouts", () => {
  assert.deepEqual(readTimingConfig({}), {
    heartbeatIntervalMs: 500,
    rpcTimeoutMs: 1000,
  });
});

test("timing config accepts positive integer environment overrides", () => {
  assert.deepEqual(readTimingConfig({
    RAFT_HEARTBEAT_INTERVAL_MS: "750",
    RAFT_RPC_TIMEOUT_MS: "1250",
  }), {
    heartbeatIntervalMs: 750,
    rpcTimeoutMs: 1250,
  });
});

test("timing config rejects non-positive or non-integer overrides", () => {
  for (const value of ["0", "-1", "1.5", "abc", "9007199254740992"]) {
    assert.throws(() => readTimingConfig({ RAFT_HEARTBEAT_INTERVAL_MS: value }), /RAFT_HEARTBEAT_INTERVAL_MS/);
  }
});
