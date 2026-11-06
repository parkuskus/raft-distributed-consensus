import assert from "node:assert/strict";
import { test } from "node:test";
import { logAction } from "../src/raft/logger.ts";

test("logAction emits node address, time, role, and action in the shared format", () => {
  const lines: string[] = [];
  const originalLog = console.log;
  console.log = (line?: unknown) => lines.push(String(line));
  try {
    logAction({ id: "node-1", host: "10.0.0.1", port: 7001 }, "LEADER", "heartbeat ACKs: 3");
  } finally {
    console.log = originalLog;
  }

  assert.equal(lines.length, 1);
  assert.match(lines[0], /^\[10\.0\.0\.1:7001\] \[\d{2}:\d{2}:\d{2}\] \[LEADER\] heartbeat ACKs: 3$/);
});
