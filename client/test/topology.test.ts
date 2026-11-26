import assert from "node:assert/strict";
import test from "node:test";
import { classifyProbe } from "../src/lib/topology";

test("a direct PONG confirms a Leader with quorum at probe time", () => {
  assert.deepEqual(classifyProbe({ ok: true, value: { ok: true, result: "PONG" } }),
    { kind: "leader", detail: "PONG · quorum confirmed" });
});

test("NOT_LEADER only supplies an observed leader hint", () => {
  const leader = { id: "node-2", host: "node-2", port: 7002 };
  assert.deepEqual(classifyProbe({ ok: true, value: { ok: false, error: "NOT_LEADER", leader } }),
    { kind: "not-leader", detail: "Leader hint: node-2", leaderHint: "node-2" });
  assert.deepEqual(classifyProbe({ ok: true, value: { ok: false, error: "NOT_LEADER", leader: null } }),
    { kind: "not-leader", detail: "Leader hint unavailable", leaderHint: undefined });
});

test("NO_QUORUM and transport failures do not claim a healthy Leader or a dead node", () => {
  assert.deepEqual(classifyProbe({ ok: true, value: { ok: false, error: "NO_QUORUM" } }),
    { kind: "no-quorum", detail: "Leader replied without quorum" });
  assert.deepEqual(classifyProbe({ ok: false, reason: "timeout" }),
    { kind: "failed", detail: "timeout" });
});

test("heartbeat age is shown from the node's own role: a Leader sends, a follower receives", async () => {
  const { formatHeartbeat } = await import("../src/lib/topology");
  const base = { address: { id: "node-1", host: "node-1", port: 7001 }, term: 3, leader: null, commitIndex: 0,
    lastApplied: 0, lastLogIndex: 0, snapshotIndex: 0, snapshotTerm: 0, configuration: { phase: "final" as const, voters: [] } };
  const now = 1_000_000;
  assert.equal(formatHeartbeat({ ...base, role: "LEADER", heartbeat: { direction: "sent", at: now - 250 } }, now), "Sent 250 ms ago");
  assert.equal(formatHeartbeat({ ...base, role: "FOLLOWER", heartbeat: { direction: "received", at: now - 1_500 } }, now), "Received 1.5 s ago");
  assert.equal(formatHeartbeat({ ...base, role: "FOLLOWER", heartbeat: { direction: "received", at: now - 125_000 } }, now), "Received 2 min ago");
  assert.equal(formatHeartbeat({ ...base, role: "FOLLOWER", heartbeat: null }, now), "Waiting for Leader");
  assert.equal(formatHeartbeat({ ...base, role: "LEADER", heartbeat: null }, now), "Waiting to send");
  assert.equal(formatHeartbeat(null, now), "Status unavailable");
  // A clock running slightly ahead on the server must not show a negative age.
  assert.equal(formatHeartbeat({ ...base, role: "FOLLOWER", heartbeat: { direction: "received", at: now + 40 } }, now), "Received 0 ms ago");
});
