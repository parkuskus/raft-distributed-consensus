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
