import assert from "node:assert/strict";
import { promises as dnsPromises } from "node:dns";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { AppendEntriesRequest, AppendEntriesResponse, NodeAddress } from "@raft/shared";
import { RaftNode } from "../src/raft/raft-node.ts";
import { loadState } from "../src/raft/state-store.ts";

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((settle) => { resolve = settle; });
  return { promise, resolve };
}

const tick = () => new Promise<void>((resolve) => setImmediate(resolve));
const ack = (request: AppendEntriesRequest): AppendEntriesResponse => ({
  term: request.term, success: true, matchIndex: request.prevLogIndex + request.entries.length,
});

function fixture(context: TestContext, size = 4) {
  const directory = mkdtempSync(join(tmpdir(), "raft-read-barrier-"));
  const statePath = join(directory, "node-1.json");
  const nodes: NodeAddress[] = Array.from({ length: size }, (_, index) => ({
    id: `node-${index + 1}`, host: `node-${index + 1}`, port: 7001 + index,
  }));
  const node = new RaftNode({
    address: nodes[0], nodes, statePath, heartbeatIntervalMs: 50,
    electionTimeoutMinMs: 150, electionTimeoutMaxMs: 300,
  });
  let append: (request: AppendEntriesRequest) => AppendEntriesResponse | Promise<AppendEntriesResponse> = ack;
  const requests: AppendEntriesRequest[] = [];
  context.mock.method(dnsPromises, "lookup", async () => ({ address: "127.0.0.1", family: 4 }));
  context.mock.method(globalThis, "fetch", async (input: string, init: RequestInit) => {
    const url = new URL(input);
    const request = JSON.parse(String(init.body));
    if (url.pathname === "/raft/request-vote") return Response.json({ term: request.term, voteGranted: true });
    assert.equal(url.pathname, "/raft/append-entries");
    requests.push(request);
    return Response.json(await append(request));
  });
  context.after(async () => {
    node.stop();
    await tick();
    rmSync(directory, { recursive: true, force: true });
  });
  return {
    node, statePath, requests,
    setAppend(handler: typeof append) { append = handler; },
    async ready() {
      assert.equal(await node.startElection(), true);
      assert.deepEqual(await node.execute({ command: "set", args: ["k", "v"], clientId: "seed", seq: 1 }),
        { ok: true, result: "OK" });
      node.stopHeartbeat();
      await tick();
      requests.length = 0;
    },
  };
}

test("request_log requires fresh quorum even when previous replication reached every voter", async (context) => {
  const { node, ready, setAppend } = fixture(context);
  await ready();
  setAppend(() => { throw new TypeError("partitioned"); });

  assert.deepEqual(await node.requestLog(), { ok: false, error: "NO_QUORUM" });
});

test("request_log sends current-term empty heartbeats and returns committed and pending entries", async (context) => {
  const { node, ready, requests, setAppend } = fixture(context);
  await ready();
  setAppend(() => { throw new TypeError("partitioned"); });
  assert.deepEqual(await node.execute({ command: "append", args: ["k", "pending"], clientId: "writer", seq: 1 }),
    { ok: false, error: "NO_QUORUM" });
  requests.length = 0;
  setAppend(ack);
  const length = node.log.length;
  const commitIndex = node.commitIndex;

  const result = await node.requestLog();

  assert.equal(result.ok, true);
  if (!result.ok) return;
  assert.equal(result.result.commitIndex, commitIndex);
  assert.deepEqual(result.result.log, node.log);
  assert.ok(result.result.log.some((entry) => entry.index > result.result.commitIndex));
  assert.equal(node.store.get("k"), "v");
  assert.equal(node.log.length, length);
  assert.equal(requests.length, 3);
  assert.ok(requests.every((request) => request.term === node.currentTerm && request.entries.length === 0));
});

for (const response of ["stale-term", "log-mismatch"] as const) {
  test(`request_log does not count ${response} responses as quorum ACKs`, async (context) => {
    const { node, ready, setAppend } = fixture(context);
    await ready();
    setAppend((request) => ({
      term: response === "stale-term" ? request.term - 1 : request.term,
      success: response !== "log-mismatch", matchIndex: 0,
    }));

    assert.deepEqual(await node.requestLog(), { ok: false, error: "NO_QUORUM" });
  });
}

test("concurrent request_log calls wait for the current-term noop before their own quorum rounds", async (context) => {
  const { node, setAppend, requests } = fixture(context);
  const gate = deferred();
  setAppend(async (request) => {
    if (request.entries.length > 0) await gate.promise;
    return ack(request);
  });
  assert.equal(await node.startElection(), true);
  node.stopHeartbeat();
  assert.equal(node.commitIndex, 0);
  let settled = 0;
  const reads = [node.requestLog(), node.requestLog()].map((read) => read.then((result) => { settled++; return result; }));
  await tick();
  const settledBeforeCommit = settled;
  gate.resolve();
  const results = await Promise.all(reads);

  assert.equal(settledBeforeCommit, 0);
  assert.ok(results.every((result) => result.ok && result.result.commitIndex >= 1));
  assert.equal(node.log.length, 1);
  assert.equal(requests.filter((request) => request.entries.length === 0).length, 6);
});

test("heartbeat ACKs cannot replace a committed current-term entry", async (context) => {
  const { node, setAppend, requests } = fixture(context);
  setAppend((request) => ({ ...ack(request), success: request.entries.length === 0, matchIndex: 0 }));
  assert.equal(await node.startElection(), true);
  node.stopHeartbeat();

  assert.deepEqual(await node.requestLog(), { ok: false, error: "NO_QUORUM" });
  assert.equal(node.commitIndex, 0);
  assert.equal(requests.filter((request) => request.entries.length === 0).length, 0);
});

test("all reads waiting for the same noop are released immediately when the Leader steps down", async (context) => {
  const { node, setAppend } = fixture(context);
  const gate = deferred();
  setAppend(async (request) => { await gate.promise; return ack(request); });
  assert.equal(await node.startElection(), true);
  node.stopHeartbeat();
  let settled = 0;
  const reads = [node.requestLog(), node.requestLog()].map((read) => read.then((result) => { settled++; return result; }));
  node.handleAppendEntries({
    term: 2, leaderId: "node-2", prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0,
  });
  await tick();
  const settledAfterStepDown = settled;
  gate.resolve();
  const results = await Promise.all(reads);

  assert.equal(settledAfterStepDown, 2);
  assert.ok(results.every((result) => !result.ok && result.error === "NOT_LEADER"));
});

for (const winAnotherTerm of [false, true]) {
  test(`an in-flight read cannot succeed after ${winAnotherTerm ? "winning a different term" : "stepping down"}`,
    async (context) => {
      const { node, ready, setAppend } = fixture(context);
      await ready();
      const gate = deferred();
      setAppend(async (request) => {
        if (request.term === 1 && request.entries.length === 0) await gate.promise;
        return ack(request);
      });
      const read = node.requestLog();
      await tick();
      node.handleAppendEntries({
        term: 2, leaderId: "node-2", prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0,
      });
      if (winAnotherTerm) {
        assert.equal(await node.startElection(), true);
        node.stopHeartbeat();
      }
      gate.resolve();

      const result = await read;
      assert.equal(result.ok, false);
      if (!result.ok) assert.equal(result.error, "NOT_LEADER");
    });
}

test("a higher-term read heartbeat response persists the term and rejects the read", async (context) => {
  const { node, ready, setAppend, statePath } = fixture(context);
  await ready();
  setAppend((request) => ({ term: request.term + 1, success: false, matchIndex: 0 }));

  assert.deepEqual(await node.requestLog(), { ok: false, error: "NOT_LEADER", leader: null });
  assert.equal(node.role, "FOLLOWER");
  assert.equal(loadState(statePath).currentTerm, 2);
  assert.equal(loadState(statePath).votedFor, null);
});

test("a single voter satisfies the read barrier without adding another log entry", async (context) => {
  const { node } = fixture(context, 1);
  assert.equal(await node.startElection(), true);

  const result = await node.requestLog();

  assert.equal(result.ok, true);
  if (result.ok) assert.deepEqual(result.result, { log: node.log, commitIndex: 1, snapshotIndex: 0, snapshotTerm: 0 });
  assert.equal(node.log.length, 1);
});

test("automatic compaction retains an absolute boundary after 256 applied entries and restart", async (context) => {
  const { node, statePath } = fixture(context, 1);
  assert.equal(await node.startElection(), true);
  for (let seq = 1; seq <= 255; seq++) {
    assert.deepEqual(await node.execute({ command: "set", args: ["key", String(seq)], clientId: "compact", seq }),
      { ok: true, result: "OK" });
  }
  assert.equal(node.snapshotIndex, 256);
  assert.equal(node.log.length, 0);
  const disk = loadState(statePath);
  assert.equal(disk.snapshotIndex, 256);
  assert.deepEqual(disk.snapshot?.values, [["key", "255"]]);
  const result = await node.requestLog();
  assert.equal(result.ok, true);
  if (result.ok) assert.deepEqual(result.result,
    { log: [], commitIndex: 256, snapshotIndex: 256, snapshotTerm: 1 });
  node.stop();
  const recovered = new RaftNode({ address: node.address, nodes: [node.address], statePath });
  context.after(() => recovered.stop());
  await recovered.start();
  assert.equal(recovered.store.get("key"), "255");
  assert.equal(recovered.snapshotIndex, 256);
  assert.equal(await recovered.startElection(), true);
  assert.deepEqual(await recovered.execute({ command: "set", args: ["key", "bad"], clientId: "compact", seq: 255 }),
    { ok: false, error: "REQUEST_CONFLICT" });
  assert.equal(recovered.store.get("key"), "255");
});
