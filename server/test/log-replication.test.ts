import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { once } from "node:events";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { ExecuteRequest, NodeAddress } from "@raft/shared";
import { RaftNode } from "../src/raft/raft-node.ts";
import { createHttpServer } from "../src/http/server.ts";
import { loadState } from "../src/raft/state-store.ts";

type Member = { node: RaftNode; server?: Server };

async function reserveAddresses(count: number): Promise<NodeAddress[]> {
  const addresses: NodeAddress[] = [];
  for (let index = 0; index < count; index++) {
    const server = createServer().listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    assert(address && typeof address !== "string");
    addresses.push({ id: `node-${index + 1}`, host: "127.0.0.1", port: address.port });
    await new Promise((resolve) => server.close(resolve));
  }
  return addresses;
}

async function listen(node: RaftNode): Promise<Server> {
  const server = createHttpServer({
    appendEntries: (request) => node.handleAppendEntries(request),
    installSnapshot: (request) => node.handleInstallSnapshot(request),
    requestVote: (request) => node.handleRequestVote(request),
    execute: (request) => node.execute(request),
    requestLog: () => node.requestLog(),
    join: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
    add: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
    remove: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
  });
  server.listen(node.address.port, node.address.host);
  await once(server, "listening");
  return server;
}

async function close(member: Member) {
  member.node.stop();
  const server = member.server;
  member.server = undefined;
  if (!server) return;
  await new Promise((resolve) => {
    server.close(resolve);
    server.closeAllConnections();
  });
}

// Nodes are never start()ed, so no election timer fires; tests pick the Leader with startElection().
async function withCluster(count: number, run: (members: Member[], make: (index: number) => RaftNode, directory: string) => Promise<void>) {
  const addresses = await reserveAddresses(count);
  const directory = mkdtempSync(join(tmpdir(), "raft-replication-test-"));
  const make = (index: number) => new RaftNode({
    address: addresses[index],
    nodes: addresses,
    statePath: join(directory, `${addresses[index].id}.json`),
    heartbeatIntervalMs: 25,
    rpcTimeoutMs: 300,
    electionTimeoutMinMs: 900,
    electionTimeoutMaxMs: 1200,
  });
  const members: Member[] = addresses.map((_, index) => ({ node: make(index) }));
  try {
    for (const member of members) member.server = await listen(member.node);
    await run(members, make, directory);
  } finally {
    await Promise.all(members.map(close));
    rmSync(directory, { recursive: true, force: true });
  }
}

let seq = 0;
async function execute(node: RaftNode, command: string, args: string[], clientId = "client-a") {
  const response = await fetch(`http://${node.address.host}:${node.address.port}/client/execute`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ command, args, clientId, seq: ++seq }),
  });
  return response.json();
}

async function executeRequest(node: RaftNode, request: ExecuteRequest, signal?: AbortSignal) {
  const response = await fetch(`http://${node.address.host}:${node.address.port}/client/execute`, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(request), signal,
  });
  return response.json();
}

async function waitFor(predicate: () => boolean, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate() && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 10));
  assert.equal(predicate(), true, "condition did not become true before timeout");
}

const sameLogAs = (leader: RaftNode, node: RaftNode) =>
  JSON.stringify(node.log) === JSON.stringify(leader.log) && node.commitIndex === leader.commitIndex;

test("demo log replication: commands on the Leader replicate and apply on every node", async () => {
  await withCluster(4, async (members) => {
    const [leader, ...followers] = members.map((member) => member.node);
    assert.equal(await leader.startElection(), true);

    // D-L1
    assert.deepEqual(await execute(leader, "set", ["1", "A"]), { ok: true, result: "OK" });
    assert.deepEqual(await execute(leader, "append", ["1", "BC"]), { ok: true, result: "OK" });
    assert.deepEqual(await execute(leader, "set", ["2", "SI"]), { ok: true, result: "OK" });
    assert.deepEqual(await execute(leader, "append", ["2", "S"]), { ok: true, result: "OK" });
    assert.deepEqual(await execute(leader, "get", ["1"]), { ok: true, result: "ABC" });

    // D-L2: Followers refuse and point at the Leader.
    assert.deepEqual(await execute(followers[0], "get", ["1"]),
      { ok: false, error: "NOT_LEADER", leader: leader.address });

    // D-L3: two clients at nearly the same time.
    const results = await Promise.all([
      (async () => [await execute(leader, "set", ["ruby-chan", "choco-minto"], "tab-1"),
        await execute(leader, "append", ["ruby-chan", "-yori-mo-anata"], "tab-1")])(),
      (async () => [await execute(leader, "set", ["ayumu-chan", "strawberry-flavor"], "tab-2"),
        await execute(leader, "append", ["ayumu-chan", "-yori-mo-anata"], "tab-2")])(),
    ]);
    assert.ok(results.flat().every((result) => result.ok && result.result === "OK"));

    // D-L4 via the Leader, plus every Follower converges to the same log and store.
    assert.deepEqual(await execute(leader, "get", ["ruby-chan"]), { ok: true, result: "choco-minto-yori-mo-anata" });
    assert.deepEqual(await execute(leader, "get", ["ayumu-chan"]),
      { ok: true, result: "strawberry-flavor-yori-mo-anata" });
    await waitFor(() => followers.every((follower) => sameLogAs(leader, follower)));
    for (const follower of followers) assert.equal(follower.store.get("2"), "SIS");

    const log = await (await fetch(`http://${leader.address.host}:${leader.address.port}/client/request-log`)).json();
    assert.equal(log.ok, true);
    assert.equal(log.result.log[0].type, "noop");
    assert.equal(log.result.log.length, leader.log.length);
  });
});

test("demo election: new Leader keeps committed data and a restarted node catches up", async () => {
  await withCluster(4, async (members, make) => {
    assert.equal(await members[0].node.startElection(), true);
    await execute(members[0].node, "set", ["1", "ABC"]);
    await execute(members[0].node, "set", ["2", "SIS"]);
    await waitFor(() => members.every((member) => sameLogAs(members[0].node, member.node)));

    // D-E1/D-E2: the Leader dies and node-2 takes over.
    await close(members[0]);
    const leader = members[1].node;
    assert.equal(await leader.startElection(), true);

    // D-E3 (strlen is the alias used by the demo script)
    assert.deepEqual(await execute(leader, "strlen", ["1"]), { ok: true, result: 3 });
    assert.deepEqual(await execute(leader, "strlen", ["2"]), { ok: true, result: 3 });
    assert.deepEqual(await execute(leader, "del", ["1"]), { ok: true, result: "ABC" });
    await execute(leader, "append", ["2", "TE"]);
    await execute(leader, "append", ["2", "R"]);

    // D-E4..E6: node-1 comes back at the same address with its persisted state and catches up.
    members[0].node = make(0);
    members[0].server = await listen(members[0].node);
    await execute(leader, "set", ["3", ""]);
    await execute(leader, "append", ["3", "UwU"]);
    await execute(leader, "append", ["4", "Onii-Chan"]);
    await execute(leader, "append", ["4", "Daisuki"]);
    await waitFor(() => sameLogAs(leader, members[0].node));
    const revived = members[0].node.store;
    assert.deepEqual([revived.get("1"), revived.get("2"), revived.get("3"), revived.get("4")],
      ["", "SISTER", "UwU", "Onii-ChanDaisuki"]);
  });
});

test("restarted node rebuilds its in-memory store from the persisted committed log", async () => {
  await withCluster(3, async (members, make) => {
    assert.equal(await members[0].node.startElection(), true);
    await execute(members[0].node, "set", ["k", "v"]);
    await waitFor(() => members[2].node.commitIndex === members[0].node.commitIndex);
    await close(members[2]);

    const restarted = make(2);
    await restarted.start();
    restarted.stop();
    assert.equal(restarted.store.get("k"), "v");
  });
});

test("command is not executed without a majority ACK (R9)", async () => {
  await withCluster(4, async (members) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    await close(members[2]);
    await close(members[3]);

    assert.deepEqual(await execute(leader, "set", ["x", "1"]), { ok: false, error: "NO_QUORUM" });
    assert.equal(leader.store.get("x"), "");
    assert.equal(leader.log.at(-1)?.command, "set");
  });
});

test("retrying the same clientId/seq never applies the command twice", async () => {
  await withCluster(3, async (members) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    const request = { command: "append" as const, args: ["k", "x"], clientId: "retry", seq: 1 };
    assert.deepEqual(await leader.execute(request), { ok: true, result: "OK" });
    assert.deepEqual(await leader.execute(request), { ok: true, result: "OK" });
    assert.equal(leader.store.get("k"), "x");
  });
});

test("transaction is one committed entry and retains its result after failover and restart", async () => {
  await withCluster(3, async (members, make) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    const request: ExecuteRequest = { command: "transaction", clientId: "tx", seq: 1,
      operations: [{ command: "set", args: ["k", ""] }, { command: "append", args: ["k", "x"] },
        { command: "del", args: ["k"] }, { command: "append", args: ["k", "y"] }] };
    assert.deepEqual(await executeRequest(members[1].node, request),
      { ok: false, error: "NOT_LEADER", leader: leader.address });
    assert.deepEqual(await executeRequest(leader, request), { ok: true, result: ["OK", "OK", "x", "OK"] });
    assert.equal(leader.log.filter((entry) => entry.type === "transaction").length, 1);
    await waitFor(() => members.every((member) => sameLogAs(leader, member.node)));
    await close(members[0]);
    assert.equal(await members[1].node.startElection(), true);
    assert.deepEqual(await executeRequest(members[1].node, request), { ok: true, result: ["OK", "OK", "x", "OK"] });
    await close(members[2]);
    members[2].node = make(2);
    members[2].server = await listen(members[2].node);
    await members[2].node.start();
    await waitFor(() => sameLogAs(members[1].node, members[2].node));
    assert.equal(members[2].node.store.get("k"), "y");
    assert.deepEqual(await executeRequest(members[1].node, { ...request, operations: [{ command: "set", args: ["k", "bad"] }] }),
      { ok: false, error: "REQUEST_CONFLICT" });
    assert.equal(members[1].node.store.get("k"), "y");
  });
});

test("transaction without quorum remains unapplied and can be retried unchanged", async () => {
  await withCluster(4, async (members) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    await close(members[2]);
    await close(members[3]);
    const request: ExecuteRequest = { command: "transaction", clientId: "tx-no-quorum", seq: 1,
      operations: [{ command: "set", args: ["a", "1"] }, { command: "set", args: ["b", "2"] }] };
    assert.deepEqual(await executeRequest(leader, request), { ok: false, error: "NO_QUORUM" });
    assert.deepEqual([leader.store.get("a"), leader.store.get("b")], ["", ""]);
    members[2].server = await listen(members[2].node);
    assert.deepEqual(await executeRequest(leader, request), { ok: true, result: ["OK", "OK"] });
    assert.deepEqual([leader.store.get("a"), leader.store.get("b")], ["1", "2"]);
  });
});

test("invalid transaction is rejected before appending or changing the store", async () => {
  await withCluster(3, async (members) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    const before = leader.log.length;
    assert.deepEqual(await leader.execute({ command: "transaction", clientId: "bad", seq: 1,
      operations: [{ command: "set", args: ["k", "x"] }, { command: "get", args: ["k"] }] } as never),
    { ok: false, error: "BAD_REQUEST" });
    assert.equal(leader.log.length, before);
    assert.equal(leader.store.get("k"), "");
  });
});

test("offline follower installs a durable compacted prefix and retains transaction deduplication", async () => {
  await withCluster(3, async (members, make, directory) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    await close(members[2]);
    const tx: ExecuteRequest = { command: "transaction", clientId: "snap", seq: 1,
      operations: [{ command: "set", args: ["k", "a"] }, { command: "append", args: ["k", "b"] }] };
    assert.deepEqual(await executeRequest(leader, tx), { ok: true, result: ["OK", "OK"] });
    leader.compactCommitted();
    assert.equal(leader.log.length, 0);
    assert.equal(leader.nodes.length, 3);
    members[2].node = make(2);
    members[2].server = await listen(members[2].node);
    assert.deepEqual(await leader.ping(), { ok: true, result: "PONG" });
    await waitFor(() => members[2].node.commitIndex === leader.commitIndex, 5000);
    assert.equal(members[2].node.store.get("k"), "ab");
    const saved = loadState(join(directory, "node-1.json"));
    const stale = members[2].node.handleInstallSnapshot({ term: leader.currentTerm, leaderId: leader.address.id,
      snapshotIndex: saved.snapshotIndex!, snapshotTerm: saved.snapshotTerm!,
      snapshot: saved.snapshot!, snapshotConfiguration: saved.snapshotConfiguration!, initialNodes: saved.initialNodes! });
    assert.deepEqual(stale, { term: leader.currentTerm, accepted: false });
    await close(members[2]);
    members[2].node = make(2);
    members[2].server = await listen(members[2].node);
    await members[2].node.start();
    assert.equal(members[2].node.store.get("k"), "ab");
    await close(members[0]);
    assert.equal(await members[2].node.startElection(), true);
    assert.deepEqual(await executeRequest(members[2].node, tx), { ok: true, result: ["OK", "OK"] });
    assert.equal(members[2].node.store.get("k"), "ab");
  });
});

test("a compacted leader still rejects writes and reads without a voter quorum", async () => {
  await withCluster(3, async (members) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    assert.deepEqual(await execute(leader, "set", ["k", "before"]), { ok: true, result: "OK" });
    leader.compactCommitted();
    await close(members[1]);
    await close(members[2]);
    assert.deepEqual(await leader.requestLog(), { ok: false, error: "NO_QUORUM" });
    assert.deepEqual(await execute(leader, "set", ["k", "after"]), { ok: false, error: "NO_QUORUM" });
    assert.equal(leader.store.get("k"), "before");
  });
});

test("HTTP request_log rejects a partitioned Leader and redirects a Follower", async () => {
  await withCluster(4, async (members) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    await execute(leader, "set", ["k", "v"]);
    const readLog = async (node: RaftNode) =>
      (await fetch(`http://${node.address.host}:${node.address.port}/client/request-log`)).json();
    assert.equal((await readLog(leader)).ok, true);
    await close(members[2]);
    await close(members[3]);

    assert.deepEqual(await readLog(leader), { ok: false, error: "NO_QUORUM" });
    assert.deepEqual(await readLog(members[1].node), { ok: false, error: "NOT_LEADER", leader: leader.address });
  });
});

test("concurrent payloads for one clientId/seq execute only the first committed request", async () => {
  await withCluster(3, async (members) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    const request: ExecuteRequest = { command: "append", args: ["k", "x"], clientId: "concurrent", seq: 1 };
    const results = await Promise.all([
      leader.execute(request),
      leader.execute({ ...request, args: ["k", "y"] }),
    ]);

    assert.deepEqual(results, [{ ok: true, result: "OK" }, { ok: false, error: "REQUEST_CONFLICT" }]);
    assert.equal(leader.store.get("k"), "x");
    assert.deepEqual(await executeRequest(leader, request), { ok: true, result: "OK" });
    assert.equal(leader.store.get("k"), "x");
  });
});

test("an uncommitted request survives NO_QUORUM and restart and is applied once on retry", async () => {
  await withCluster(4, async (members, make) => {
    const original = members[0].node;
    assert.equal(await original.startElection(), true);
    await close(members[2]);
    await close(members[3]);
    const request: ExecuteRequest = { command: "append", args: ["k", "x"], clientId: "restart-retry", seq: 1 };
    assert.deepEqual(await executeRequest(original, request), { ok: false, error: "NO_QUORUM" });
    assert.equal(original.store.get("k"), "");
    assert.equal(original.log.at(-1)?.clientId, request.clientId);
    assert.ok(original.log.at(-1)!.index > original.commitIndex);
    await close(members[0]);

    const restarted = make(0);
    members[0].node = restarted;
    members[0].server = await listen(restarted);
    await restarted.start();
    assert.equal(restarted.store.get("k"), "");
    members[2].server = await listen(members[2].node);
    members[3].server = await listen(members[3].node);
    assert.equal(await restarted.startElection(), true);

    assert.deepEqual(await executeRequest(restarted, request), { ok: true, result: "OK" });
    assert.equal(restarted.store.get("k"), "x");
    assert.deepEqual(await executeRequest(restarted, request), { ok: true, result: "OK" });
    await waitFor(() => members.every((member) => sameLogAs(restarted, member.node)));
    assert.ok(members.every((member) => member.node.store.get("k") === "x"));
  });
});

test("a timed-out committed response is recovered after failover and persistent restart", async (context) => {
  await withCluster(4, async (members, make) => {
    const original = members[0].node;
    assert.equal(await original.startElection(), true);
    await execute(original, "set", ["k", "original"]);
    const request: ExecuteRequest = { command: "del", args: ["k"], clientId: "lost-response", seq: 1 };
    let release!: () => void;
    const heldResponse = new Promise<void>((resolve) => { release = resolve; });
    let committed = false;
    const executeOriginal = original.execute.bind(original);
    context.mock.method(original, "execute", async (incoming: ExecuteRequest) => {
      const result = await executeOriginal(incoming);
      if (incoming.clientId === request.clientId && incoming.seq === request.seq) {
        assert.deepEqual(result, { ok: true, result: "original" });
        committed = true;
        await heldResponse;
      }
      return result;
    });
    try {
      await Promise.all([
        assert.rejects(executeRequest(original, request, AbortSignal.timeout(1000)), { name: "TimeoutError" }),
        waitFor(() => committed),
      ]);
    } finally {
      release();
    }
    assert.equal(original.store.get("k"), "");
    await waitFor(() => members.every((member) => sameLogAs(original, member.node)));
    await close(members[0]);
    const leader = members[1].node;
    assert.equal(await leader.startElection(), true);
    assert.deepEqual(await executeRequest(leader, request), { ok: true, result: "original" });

    const restarted = make(0);
    members[0].node = restarted;
    members[0].server = await listen(restarted);
    await restarted.start();
    await waitFor(() => sameLogAs(leader, restarted));
    assert.equal(restarted.store.get("k"), "");
    assert.deepEqual(await executeRequest(leader, { ...request, command: "get" }),
      { ok: false, error: "REQUEST_CONFLICT" });
    assert.deepEqual(await executeRequest(leader, request), { ok: true, result: "original" });
    assert.equal(leader.store.get("k"), "");
  });
});
