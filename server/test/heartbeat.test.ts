import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { once } from "node:events";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawnSync } from "node:child_process";
import { test } from "node:test";
import type { AppendEntriesRequest, ExecuteRequest, NodeAddress } from "@raft/shared";
import { RaftNode } from "../src/raft/raft-node.ts";
import { createHttpServer, type HttpHandlers } from "../src/http/server.ts";
import { loadState, saveState } from "../src/raft/state-store.ts";

async function reserveAddresses(count: number): Promise<NodeAddress[]> {
  const addresses: NodeAddress[] = [];
  for (let index = 0; index < count; index++) {
    const server = createServer();
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    assert(address && typeof address !== "string");
    addresses.push({ id: `node-${index + 1}`, host: "127.0.0.1", port: address.port });
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
  return addresses;
}

// Heartbeat/election assertions must tolerate parallel test files doing synchronous fsync.
function makeNode(address: NodeAddress, nodes: NodeAddress[], directory: string, rpcTimeoutMs = 250) {
  return new RaftNode({
    address,
    nodes,
    statePath: join(directory, `${address.id}.json`),
    heartbeatIntervalMs: 25,
    rpcTimeoutMs,
  });
}

function handlersFor(node: RaftNode): HttpHandlers {
  return {
    appendEntries: (request) => node.handleAppendEntries(request),
    requestVote: (request) => node.handleRequestVote(request),
    execute: (request) => node.execute(request),
    requestLog: () => node.requestLog(),
    join: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
    add: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
    remove: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
  };
}

async function listenNode(node: RaftNode): Promise<Server> {
  const server = createHttpServer(handlersFor(node));
  server.listen(node.address.port, node.address.host);
  await once(server, "listening");
  return server;
}

// Answers each path with a fixed body; unlisted paths never respond.
async function listenRoutes(address: NodeAddress, routes: Record<string, unknown>): Promise<Server> {
  const server = createServer((request, response) => {
    if (!request.url || !(request.url in routes)) return;
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify(routes[request.url]));
  });
  server.listen(address.port, address.host);
  await once(server, "listening");
  return server;
}

async function closeServers(servers: Server[]) {
  await Promise.all(servers.map((server) => new Promise<void>((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
    server.closeAllConnections();
  })));
}

async function elect(node: RaftNode) {
  assert.equal(await node.startElection(), true, `${node.address.id} did not win the election`);
}

const grantVote = (term: number) => ({ term, voteGranted: true });

function withTempDirectory() {
  const directory = mkdtempSync(join(tmpdir(), "raft-heartbeat-test-"));
  return { directory, cleanup: () => rmSync(directory, { recursive: true, force: true }) };
}

function heartbeat(leader: NodeAddress, term: number): AppendEntriesRequest {
  return {
    term,
    leaderId: leader.id,
    prevLogIndex: 0,
    prevLogTerm: 0,
    entries: [],
    leaderCommit: 0,
  };
}

async function waitFor(predicate: () => boolean) {
  const deadline = Date.now() + 500;
  while (!predicate() && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.equal(predicate(), true, "condition did not become true before timeout");
}

test("every configured node starts as a Follower with an unknown Leader", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  try {
    const nodes = addresses.map((address) => new RaftNode({
      address,
      nodes: addresses,
      statePath: join(directory, `${address.id}.json`),
    }));

    for (const node of nodes) {
      assert.equal(node.role, "FOLLOWER");
      assert.equal(node.leaderAddress, null);
    }
    assert.equal(nodes[0].heartbeatIntervalMs, 500);
    assert.equal(nodes[0].rpcTimeoutMs, 1000);
    assert.equal(nodes[0].electionTimeoutMinMs, 2000);
    assert.equal(nodes[0].electionTimeoutMaxMs, 4000);
  } finally {
    cleanup();
  }
});

test("accepted empty heartbeat ACK refreshes follower time and Leader identity", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  try {
    const follower = makeNode(addresses[1], addresses, directory);
    assert.equal(follower.lastHeartbeatAt, null);

    const first = follower.handleAppendEntries(heartbeat(addresses[0], 0));
    assert.deepEqual(first, { term: 0, success: true, matchIndex: 0 });
    const firstTime = follower.lastHeartbeatAt;
    await new Promise((resolve) => setTimeout(resolve, 5));

    const second = follower.handleAppendEntries(heartbeat(addresses[0], 0));

    assert.equal(second.success, true);
    assert.ok(follower.lastHeartbeatAt! > firstTime!);
    assert.deepEqual(follower.leaderAddress, addresses[0]);
  } finally {
    cleanup();
  }
});

test("heartbeat from any configured Leader is accepted and updates the known Leader", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  try {
    const follower = makeNode(addresses[1], addresses, directory);

    const response = follower.handleAppendEntries(heartbeat(addresses[2], 1));

    assert.deepEqual(response, { term: 1, success: true, matchIndex: 0 });
    assert.ok(follower.lastHeartbeatAt !== null);
    assert.deepEqual(follower.leaderAddress, addresses[2]);
    assert.equal(follower.currentTerm, 1);
  } finally {
    cleanup();
  }
});

test("stale-term heartbeat is rejected and does not refresh liveness", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  try {
    const statePath = join(directory, "node-2.json");
    saveState(statePath, { currentTerm: 4, votedFor: "node-3", log: [], commitIndex: 0 });
    const follower = new RaftNode({ address: addresses[1], nodes: addresses, statePath });

    const response = follower.handleAppendEntries(heartbeat(addresses[0], 3));

    assert.deepEqual(response, { term: 4, success: false, matchIndex: 0 });
    assert.equal(follower.lastHeartbeatAt, null);
    assert.equal(loadState(statePath).currentTerm, 4);
    assert.equal(loadState(statePath).votedFor, "node-3");
  } finally {
    cleanup();
  }
});

test("AppendEntries whose prevLogIndex is beyond the Follower log is rejected with a hint", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  try {
    const follower = makeNode(addresses[1], addresses, directory);
    const request = heartbeat(addresses[0], 1);
    request.prevLogIndex = 3;
    request.prevLogTerm = 1;
    request.entries = [{ index: 4, term: 1, type: "noop" }];

    const response = follower.handleAppendEntries(request);

    assert.deepEqual(response, { term: 1, success: false, matchIndex: 0 });
    assert.equal(follower.lastHeartbeatAt, null);
    assert.equal(follower.log.length, 0);
  } finally {
    cleanup();
  }
});

test("higher-term heartbeat persists the term and clears the previous vote before ACK", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  try {
    const statePath = join(directory, "node-2.json");
    saveState(statePath, { currentTerm: 1, votedFor: "node-3", log: [], commitIndex: 0 });
    const follower = new RaftNode({ address: addresses[1], nodes: addresses, statePath });

    const response = follower.handleAppendEntries(heartbeat(addresses[0], 2));

    assert.deepEqual(response, { term: 2, success: true, matchIndex: 0 });
    assert.equal(follower.currentTerm, 2);
    assert.deepEqual(loadState(statePath), {
      currentTerm: 2,
      votedFor: null,
      log: [],
      commitIndex: 0,
    });
  } finally {
    cleanup();
  }
});

test("higher-term AppendEntries persists term even when it cannot be accepted", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  try {
    const statePath = join(directory, "node-2.json");
    saveState(statePath, { currentTerm: 1, votedFor: "node-3", log: [], commitIndex: 0 });
    const follower = new RaftNode({ address: addresses[1], nodes: addresses, statePath });
    const request = heartbeat(addresses[0], 2);
    request.prevLogIndex = 5;
    request.prevLogTerm = 2;

    const response = follower.handleAppendEntries(request);

    assert.deepEqual(response, { term: 2, success: false, matchIndex: 0 });
    assert.equal(follower.currentTerm, 2);
    assert.equal(loadState(statePath).votedFor, null);
  } finally {
    cleanup();
  }
});

test("failed persistence prevents ACKing a higher-term heartbeat", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  try {
    const stateDirectory = join(directory, "state");
    const statePath = join(stateDirectory, "node-2.json");
    mkdirSync(stateDirectory);
    saveState(statePath, { currentTerm: 1, votedFor: null, log: [], commitIndex: 0 });
    const follower = new RaftNode({ address: addresses[1], nodes: addresses, statePath });
    rmSync(stateDirectory, { recursive: true });
    writeFileSync(stateDirectory, "blocks directory creation");

    assert.throws(() => follower.handleAppendEntries(heartbeat(addresses[0], 2)));
    assert.equal(follower.currentTerm, 1);
    assert.equal(follower.lastHeartbeatAt, null);
  } finally {
    cleanup();
  }
});

test("elected Leader heartbeat lifecycle refreshes connected Followers", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  const nodes = addresses.map((address) => makeNode(address, addresses, directory));
  const servers: Server[] = [];
  try {
    servers.push(await listenNode(nodes[1]), await listenNode(nodes[2]));
    await elect(nodes[0]);
    await waitFor(() => nodes[1].lastHeartbeatAt !== null && nodes[2].lastHeartbeatAt !== null);
    nodes[0].stopHeartbeat();
    await new Promise((resolve) => setTimeout(resolve, 75));
    assert.equal(nodes[1].leaderAddress?.id, addresses[0].id);
    assert.equal(nodes[2].leaderAddress?.id, addresses[0].id);
  } finally {
    nodes.forEach((node) => node.stop());
    await closeServers(servers);
    cleanup();
  }
});

test("stopHeartbeat prevents further periodic heartbeat delivery", async () => {
  const addresses = await reserveAddresses(2);
  const { directory, cleanup } = withTempDirectory();
  const leader = makeNode(addresses[0], addresses, directory);
  const follower = makeNode(addresses[1], addresses, directory);
  const servers: Server[] = [];
  try {
    servers.push(await listenNode(follower));
    await elect(leader);
    await waitFor(() => follower.lastHeartbeatAt !== null);
    await new Promise((resolve) => setTimeout(resolve, 10));
    leader.stopHeartbeat();
    await new Promise((resolve) => setTimeout(resolve, 75));
    const lastHeartbeatAt = follower.lastHeartbeatAt;
    await new Promise((resolve) => setTimeout(resolve, 75));

    assert.equal(follower.lastHeartbeatAt, lastHeartbeatAt);
  } finally {
    leader.stop();
    await closeServers(servers);
    cleanup();
  }
});

test("Leader ping succeeds with a fresh quorum of three out of four voters", async () => {
  const addresses = await reserveAddresses(4);
  const { directory, cleanup } = withTempDirectory();
  // This checks quorum membership, not latency under concurrent filesystem-heavy test files.
  const nodes = addresses.map((address) => makeNode(address, addresses, directory, 250));
  const servers: Server[] = [];
  try {
    servers.push(await listenNode(nodes[1]), await listenNode(nodes[2]));
    await elect(nodes[0]);

    assert.deepEqual(await nodes[0].ping(), { ok: true, result: "PONG" });
    assert.ok(nodes[1].lastHeartbeatAt !== null);
    assert.ok(nodes[2].lastHeartbeatAt !== null);
    const state = loadState(join(directory, "node-1.json"));
    assert.equal(state.currentTerm, 1);
    assert.equal(state.votedFor, "node-1");
    assert.deepEqual(state.log, [{ index: 1, term: 1, type: "noop" }]);
  } finally {
    nodes.forEach((node) => node.stop());
    await closeServers(servers);
    cleanup();
  }
});

test("higher-term peer response steps down the Leader and persists the term", async () => {
  const addresses = await reserveAddresses(4);
  const { directory, cleanup } = withTempDirectory();
  const nodes = addresses.map((address) => makeNode(address, addresses, directory, 250));
  const servers: Server[] = [];
  try {
    servers.push(await listenNode(nodes[1]));
    servers.push(await listenRoutes(addresses[2], {
      "/raft/request-vote": grantVote(1),
      "/raft/append-entries": { term: 2, success: false, matchIndex: 0 },
    }));
    await elect(nodes[0]);

    assert.deepEqual(await nodes[0].ping(), {
      ok: false,
      error: "NOT_LEADER",
      leader: null,
    });
    assert.equal(nodes[0].role, "FOLLOWER");
    assert.equal(nodes[0].currentTerm, 2);
    assert.equal(loadState(join(directory, "node-1.json")).currentTerm, 2);
  } finally {
    nodes.forEach((node) => node.stop());
    await closeServers(servers);
    cleanup();
  }
});

test("former Leader restarts as a Follower with its persisted term and vote", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  const nodes = addresses.map((address) => makeNode(address, addresses, directory, 250));
  const servers: Server[] = [];
  try {
    servers.push(await listenNode(nodes[1]));
    await elect(nodes[0]);
    nodes[0].stop();

    const restarted = makeNode(addresses[0], addresses, directory);

    assert.equal(restarted.currentTerm, 1);
    assert.equal(restarted.votedFor, "node-1");
    assert.equal(restarted.role, "FOLLOWER");
    assert.deepEqual(await restarted.ping(), {
      ok: false,
      error: "NOT_LEADER",
      leader: null,
    });
  } finally {
    nodes.forEach((node) => node.stop());
    await closeServers(servers);
    cleanup();
  }
});

test("cluster startup rejects duplicate host/port voter endpoints", () => {
  const { directory, cleanup } = withTempDirectory();
  try {
    const configPath = join(directory, "cluster.json");
    const address = { id: "node-1", host: "127.0.0.1", port: 7001 };
    writeFileSync(configPath, JSON.stringify({ nodes: [address, { ...address, id: "node-2" }] }));
    const result = spawnSync(process.execPath, [
      "node_modules/tsx/dist/cli.mjs",
      "server/src/main.ts",
    ], {
      cwd: join(process.cwd(), ".."),
      env: { ...process.env, RAFT_CLUSTER_CONFIG: configPath },
      encoding: "utf8",
      timeout: 3000,
    });

    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /Invalid cluster config/);
  } finally {
    cleanup();
  }
});

test("Leader ping returns NO_QUORUM when only two of four voters respond", async () => {
  const addresses = await reserveAddresses(4);
  const { directory, cleanup } = withTempDirectory();
  const nodes = addresses.map((address) => makeNode(address, addresses, directory, 250));
  const servers: Server[] = [];
  try {
    servers.push(await listenNode(nodes[1]));
    // Third voter grants its vote, then stops answering heartbeats.
    servers.push(await listenRoutes(addresses[2], { "/raft/request-vote": grantVote(1) }));
    await elect(nodes[0]);

    assert.deepEqual(await nodes[0].ping(), { ok: false, error: "NO_QUORUM" });
  } finally {
    nodes.forEach((node) => node.stop());
    await closeServers(servers);
    cleanup();
  }
});

test("execute returns NOT_LEADER with the known Leader address on Followers", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  try {
    const follower = makeNode(addresses[1], addresses, directory);
    const request: ExecuteRequest = { command: "ping", args: [], clientId: "client-a", seq: 1 };

    assert.deepEqual(await follower.execute(request), { ok: false, error: "NOT_LEADER", leader: null });
    assert.deepEqual(await follower.requestLog(), { ok: false, error: "NOT_LEADER", leader: null });
    follower.handleAppendEntries(heartbeat(addresses[0], 1));

    assert.deepEqual(await follower.requestLog(), { ok: false, error: "NOT_LEADER", leader: addresses[0] });
    assert.deepEqual(await follower.execute(request), {
      ok: false,
      error: "NOT_LEADER",
      leader: addresses[0],
    });
  } finally {
    cleanup();
  }
});

test("HTTP execute returns PONG only from the elected Leader and redirects Followers", async () => {
  const addresses = await reserveAddresses(3);
  const { directory, cleanup } = withTempDirectory();
  const nodes = addresses.map((address) => makeNode(address, addresses, directory));
  const servers: Server[] = [];
  try {
    for (const node of nodes) servers.push(await listenNode(node));
    await elect(nodes[0]);
    await waitFor(() => nodes[1].leaderAddress?.id === addresses[0].id);
    const request: ExecuteRequest = { command: "ping", args: [], clientId: "client-a", seq: 1 };
    const leaderResponse = await fetch(`http://${addresses[0].host}:${addresses[0].port}/client/execute`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(request),
    });
    const followerResponse = await fetch(`http://${addresses[1].host}:${addresses[1].port}/client/execute`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(request),
    });

    assert.deepEqual(await leaderResponse.json(), { ok: true, result: "PONG" });
    assert.deepEqual(await followerResponse.json(), {
      ok: false,
      error: "NOT_LEADER",
      leader: addresses[0],
    });
  } finally {
    nodes.forEach((node) => node.stop());
    await closeServers(servers);
    cleanup();
  }
});
