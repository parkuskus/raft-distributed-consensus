import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { AppendEntriesRequest, NodeAddress } from "@raft/shared";
import { createHttpServer } from "../src/http/server.ts";
import { RaftNode } from "../src/raft/raft-node.ts";
import { loadState } from "../src/raft/state-store.ts";

type Member = { node: RaftNode; server?: Server };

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

function makeNode(address: NodeAddress, nodes: NodeAddress[], directory: string) {
  return new RaftNode({
    address,
    nodes,
    statePath: join(directory, `${address.id}.json`),
    heartbeatIntervalMs: 30,
    rpcTimeoutMs: 100,
    electionTimeoutMinMs: 150,
    electionTimeoutMaxMs: 300,
  });
}

async function listen(node: RaftNode): Promise<Server> {
  const server = createHttpServer({
    appendEntries: (request) => node.handleAppendEntries(request),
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

async function shutdown(member: Member) {
  member.node.stop();
  const server = member.server;
  member.server = undefined;
  if (!server) return;
  await new Promise<void>((resolve) => {
    server.close(() => resolve());
    server.closeAllConnections();
  });
}

async function withCluster(size: number, callback: (members: Member[], addresses: NodeAddress[], directory: string) => Promise<void>) {
  const addresses = await reserveAddresses(size);
  const directory = mkdtempSync(join(tmpdir(), "raft-election-test-"));
  const members: Member[] = addresses.map((address) => ({ node: makeNode(address, addresses, directory) }));
  try {
    await callback(members, addresses, directory);
  } finally {
    await Promise.all(members.map(shutdown));
    rmSync(directory, { recursive: true, force: true });
  }
}

async function waitFor(predicate: () => boolean, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate() && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.equal(predicate(), true, "condition did not become true before timeout");
}

const leadersOf = (members: Member[]) => members.filter((member) => member.node.role === "LEADER");

function stableLeader(members: Member[]): RaftNode | undefined {
  const leaders = leadersOf(members);
  if (leaders.length !== 1) return undefined;
  const leader = leaders[0].node;
  const agreed = members.every(({ node }) => node === leader ||
    (node.role === "FOLLOWER" && node.leaderAddress?.id === leader.address.id && node.currentTerm === leader.currentTerm));
  return agreed ? leader : undefined;
}

function heartbeat(leaderId: string, term: number): AppendEntriesRequest {
  return { term, leaderId, prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0 };
}

test("a started cluster elects exactly one Leader that every Follower recognizes", async () => {
  await withCluster(3, async (members) => {
    for (const member of members) member.server = await listen(member.node);
    await Promise.all(members.map((member) => member.node.start()));

    await waitFor(() => stableLeader(members) !== undefined);
    const leader = stableLeader(members)!;
    assert.ok(leader.currentTerm >= 1);
    assert.equal(leader.votedFor, leader.address.id);
  });
});

test("remaining nodes elect a new Leader after the Leader stops", async () => {
  await withCluster(4, async (members) => {
    for (const member of members) member.server = await listen(member.node);
    await Promise.all(members.map((member) => member.node.start()));
    await waitFor(() => stableLeader(members) !== undefined);
    const oldLeader = stableLeader(members)!;
    const oldTerm = oldLeader.currentTerm;

    const crashed = members.find((member) => member.node === oldLeader)!;
    await shutdown(crashed);
    const survivors = members.filter((member) => member !== crashed);

    await waitFor(() => stableLeader(survivors) !== undefined);
    const newLeader = stableLeader(survivors)!;
    assert.notEqual(newLeader.address.id, oldLeader.address.id);
    assert.ok(newLeader.currentTerm > oldTerm);
    const response = await newLeader.ping();
    assert.deepEqual(response, { ok: true, result: "PONG" });
  });
});

test("restarted former Leader rejoins as a Follower of the new Leader", async () => {
  await withCluster(3, async (members, addresses, directory) => {
    for (const member of members) member.server = await listen(member.node);
    await Promise.all(members.map((member) => member.node.start()));
    await waitFor(() => stableLeader(members) !== undefined);
    const crashedIndex = members.findIndex((member) => member.node.role === "LEADER");
    await shutdown(members[crashedIndex]);
    const survivors = members.filter((_, index) => index !== crashedIndex);
    await waitFor(() => stableLeader(survivors) !== undefined);

    const restarted = makeNode(addresses[crashedIndex], addresses, directory);
    members[crashedIndex] = { node: restarted, server: await listen(restarted) };
    await restarted.start();

    await waitFor(() => stableLeader(members) !== undefined);
    assert.equal(restarted.role, "FOLLOWER");
  });
});

test("candidate without quorum stays Candidate and retries with a higher term", async () => {
  await withCluster(3, async (members) => {
    const lonely = members[0];
    lonely.server = await listen(lonely.node);
    await lonely.node.start();

    await waitFor(() => lonely.node.currentTerm >= 2);
    assert.equal(lonely.node.role, "CANDIDATE");
    assert.equal(lonely.node.leaderAddress, null);
  });
});

test("single-voter cluster elects itself without peers", async () => {
  await withCluster(1, async ([member]) => {
    assert.equal(await member.node.startElection(), true);
    assert.equal(member.node.role, "LEADER");
    assert.equal(member.node.currentTerm, 1);
  });
});

test("Candidate steps down when a same-term Leader sends AppendEntries", async () => {
  await withCluster(3, async ([candidate], addresses) => {
    assert.equal(await candidate.node.startElection(), false);
    assert.equal(candidate.node.role, "CANDIDATE");

    const response = candidate.node.handleAppendEntries(heartbeat(addresses[2].id, 1));

    assert.equal(response.success, true);
    assert.equal(candidate.node.role, "FOLLOWER");
    assert.deepEqual(candidate.node.leaderAddress, addresses[2]);
  });
});

test("vote is persisted before replying and only one candidate wins it per term", async () => {
  await withCluster(3, async ([voter], _addresses, directory) => {
    const request = { term: 1, candidateId: "node-2", lastLogIndex: 0, lastLogTerm: 0 };

    assert.deepEqual(voter.node.handleRequestVote(request), { term: 1, voteGranted: true });
    assert.equal(loadState(join(directory, "node-1.json")).votedFor, "node-2");
    assert.deepEqual(voter.node.handleRequestVote({ ...request, candidateId: "node-3" }), { term: 1, voteGranted: false });
    assert.deepEqual(voter.node.handleRequestVote(request), { term: 1, voteGranted: true });
  });
});

test("vote request from a node outside the configuration is rejected", async () => {
  await withCluster(3, async ([voter]) => {
    const response = voter.node.handleRequestVote({ term: 1, candidateId: "stranger", lastLogIndex: 0, lastLogTerm: 0 });
    assert.equal(response.voteGranted, false);
    assert.equal(voter.node.votedFor, null);
  });
});

test("Leader steps down on a higher-term RequestVote", async () => {
  await withCluster(3, async (members) => {
    members[1].server = await listen(members[1].node);
    assert.equal(await members[0].node.startElection(), true);

    const response = members[0].node.handleRequestVote({
      // The new Leader already holds its term-1 noop, so the candidate needs at least that.
      term: 5, candidateId: "node-3", lastLogIndex: 1, lastLogTerm: 1,
    });

    assert.deepEqual(response, { term: 5, voteGranted: true });
    assert.equal(members[0].node.role, "FOLLOWER");
    assert.equal(members[0].node.leaderAddress, null);
  });
});

test("heartbeats keep resetting the Follower election timer", async () => {
  await withCluster(3, async ([follower], addresses) => {
    await follower.node.start();
    const until = Date.now() + 600;
    while (Date.now() < until) {
      follower.node.handleAppendEntries(heartbeat(addresses[1].id, 0));
      await new Promise((resolve) => setTimeout(resolve, 30));
    }
    assert.equal(follower.node.role, "FOLLOWER");
    assert.equal(follower.node.currentTerm, 0);

    await waitFor(() => follower.node.role === "CANDIDATE");
  });
});

// Spec 2.1 #8: every server action is logged to the terminal; the demo must show heartbeats and the Leader.
test("heartbeat, election, replication and failover are all logged with node address, time and role", async () => {
  const lines: string[] = [];
  const originalLog = console.log;
  console.log = (line?: unknown) => void lines.push(String(line));
  try {
    await withCluster(3, async (members) => {
      for (const member of members) member.server = await listen(member.node);
      await Promise.all(members.map((member) => member.node.start()));
      await waitFor(() => stableLeader(members) !== undefined);
      const leader = stableLeader(members)!;
      const tag = (node: RaftNode) => `[${node.address.host}:${node.address.port}]`;
      const linesOf = (node: RaftNode, from = 0) => lines.slice(from).filter((line) => line.startsWith(tag(node)));
      const followers = members.map(({ node }) => node).filter((node) => node !== leader);

      // Heartbeats: the Leader logs its side, and each Follower names the Leader it hears from.
      await waitFor(() => linesOf(leader).some((line) => /heartbeat/i.test(line)) &&
        followers.every((node) => linesOf(node).some((line) => /heartbeat/i.test(line) && line.includes(leader.address.id))));
      assert.ok(linesOf(leader).some((line) => line.includes("[LEADER]")), "the Leader is identifiable from its own log");
      assert.ok(linesOf(leader).some((line) => /election/i.test(line)), "the winning election is logged");

      // Replication: the write is logged on every node, not only on the Leader.
      assert.deepEqual(await leader.execute({ command: "set", args: ["logged-key", "v"], clientId: "log-test", seq: 1 }),
        { ok: true, result: "OK" });
      await waitFor(() => members.every(({ node }) => linesOf(node).some((line) => line.includes("logged-key"))));

      // Failover: survivors log the new election and one of them logs as the new Leader.
      const crashedAt = lines.length;
      const crashed = members.find((member) => member.node === leader)!;
      await shutdown(crashed);
      const survivors = members.filter((member) => member !== crashed);
      await waitFor(() => stableLeader(survivors) !== undefined);
      const newLeader = stableLeader(survivors)!;
      assert.ok(survivors.some(({ node }) => linesOf(node, crashedAt).some((line) => /election/i.test(line))));
      assert.ok(linesOf(newLeader, crashedAt).some((line) => line.includes("[LEADER]")));
    });
  } finally {
    console.log = originalLog;
  }
  assert.ok(lines.length > 0);
  for (const line of lines) assert.match(line, /^\[[^\]]+:\d+\] \[\d{2}:\d{2}:\d{2}\] \[[A-Z]+\] \S/, line);
});
