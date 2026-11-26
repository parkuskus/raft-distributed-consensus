import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { AdmitLearnerRequest, AppendEntriesRequest, NodeAddress } from "@raft/shared";
import { createHttpServer } from "../src/http/server.ts";
import { RaftNode } from "../src/raft/raft-node.ts";
import { loadState, saveState } from "../src/raft/state-store.ts";

type Member = { node: RaftNode; server?: Server };
async function listen(node: RaftNode) {
  const server = createHttpServer({
    admitLearner: (request) => node.handleAdmitLearner(request),
    installSnapshot: (request) => node.handleInstallSnapshot(request),
    appendEntries: (request) => node.handleAppendEntries(request), requestVote: (request) => node.handleRequestVote(request),
    execute: (request) => node.execute(request), requestLog: () => node.requestLog(),
    join: (request) => node.join(request), add: (request) => node.add(request), remove: (request) => node.remove(request),
  });
  server.listen(node.address.port, node.address.host);
  await once(server, "listening");
  return server;
}
async function close(member: Member) {
  member.node.stop();
  const server = member.server;
  member.server = undefined;
  if (server) await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
}
async function waitFor(predicate: () => boolean, timeout = 4000) {
  const deadline = Date.now() + timeout;
  while (!predicate() && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 10));
  assert.ok(predicate(), "membership condition did not become true before timeout");
}
async function withCluster(count: number, initial: number, run: (members: Member[], addresses: NodeAddress[],
  make: (index: number, learner?: boolean) => RaftNode, directory: string) => Promise<void>) {
  const reservations: Server[] = [];
  const addresses: NodeAddress[] = [];
  for (let index = 0; index < count; index++) {
    const server = createServer().listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    reservations.push(server);
    addresses.push({ id: `node-${index + 1}`, host: "127.0.0.1", port: address.port });
  }
  for (const server of reservations) await new Promise((resolve) => server.close(resolve));
  const directory = mkdtempSync(join(tmpdir(), "raft-membership-"));
  const make = (index: number, learner = index >= initial) => new RaftNode({
    address: addresses[index], nodes: addresses.slice(0, initial), learner,
    statePath: join(directory, `${addresses[index].id}.json`), heartbeatIntervalMs: 25, rpcTimeoutMs: 500,
    electionTimeoutMinMs: 900, electionTimeoutMaxMs: 1200, membershipTimeoutMs: 4000,
  });
  const members = addresses.map((_, index): Member => ({ node: make(index) }));
  try {
    for (const member of members) member.server = await listen(member.node);
    await run(members, addresses, make, directory);
  } finally {
    await Promise.all(members.map(close));
    rmSync(directory, { recursive: true, force: true });
  }
}
const finalIds = (node: RaftNode, ids: string[]) => node.configuration.phase === "final" &&
  [...node.voterIds].sort().join() === [...ids].sort().join();

test("learner joining after compaction installs committed membership and survives restart", async () => {
  await withCluster(4, 3, async (members, addresses, make) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    assert.deepEqual(await leader.execute({ command: "set", args: ["k", "v"], clientId: "seed", seq: 1 }),
      { ok: true, result: "OK" });
    leader.compactCommitted();
    assert.equal(leader.log.length, 0);
    assert.deepEqual(await leader.add({ address: addresses[3] }), { ok: true, result: { phase: "final" } });
    await waitFor(() => finalIds(members[3].node, addresses.map((node) => node.id)));
    assert.equal(members[3].node.store.get("k"), "v");
    await close(members[3]);
    members[3].node = make(3);
    members[3].server = await listen(members[3].node);
    await members[3].node.start();
    assert.equal(members[3].node.store.get("k"), "v");
    assert.ok(finalIds(members[3].node, addresses.map((node) => node.id)));
  });
});

test("membership removal remains final after the compacted leader restarts", async () => {
  await withCluster(3, 3, async (members, addresses, make, directory) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    assert.deepEqual(await leader.remove({ address: addresses[2] }), { ok: true, result: { phase: "final" } });
    leader.compactCommitted();
    assert.equal(loadState(join(directory, "node-1.json")).snapshotConfiguration?.phase, "final");
    await close(members[0]);
    members[0].node = make(0);
    members[0].server = await listen(members[0].node);
    await members[0].node.start();
    assert.ok(finalIds(members[0].node, ["node-1", "node-2"]));
    assert.equal(await members[0].node.startElection(), true);
    assert.deepEqual(await members[0].node.execute({ command: "set", args: ["k", "after"], clientId: "removed", seq: 1 }),
      { ok: true, result: "OK" });
  });
});

test("new node remains learner until admitted and caught up, then survives persistent restart", async () => {
  await withCluster(5, 4, async (members, addresses, make, directory) => {
    const leader = members[0].node;
    const learner = members[4].node;
    await learner.start();
    assert.equal(learner.role, "LEARNER");
    assert.equal(await learner.startElection(), false);
    assert.equal(learner.handleRequestVote({ term: 0, candidateId: addresses[0].id, lastLogIndex: 0, lastLogTerm: 0 }).voteGranted, false);
    assert.equal(await leader.startElection(), true);
    assert.deepEqual(await leader.execute({ command: "set", args: ["k", "v"], clientId: "seed", seq: 1 }), { ok: true, result: "OK" });
    assert.deepEqual(await members[1].node.join({ address: addresses[4] }), { ok: false, error: "NOT_LEADER", leader: addresses[0] });

    assert.deepEqual(await leader.join(learner.joinRequest), { ok: true, result: { phase: "final" } });
    await waitFor(() => finalIds(learner, addresses.map((node) => node.id)) && learner.role === "FOLLOWER");
    assert.equal(learner.store.get("k"), "v");
    assert.deepEqual(leader.log.filter((entry) => entry.type === "config").map((entry) => entry.config?.phase), ["joint", "final"]);
    assert.ok(loadState(join(directory, "node-5.json")).initialNodes);
    await close(members[4]);
    members[4].node = make(4);
    members[4].server = await listen(members[4].node);
    await members[4].node.start();
    assert.equal(members[4].node.store.get("k"), "v");
    assert.equal(members[4].node.role, "FOLLOWER");
    assert.deepEqual(await leader.join(members[4].node.joinRequest), { ok: true, result: { phase: "final" } });
    assert.equal(leader.log.filter((entry) => entry.type === "config").length, 2);
  });
});

test("delayed admission retries cannot demote a promoted voter, including after restart and readmission", async (context) => {
  await withCluster(4, 3, async (members, addresses, make, directory) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    const admissions: AdmitLearnerRequest[] = [];
    const original = members[3].node.handleAdmitLearner.bind(members[3].node);
    context.mock.method(members[3].node, "handleAdmitLearner", (request: AdmitLearnerRequest) => {
      admissions.push(structuredClone(request));
      return original(request);
    });
    assert.equal((await leader.add({ address: addresses[3] })).ok, true);
    await waitFor(() => finalIds(members[3].node, addresses.map((node) => node.id)));
    const admission = admissions[0];
    assert.ok(admission);
    assert.equal(members[3].node.handleAdmitLearner(admission).accepted, true);
    assert.equal(members[3].node.joinRequest.learner, false);
    assert.equal(members[3].node.role, "FOLLOWER");

    await close(members[3]);
    members[3].node = make(3);
    members[3].server = await listen(members[3].node);
    await members[3].node.start();
    assert.equal(members[3].node.handleAdmitLearner(admission).accepted, true);
    assert.equal(members[3].node.joinRequest.learner, false);
    assert.equal(members[3].node.role, "FOLLOWER");

    // State written by the previous version has an index but no admission term.
    await close(members[3]);
    const path = join(directory, "node-4.json");
    const state = loadState(path);
    delete state.admissionTerm;
    saveState(path, state);
    members[3].node = make(3);
    members[3].server = await listen(members[3].node);
    await members[3].node.start();
    assert.equal(members[3].node.handleAdmitLearner(admission).accepted, true);
    assert.equal(members[3].node.joinRequest.learner, false);
    assert.equal(members[3].node.role, "FOLLOWER");

    assert.equal((await leader.remove({ address: addresses[3] })).ok, true);
    assert.equal((await leader.add({ address: addresses[3] })).ok, true);
    await waitFor(() => finalIds(members[3].node, addresses.map((node) => node.id)));
    const newerIndex = members[3].node.joinRequest.admissionIndex!;
    assert.ok(newerIndex > admission.admissionIndex);
    assert.equal(members[3].node.handleAdmitLearner(admission).accepted, true);
    assert.equal(members[3].node.joinRequest.admissionIndex, newerIndex);
    assert.equal(members[3].node.joinRequest.learner, false);
    assert.equal(members[3].node.role, "FOLLOWER");
  });
});

test("D-M3 queues remove/add while data requests succeed during learner catch-up", async (context) => {
  await withCluster(6, 4, async (members, addresses) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    assert.equal((await leader.add({ address: addresses[4] })).ok, true);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    let catchingUp = false;
    const original = members[5].node.handleAppendEntries.bind(members[5].node);
    context.mock.method(members[5].node, "handleAppendEntries", async (request: AppendEntriesRequest) => {
      catchingUp = true;
      await gate;
      return original(request);
    });
    const changes = Promise.all([leader.remove({ address: addresses[3] }), leader.add({ address: addresses[5] })]);
    try {
      await waitFor(() => catchingUp);
      assert.equal(leader.voterIds.includes(addresses[5].id), false);
      assert.equal(members[5].node.role, "LEARNER");
      assert.deepEqual(await leader.execute({ command: "transaction", operations: [
        { command: "set", args: ["crocodilo", "bombardino"] },
        { command: "set", args: ["tung-tung-tung", "sahur"] },
      ], clientId: "demo", seq: 1 }), { ok: true, result: ["OK", "OK"] });
    } finally { release(); }
    assert.ok((await changes).every((result) => result.ok));
    await waitFor(() => members[5].node.store.get("tung-tung-tung") === "sahur");
    assert.ok(finalIds(leader, ["node-1", "node-2", "node-3", "node-5", "node-6"]));
    assert.deepEqual(leader.log.filter((entry) => entry.type === "config").map((entry) => entry.config?.phase),
      ["joint", "final", "joint", "final", "joint", "final"]);
    await waitFor(() => members[3].node.role === "LEARNER");
    assert.equal(await members[3].node.startElection(), false);
  });
});

test("a new Leader may admit at a lower index than an older uncommitted admission", async () => {
  await withCluster(4, 3, async (members, addresses, _make, directory) => {
    const learner = members[3].node;
    const request: AdmitLearnerRequest = { term: 1, address: addresses[3], leader: addresses[0],
      initialNodes: addresses.slice(0, 3), admissionIndex: 100 };
    assert.equal(learner.handleAdmitLearner(request).accepted, true);
    assert.equal(learner.handleAdmitLearner({ ...request, term: 2, leader: addresses[1], admissionIndex: 2 }).accepted, true);
    assert.equal(learner.joinRequest.admissionIndex, 2);
    assert.equal(loadState(join(directory, "node-4.json")).admissionTerm, 2);
    assert.equal(learner.handleAdmitLearner(request).accepted, false);
    assert.equal(learner.joinRequest.admissionIndex, 2);
    assert.equal(learner.role, "LEARNER");
  });
});

test("readmission waits for its own joint entry instead of promoting from a stale log suffix", async () => {
  await withCluster(4, 3, async (members, addresses) => {
    const learner = members[3].node;
    const admission: AdmitLearnerRequest = { term: 1, address: addresses[3], leader: addresses[0],
      initialNodes: addresses.slice(0, 3), admissionIndex: 2 };
    const config = { phase: "joint" as const, oldVoters: addresses.slice(0, 3), newVoters: addresses };
    assert.equal(learner.handleAdmitLearner(admission).accepted, true);
    assert.equal(learner.handleAppendEntries({ term: 1, leaderId: addresses[0].id, prevLogIndex: 0, prevLogTerm: 0,
      entries: [{ index: 1, term: 1, type: "noop" }, { index: 2, term: 1, type: "config", config }], leaderCommit: 1 }).success, true);
    assert.equal(learner.role, "FOLLOWER");

    // Another Leader won without the uncommitted joint entry and admits at its own tail.
    assert.equal(learner.handleAdmitLearner({ ...admission, term: 2, leader: addresses[1] }).accepted, true);
    assert.equal(learner.role, "LEARNER");
    assert.equal(learner.handleAppendEntries({ term: 2, leaderId: addresses[1].id, prevLogIndex: 1, prevLogTerm: 1,
      entries: [], leaderCommit: 1 }).success, true);
    assert.equal(learner.role, "LEARNER");
    assert.equal(learner.joinRequest.learner, true);
    // The previous suffix stays until it conflicts; only the new admission's entry promotes.
    assert.equal(learner.log[1].term, 1);
    assert.equal(learner.handleAppendEntries({ term: 2, leaderId: addresses[1].id, prevLogIndex: 1, prevLogTerm: 1,
      entries: [{ index: 2, term: 2, type: "config", config }], leaderCommit: 1 }).success, true);
    assert.equal(learner.role, "FOLLOWER");
    assert.equal(learner.joinRequest.learner, false);
    assert.equal(learner.log[1].term, 2);
  });
});

test("new-side majority alone cannot commit a removal or satisfy ping/read quorum", async (context) => {
  await withCluster(4, 4, async (members, addresses) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    let partitioned = false;
    for (const member of members.slice(2)) {
      const original = member.node.handleAppendEntries.bind(member.node);
      context.mock.method(member.node, "handleAppendEntries", (request: AppendEntriesRequest) => {
        partitioned ||= request.entries.some((entry) => entry.config?.phase === "joint");
        return partitioned ? { term: request.term, success: false, matchIndex: 0 } : original(request);
      });
    }
    assert.deepEqual(await leader.remove({ address: addresses[3] }), { ok: false, error: "NO_QUORUM" });
    assert.equal(leader.configuration.phase, "joint");
    const joint = leader.log.find((entry) => entry.config?.phase === "joint")!;
    await waitFor(() => members[1].node.log.some((entry) => entry.index === joint.index));
    assert.ok(joint.index > leader.commitIndex);
    // node-1 and node-2 are 2/3 new voters, but only 2/4 old voters.
    assert.deepEqual(await leader.ping(), { ok: false, error: "NO_QUORUM" });
    assert.deepEqual(await leader.requestLog(), { ok: false, error: "NO_QUORUM" });
    assert.deepEqual(await leader.execute({ command: "set", args: ["blocked", "value"], clientId: "partition", seq: 1 }),
      { ok: false, error: "NO_QUORUM" });
    assert.equal(leader.store.get("blocked"), "");
  });
});

test("old-side majority cannot commit, ping, or read during joint consensus; recovery finishes later", async (context) => {
  await withCluster(4, 3, async (members, addresses) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    await close(members[2]);
    let rejectJoint = true;
    let sawJoint = false;
    const original = members[3].node.handleAppendEntries.bind(members[3].node);
    context.mock.method(members[3].node, "handleAppendEntries", (request: AppendEntriesRequest) => {
      sawJoint ||= request.entries.some((entry) => entry.config?.phase === "joint");
      if (rejectJoint && sawJoint) return { term: request.term, success: false, matchIndex: 0 };
      return original(request);
    });
    assert.deepEqual(await leader.add({ address: addresses[3] }), { ok: false, error: "NO_QUORUM" });
    const joint = leader.log.find((entry) => entry.config?.phase === "joint")!;
    assert.ok(joint.index > leader.commitIndex);
    assert.equal(leader.configuration.phase, "joint");
    assert.deepEqual(await leader.ping(), { ok: false, error: "NO_QUORUM" });
    assert.deepEqual(await leader.requestLog(), { ok: false, error: "NO_QUORUM" });
    rejectJoint = false;
    members[2].server = await listen(members[2].node);
    await waitFor(() => finalIds(leader, addresses.map((node) => node.id)));
    assert.deepEqual(await leader.add({ address: addresses[3] }), { ok: true, result: { phase: "final" } });
  });
});

test("a caught-up learner enables voting when it receives the joint entry, before its ACK is counted", async (context) => {
  await withCluster(4, 3, async (members, addresses) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    await close(members[2]);
    let sawJoint = false;
    const learner = members[3].node;
    const original = learner.handleAppendEntries.bind(learner);
    context.mock.method(learner, "handleAppendEntries", (request: AppendEntriesRequest) => {
      const result = original(request);
      if (result.success && request.entries.some((entry) => entry.config?.phase === "joint")) {
        sawJoint = true;
        assert.equal(learner.role, "FOLLOWER");
        assert.equal(learner.joinRequest.learner, false);
      }
      return result;
    });
    assert.deepEqual(await leader.add({ address: addresses[3] }), { ok: true, result: { phase: "final" } });
    assert.equal(sawJoint, true);
    assert.ok(finalIds(leader, addresses.map((node) => node.id)));
  });
});

test("a new Leader completes a persisted joint transition after the old Leader dies", async (context) => {
  await withCluster(5, 4, async (members, addresses, make) => {
    const old = members[0].node;
    assert.equal(await old.startElection(), true);
    const mocks = members.slice(1).map(({ node }) => {
      const original = node.handleAppendEntries.bind(node);
      return context.mock.method(node, "handleAppendEntries", (request: AppendEntriesRequest) =>
        request.entries.some((entry) => entry.config?.phase === "final")
          ? { term: request.term, success: false, matchIndex: request.prevLogIndex }
          : original(request));
    });
    const change = old.add({ address: addresses[4] });
    await waitFor(() => old.log.some((entry) => entry.config?.phase === "final") && old.configuration.phase === "joint");
    await close(members[0]);
    assert.equal((await change).ok, false);
    for (const mock of mocks) mock.mock.restore();
    // In-flight final entries may reach a survivor while the old Leader is stopping.
    // Raft must elect an up-to-date survivor, rather than forcing a particular node to win.
    let leader: RaftNode | undefined;
    for (const { node } of members.slice(1).sort((left, right) => right.node.log.length - left.node.log.length)) {
      if (await node.startElection()) { leader = node; break; }
    }
    assert.ok(leader, "no survivor could obtain both joint majorities");
    await waitFor(() => finalIds(leader, addresses.map((node) => node.id)));
    members[0].node = make(0);
    members[0].server = await listen(members[0].node);
    await members[0].node.start();
    await waitFor(() => finalIds(members[0].node, addresses.map((node) => node.id)));
    assert.deepEqual(await leader.add({ address: addresses[4] }), { ok: true, result: { phase: "final" } });
    assert.equal(leader.log.filter((entry) => entry.config?.phase === "joint").length, 1);
  });
});

test("removing the Leader commits final configuration before it retires", async () => {
  await withCluster(4, 4, async (members, addresses) => {
    const old = members[0].node;
    assert.equal(await old.startElection(), true);
    assert.deepEqual(await old.remove({ address: addresses[0] }), { ok: true, result: { phase: "final" } });
    assert.equal(old.role, "LEARNER");
    assert.equal(await old.startElection(), false);
    await waitFor(() => members.slice(1).every(({ node }) => finalIds(node, ["node-2", "node-3", "node-4"])));
    assert.equal(await members[1].node.startElection(), true);
    assert.deepEqual(await members[1].node.ping(), { ok: true, result: "PONG" });
    assert.equal(members[1].node.handleRequestVote({ term: 100, candidateId: "node-1", lastLogIndex: 99, lastLogTerm: 99 }).voteGranted, false);
    assert.ok(members[1].node.currentTerm < 100);
  });
});

test("a lost disk cannot rejoin as an existing voter; explicit remove and learner admission are required", async () => {
  await withCluster(3, 3, async (members, addresses, make, directory) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    await close(members[1]);
    rmSync(join(directory, "node-2.json"), { force: true });
    members[1].node = make(1, true);
    members[1].server = await listen(members[1].node);
    assert.equal(members[1].node.handleAppendEntries({ term: leader.currentTerm, leaderId: leader.address.id,
      prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0 }).success, false);
    assert.deepEqual(await leader.join(members[1].node.joinRequest), { ok: false, error: "STATE_REQUIRED" });
    assert.equal(members[1].node.role, "LEARNER");
    assert.equal(await members[1].node.startElection(), false);
    assert.equal((await leader.remove({ address: addresses[1] })).ok, true);
    assert.equal((await leader.join(members[1].node.joinRequest)).ok, true);
    await waitFor(() => members[1].node.role === "FOLLOWER");
  });
});

test("dead nodes stay in the voter configuration and last voter/endpoint conflicts are rejected", async () => {
  await withCluster(4, 4, async (members) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    await close(members[2]);
    await close(members[3]);
    assert.deepEqual(await leader.ping(), { ok: false, error: "NO_QUORUM" });
    assert.equal(leader.voterIds.length, 4);
  });
  await withCluster(1, 1, async ([member], addresses) => {
    assert.equal(await member.node.startElection(), true);
    assert.deepEqual(await member.node.remove({ address: addresses[0] }), { ok: false, error: "LAST_VOTER" });
    assert.deepEqual(await member.node.add({ address: { ...addresses[0], id: "different" } }), { ok: false, error: "ADDRESS_CONFLICT" });
  });
});

test("removing a member whose add timed out during catch-up stops all replication to it", async () => {
  await withCluster(3, 2, async (members, addresses) => {
    const leader = members[0].node;
    assert.equal(await leader.startElection(), true);
    const stuck = members[2];
    await new Promise<void>((resolve) => { stuck.server!.close(() => resolve()); stuck.server!.closeAllConnections(); });
    let appendEntries = 0;
    stuck.server = createHttpServer({
      admitLearner: (request) => stuck.node.handleAdmitLearner(request),
      appendEntries: () => { appendEntries++; return { term: leader.currentTerm, success: false, matchIndex: 0 }; },
      requestVote: (request) => stuck.node.handleRequestVote(request),
      execute: (request) => stuck.node.execute(request), requestLog: () => stuck.node.requestLog(),
      join: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
      add: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
      remove: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
    }).listen(addresses[2].port, addresses[2].host);
    await once(stuck.server, "listening");

    assert.deepEqual(await leader.add({ address: addresses[2] }), { ok: false, error: "CATCHUP_TIMEOUT" });
    assert.ok(appendEntries > 0, "the Leader tried to catch the new member up");

    assert.deepEqual(await leader.remove({ address: addresses[2] }), { ok: true, result: { phase: "final" } });
    await new Promise((resolve) => setTimeout(resolve, 100));
    const afterRemove = appendEntries;
    await new Promise((resolve) => setTimeout(resolve, 400));
    assert.equal(appendEntries, afterRemove, "no RPCs to a removed member");
    assert.deepEqual(leader.voterIds.sort(), [addresses[0].id, addresses[1].id].sort());
  });
});
