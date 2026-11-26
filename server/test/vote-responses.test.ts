import assert from "node:assert/strict";
import { promises as dnsPromises } from "node:dns";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { AppendEntriesRequest, NodeAddress, RequestVoteRequest, RequestVoteResponse } from "@raft/shared";
import { RaftNode } from "../src/raft/raft-node.ts";
import { loadState } from "../src/raft/state-store.ts";

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((settle) => { resolve = settle; });
  return { promise, resolve };
}

function fixture(context: TestContext, vote: (peer: string, request: RequestVoteRequest) =>
  RequestVoteResponse | Promise<RequestVoteResponse>) {
  const directory = mkdtempSync(join(tmpdir(), "raft-vote-responses-"));
  const statePath = join(directory, "node-1.json");
  const nodes: NodeAddress[] = [1, 2, 3, 4].map((index) => ({
    id: `node-${index}`, host: `node-${index}`, port: 7000 + index,
  }));
  const node = new RaftNode({ address: nodes[0], nodes, statePath });
  const firstReplication = deferred<void>();

  // Control response order without wall-clock delays or changing the real RPC client.
  context.mock.method(dnsPromises, "lookup", async (host: string) => ({ address: host, family: 4 }));
  context.mock.method(globalThis, "fetch", async (input: string, init: RequestInit) => {
    const url = new URL(input);
    if (url.pathname === "/raft/request-vote") {
      return Response.json(await vote(url.hostname, JSON.parse(String(init.body))));
    }
    assert.equal(url.pathname, "/raft/append-entries");
    const request: AppendEntriesRequest = JSON.parse(String(init.body));
    firstReplication.resolve(undefined);
    return Response.json({
      term: request.term, success: true, matchIndex: request.prevLogIndex + request.entries.length,
    });
  });
  context.after(() => {
    node.stop();
    rmSync(directory, { recursive: true, force: true });
  });
  return { node, statePath, firstReplication: firstReplication.promise };
}

for (const stepDownFirst of [false, true]) {
  test(`a delayed higher-term vote response is adopted after ${stepDownFirst ? "stepping down" : "winning the election"}`,
    { timeout: 2000 }, async (context) => {
      const delayed = deferred<RequestVoteResponse>();
      const { node, statePath, firstReplication } = fixture(context, (peer, request) =>
        peer === "node-4" ? delayed.promise : { term: request.term, voteGranted: true });

      const election = node.startElection();
      await firstReplication;
      assert.equal(node.role, "LEADER");
      if (stepDownFirst) {
        node.handleAppendEntries({
          term: 2, leaderId: "node-2", prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0,
        });
        assert.equal(node.role, "FOLLOWER");
      }
      delayed.resolve({ term: 5, voteGranted: false });

      assert.equal(await election, false);
      assert.equal(node.role, "FOLLOWER");
      assert.equal(node.currentTerm, 5);
      assert.equal(node.votedFor, null);
      assert.equal(node.leaderAddress, null);
      const persisted = loadState(statePath);
      assert.equal(persisted.currentTerm, 5);
      assert.equal(persisted.votedFor, null);
    });
}

test("a delayed grant cannot restore leadership after a higher-term heartbeat", { timeout: 2000 }, async (context) => {
  const delayed = deferred<RequestVoteResponse>();
  const { node, firstReplication } = fixture(context, (peer, request) =>
    peer === "node-4" ? delayed.promise : { term: request.term, voteGranted: true });
  const election = node.startElection();
  await firstReplication;
  node.handleAppendEntries({
    term: 2, leaderId: "node-2", prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0,
  });
  delayed.resolve({ term: 1, voteGranted: true });

  assert.equal(await election, false);
  assert.equal(node.role, "FOLLOWER");
  assert.equal(node.currentTerm, 2);
  assert.equal(node.leaderAddress?.id, "node-2");
});

test("grants from an older term do not count toward the election quorum", async (context) => {
  const { node } = fixture(context, () => ({ term: 0, voteGranted: true }));

  assert.equal(await node.startElection(), false);
  assert.equal(node.role, "CANDIDATE");
  assert.equal(node.currentTerm, 1);
  assert.equal(node.log.length, 0);
});

test("a stopped node ignores outstanding vote responses and cannot restart its election", async (context) => {
  const delayed = deferred<RequestVoteResponse>();
  const { node } = fixture(context, () => delayed.promise);
  const election = node.startElection();
  node.stop();
  delayed.resolve({ term: 5, voteGranted: true });

  assert.equal(await election, false);
  assert.notEqual(node.role, "LEADER");
  assert.equal(node.currentTerm, 1);
  assert.equal(node.log.length, 0);
});
