import assert from "node:assert/strict";
import { test } from "node:test";
import type { ExecuteResponse } from "@raft/shared";
import {
  callWithRedirect,
  executeCall,
  isDefinitive,
  resolveLeader,
  type NodeEndpoint,
  type Transport,
} from "../src/lib/raft-client";
import { ClientSession } from "../src/lib/session";

const book: NodeEndpoint[] = [1, 2, 3, 4].map((i) => ({ id: `node-${i}`, url: `http://127.0.0.1:700${i}` }));
const noSleep = { sleep: async () => {}, retryDelayMs: 0 };
const leaderHint = (id: string) => ({ id, host: id, port: 7000 + Number(id.slice(-1)) });
const answered = (response: ExecuteResponse) => ({ kind: "answered" as const, response, node: book[0], hops: [] });

function scripted(responses: Record<string, Array<Transport<ExecuteResponse>>>) {
  const calls: string[] = [];
  const call = async (node: NodeEndpoint) => {
    calls.push(node.id);
    const queue = responses[node.id] ?? [];
    return queue.length > 1 ? queue.shift()! : queue[0] ?? { ok: false as const, reason: "unreachable" };
  };
  return { call, calls };
}

test("Leader address from the cluster is mapped through the client's address book", () => {
  assert.deepEqual(resolveLeader(leaderHint("node-3"), book), book[2]);
  assert.deepEqual(resolveLeader({ id: "node-9", host: "10.0.0.9", port: 7009 }, book),
    { id: "node-9", url: "http://10.0.0.9:7009" });
});

test("NOT_LEADER is followed to the reported Leader", async () => {
  const { call, calls } = scripted({
    "node-2": [{ ok: true, value: { ok: false, error: "NOT_LEADER", leader: leaderHint("node-1") } }],
    "node-1": [{ ok: true, value: { ok: true, result: "\"A\"" } }],
  });

  const result = await callWithRedirect(book[1], book, call, noSleep);

  assert.equal(result.kind, "answered");
  assert.deepEqual(calls, ["node-2", "node-1"]);
  if (result.kind === "answered") {
    assert.equal(result.node.id, "node-1");
    assert.deepEqual(result.hops.map((hop) => hop.outcome), ["NOT_LEADER -> node-1", "OK"]);
  }
});

test("unreachable target and unknown Leader fall back to other known nodes", async () => {
  const { call, calls } = scripted({
    "node-1": [{ ok: false, reason: "unreachable" }],
    "node-2": [{ ok: true, value: { ok: false, error: "NOT_LEADER", leader: null } }],
    "node-3": [{ ok: true, value: { ok: false, error: "NOT_LEADER", leader: leaderHint("node-4") } }],
    "node-4": [{ ok: true, value: { ok: true, result: "PONG" } }],
  });

  const result = await callWithRedirect(book[0], book, call, noSleep);

  assert.equal(result.kind, "answered");
  assert.deepEqual(calls, ["node-1", "node-2", "node-3", "node-4"]);
});

test("redirect gives up with an unknown outcome when no Leader answers", async () => {
  const { call, calls } = scripted({});

  const result = await callWithRedirect(book[0], book, call, { ...noSleep, maxAttempts: 5 });

  assert.equal(result.kind, "unknown");
  assert.equal(calls.length, 5);
  assert.equal(isDefinitive(result), false);
});

test("only answers other than NO_QUORUM are definitive", () => {
  assert.equal(isDefinitive(answered({ ok: true, result: "OK" })), true);
  assert.equal(isDefinitive(answered({ ok: false, error: "STALE_REQUEST" })), true);
  assert.equal(isDefinitive(answered({ ok: false, error: "NO_QUORUM" })), false);
});

function memoryStorage() {
  const values = new Map<string, string>();
  return { getItem: (key: string) => values.get(key) ?? null, setItem: (key: string, value: string) => void values.set(key, value) };
}

test("session keeps one pending request and only advances seq when completed", () => {
  const storage = memoryStorage();
  const session = new ClientSession(storage, () => "client-a");

  const first = session.begin("set", ["1", "A"]);
  assert.equal(first.seq, 1);
  assert.throws(() => session.begin("get", ["1"]), /unresolved/);

  const reloaded = new ClientSession(storage, () => "client-b");
  assert.equal(reloaded.state.clientId, "client-a");
  assert.deepEqual(reloaded.state.pending, { seq: 1, command: "set", args: ["1", "A"] });

  reloaded.complete(1, answered({ ok: true, result: "OK" }));
  assert.equal(reloaded.begin("get", ["1"]).seq, 2);
  reloaded.complete(2, answered({ ok: true, result: "A" }));
  assert.equal(reloaded.state.nextSeq, 3);
  assert.equal(reloaded.state.pending, null);
});

test("unknown outcomes and mismatched completions keep the pending request and sequence", () => {
  const storage = memoryStorage();
  const session = new ClientSession(storage, () => "client-a");
  const pending = session.begin("append", ["k", "x"]);

  session.complete(pending.seq, answered({ ok: false, error: "NO_QUORUM" }));
  session.complete(pending.seq, { kind: "unknown", reason: "timeout", hops: [] });
  session.complete(pending.seq + 1, answered({ ok: true, result: "OK" }));

  const reloaded = new ClientSession(storage, () => "unused-id");
  assert.equal(reloaded.state.nextSeq, 1);
  assert.deepEqual(reloaded.state.pending, pending);
  assert.throws(() => reloaded.begin("set", ["k", "other"]), /unresolved/);

  reloaded.complete(pending.seq, answered({ ok: true, result: "OK" }));
  assert.equal(reloaded.state.pending, null);
  assert.equal(reloaded.begin("get", ["k"]).seq, 2);
});

test("a definitive application error resolves the request without blocking later commands", () => {
  const session = new ClientSession(memoryStorage(), () => "client-a");
  const pending = session.begin("get", ["k"]);

  session.complete(pending.seq, answered({ ok: false, error: "STALE_REQUEST" }));

  assert.equal(session.state.pending, null);
  assert.equal(session.begin("ping", []).seq, 2);
});

test("retry after timeout, reload, and NO_QUORUM keeps the same payload through redirect", async (context) => {
  const storage = memoryStorage();
  const session = new ClientSession(storage, () => "client-a");
  const pending = session.begin("append", ["k", "x"]);
  const payloads: unknown[] = [];
  const urls: string[] = [];
  context.mock.method(globalThis, "fetch", async (url: string, init: RequestInit) => {
    urls.push(url);
    payloads.push(JSON.parse(String(init.body)));
    switch (payloads.length) {
      case 1: throw Object.assign(new Error("timed out"), { name: "TimeoutError" });
      case 2: return Response.json({ ok: false, error: "NO_QUORUM" });
      case 3: return Response.json({ ok: false, error: "NOT_LEADER", leader: leaderHint("node-2") });
      default: return Response.json({ ok: true, result: "OK" });
    }
  });
  const send = (current: ClientSession, maxAttempts = 5) => {
    const request = current.state.pending!;
    return callWithRedirect(book[0], book, executeCall({
      clientId: current.state.clientId, ...request,
    }), { ...noSleep, maxAttempts });
  };

  const timeout = await send(session, 1);
  assert.equal(timeout.kind, "unknown");
  session.complete(pending.seq, timeout);
  assert.deepEqual(session.state.pending, pending);

  const reloaded = new ClientSession(storage, () => "unused-id");
  const noQuorum = await send(reloaded);
  assert.deepEqual(noQuorum.kind === "answered" && noQuorum.response, { ok: false, error: "NO_QUORUM" });
  reloaded.complete(pending.seq, noQuorum);
  assert.equal(reloaded.state.nextSeq, pending.seq);
  assert.throws(() => reloaded.begin("append", ["k", "another"]), /unresolved/);

  const success = await send(reloaded);
  assert.deepEqual(success.kind === "answered" && success.response, { ok: true, result: "OK" });
  assert.deepEqual(success.hops.map((hop) => hop.outcome), ["NOT_LEADER -> node-2", "OK"]);
  reloaded.complete(pending.seq, success);

  assert.equal(reloaded.state.pending, null);
  assert.equal(reloaded.state.nextSeq, 2);
  assert.deepEqual(payloads, Array.from({ length: 4 }, () => ({ clientId: "client-a", ...pending })));
  assert.equal(urls[3], `${book[1].url}/client/execute`);
  assert.equal(reloaded.begin("get", ["k"]).seq, 2);
});

test("separate sessions get distinct client ids", () => {
  let counter = 0;
  const makeId = () => `client-${++counter}`;
  assert.notEqual(new ClientSession(memoryStorage(), makeId).state.clientId,
    new ClientSession(memoryStorage(), makeId).state.clientId);
});

test("pending transaction survives reload, NO_QUORUM, and redirect with identical payload", async (context) => {
  const storage = memoryStorage();
  const session = new ClientSession(storage, () => "tx-client");
  const operations = [{ command: "set" as const, args: ["k", ""] as [string, string] },
    { command: "append" as const, args: ["k", "x"] as [string, string] }];
  const pending = session.beginTransaction(operations);
  const sent: unknown[] = [];
  context.mock.method(globalThis, "fetch", async (_url: string, init: RequestInit) => {
    sent.push(JSON.parse(String(init.body)));
    return Response.json(sent.length === 1 ? { ok: false, error: "NO_QUORUM" } :
      sent.length === 2 ? { ok: false, error: "NOT_LEADER", leader: leaderHint("node-2") } :
        { ok: true, result: ["OK", "OK"] });
  });
  const send = (current: ClientSession) =>
    callWithRedirect(book[0], book, executeCall({ clientId: current.state.clientId, ...current.state.pending! }), noSleep);
  const uncertain = await send(session);
  session.complete(pending.seq, uncertain);
  const reloaded = new ClientSession(storage, () => "new");
  assert.deepEqual(reloaded.state.pending, pending);
  assert.throws(() => reloaded.begin("get", ["k"]), /unresolved/);
  const successful = await send(reloaded);
  reloaded.complete(pending.seq, successful);
  assert.equal(reloaded.state.nextSeq, 2);
  assert.deepEqual(sent, Array.from({ length: 3 }, () => ({ clientId: "tx-client", ...pending })));
});
