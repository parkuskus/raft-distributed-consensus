import assert from "node:assert/strict";
import { promises as dnsPromises } from "node:dns";
import { once } from "node:events";
import { createServer } from "node:http";
import { mock, test } from "node:test";
import { isExecuteResponse } from "@raft/shared";
import { rpc } from "../src/http/rpc-client.ts";

// Regression: per-RPC lookups of a dead Docker peer starved the thread pool and stalled the cluster.
const body = { command: "ping", args: [], clientId: "c", seq: 1 };
const notFound = () => Object.assign(new Error("getaddrinfo ENOTFOUND"), { code: "ENOTFOUND" });

// Names the DNS server does not know fall back to getaddrinfo (hosts file), which these mocks answer.
function mockLookup(answers: Record<string, () => Promise<{ address: string; family: number }>>) {
  const resolve4 = mock.method(dnsPromises.Resolver.prototype, "resolve4", async () => { throw notFound(); });
  const lookup = mock.method(dnsPromises, "lookup", async (host: string) => {
    const answer = answers[host];
    if (!answer) throw notFound();
    return answer();
  });
  return Object.assign(lookup, { restoreAll: () => { lookup.mock.restore(); resolve4.mock.restore(); } });
}
async function pongServer(context: { after: (fn: () => unknown) => void }) {
  const server = createServer((_request, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ ok: true, result: "PONG" }));
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  context.after(() => new Promise((resolve) => server.close(resolve)));
  return (server.address() as { port: number }).port;
}

test("concurrent RPCs to a slowly resolving peer share one host lookup instead of queuing one each", async (context) => {
  const lookup = mockLookup({ "slow-peer": () => new Promise((_, reject) => setTimeout(() => reject(notFound()), 300)) });
  context.after(() => lookup.restoreAll());

  const results = await Promise.all(Array.from({ length: 10 }, () =>
    rpc({ id: "node-9", host: "slow-peer", port: 7009 }, "POST", "/client/execute", body, isExecuteResponse, 50)));

  for (const result of results) assert.deepEqual(result.ok ? "ok" : result.error.kind, "timeout");
  assert.equal(lookup.mock.callCount(), 1);
});

test("a peer host name is resolved once and the request reaches that address", async (context) => {
  const server = createServer((_request, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ ok: true, result: "PONG" }));
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  context.after(() => new Promise((resolve) => server.close(resolve)));
  const port = (server.address() as { port: number }).port;
  const lookup = mockLookup({ "healthy-peer": async () => ({ address: "127.0.0.1", family: 4 }) });
  context.after(() => lookup.restoreAll());

  const peer = { id: "node-2", host: "healthy-peer", port };
  for (let i = 0; i < 3; i++) {
    assert.deepEqual(await rpc(peer, "POST", "/client/execute", body, isExecuteResponse),
      { ok: true, value: { ok: true, result: "PONG" } });
  }
  assert.equal(lookup.mock.callCount(), 1, "heartbeats every few hundred ms must not each hit the resolver");
});

test("an unresolvable peer is reported as a network failure, not a timeout", async (context) => {
  const lookup = mockLookup({});
  context.after(() => lookup.restoreAll());
  const result = await rpc({ id: "node-8", host: "gone-peer", port: 7008 }, "POST", "/client/execute", body, isExecuteResponse, 500);
  assert.equal(result.ok, false);
  if (!result.ok) assert.equal(result.error.kind, "network");
});

test("a known peer keeps its last address while a slow refresh is in flight, and loses it once the name is gone", async (context) => {
  const server = createServer((_request, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ ok: true, result: "PONG" }));
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  context.after(() => new Promise((resolve) => server.close(resolve)));
  const port = (server.address() as { port: number }).port;
  let answer: () => Promise<{ address: string; family: number }> = async () => ({ address: "127.0.0.1", family: 4 });
  const lookup = mockLookup({ "refreshing-peer": () => answer() });
  context.after(() => lookup.restoreAll());
  context.mock.timers.enable({ apis: ["Date"], now: Date.now() });
  const peer = { id: "node-3", host: "refreshing-peer", port };
  const ping = () => rpc(peer, "POST", "/client/execute", body, isExecuteResponse, 200);

  assert.equal((await ping()).ok, true);
  // In Docker every lookup waits while a dead peer's name is being resolved (~4 s), longer than a heartbeat timeout.
  let failRefresh!: () => void;
  answer = () => new Promise((_, reject) => { failRefresh = () => reject(notFound()); });
  context.mock.timers.tick(60_000);
  assert.deepEqual(await ping(), { ok: true, value: { ok: true, result: "PONG" } });
  assert.equal(lookup.mock.callCount(), 2);

  failRefresh();
  await new Promise((resolve) => setImmediate(resolve));
  const gone = await ping();
  assert.equal(gone.ok ? "ok" : gone.error.kind, "network", "a name that no longer resolves must not keep a stale address");
});

test("a live peer resolves at once while getaddrinfo is stalled by a dead peer's name", async (context) => {
  const port = await pongServer(context);
  // Docker's resolver makes every getaddrinfo wait while a dead container name is being looked up.
  const lookup = mock.method(dnsPromises, "lookup", () => new Promise(() => undefined));
  const resolve4 = mock.method(dnsPromises.Resolver.prototype, "resolve4", async (host: string) => {
    if (host === "live-peer") return ["127.0.0.1"];
    throw Object.assign(new Error("queryA ETIMEOUT"), { code: "ETIMEOUT" });
  });
  context.after(() => { lookup.mock.restore(); resolve4.mock.restore(); });

  const dead = rpc({ id: "node-5", host: "dead-peer", port: 7005 }, "POST", "/client/execute", body, isExecuteResponse, 300);
  assert.deepEqual(await rpc({ id: "node-2", host: "live-peer", port }, "POST", "/client/execute", body, isExecuteResponse, 300),
    { ok: true, value: { ok: true, result: "PONG" } });
  const deadResult = await dead;
  assert.equal(deadResult.ok, false);
  assert.equal(lookup.mock.callCount(), 0, "a DNS timeout must not fall back to the stalled getaddrinfo");
});

test("after a failed request the peer is resolved again, so a container restarted on a new IP is reached", async (context) => {
  const port = await pongServer(context);
  const closed = createServer().listen(0, "127.0.0.1");
  await once(closed, "listening");
  const deadPort = (closed.address() as { port: number }).port;
  await new Promise((resolve) => closed.close(resolve));
  let address = "127.0.0.1";
  const resolve4 = mock.method(dnsPromises.Resolver.prototype, "resolve4", async () => [address]);
  context.after(() => resolve4.mock.restore());

  // Same host, two ports standing in for "old IP" (nothing listens) and "new IP".
  const peer = { id: "node-1", host: "restarted-peer", port: deadPort };
  assert.equal((await rpc(peer, "POST", "/client/execute", body, isExecuteResponse, 300)).ok, false);
  address = "127.0.0.1";
  const calls = resolve4.mock.callCount();
  await rpc({ ...peer, port }, "POST", "/client/execute", body, isExecuteResponse, 300);
  assert.equal(resolve4.mock.callCount(), calls + 1, "the failure must trigger a fresh lookup instead of waiting for the TTL");
});
