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

function mockLookup(answers: Record<string, () => Promise<{ address: string; family: number }>>) {
  return mock.method(dnsPromises, "lookup", async (host: string) => {
    const answer = answers[host];
    if (!answer) throw notFound();
    return answer();
  });
}

test("concurrent RPCs to a slowly resolving peer share one host lookup instead of queuing one each", async (context) => {
  const lookup = mockLookup({ "slow-peer": () => new Promise((_, reject) => setTimeout(() => reject(notFound()), 300)) });
  context.after(() => lookup.mock.restore());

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
  context.after(() => lookup.mock.restore());

  const peer = { id: "node-2", host: "healthy-peer", port };
  for (let i = 0; i < 3; i++) {
    assert.deepEqual(await rpc(peer, "POST", "/client/execute", body, isExecuteResponse),
      { ok: true, value: { ok: true, result: "PONG" } });
  }
  assert.equal(lookup.mock.callCount(), 1, "heartbeats every few hundred ms must not each hit the resolver");
});

test("an unresolvable peer is reported as a network failure, not a timeout", async (context) => {
  const lookup = mockLookup({});
  context.after(() => lookup.mock.restore());
  const result = await rpc({ id: "node-8", host: "gone-peer", port: 7008 }, "POST", "/client/execute", body, isExecuteResponse, 500);
  assert.equal(result.ok, false);
  if (!result.ok) assert.equal(result.error.kind, "network");
});
