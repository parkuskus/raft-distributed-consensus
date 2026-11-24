import assert from "node:assert/strict";
import { test } from "node:test";
import type { ClusterChangeResponse } from "@raft/shared";
import { membershipOutcome, parseMemberAddress } from "../src/lib/membership";
import { callWithRedirect, membershipCall } from "../src/lib/raft-client";

const address = { id: "node-5", host: "node-5", port: 7005 };
const book = [1, 2].map((index) => ({ id: `node-${index}`, url: `http://127.0.0.1:${7000 + index}` }));
const answered = (response: ClusterChangeResponse) => ({ kind: "answered" as const, response, node: book[0], hops: [] });

test("membership form validates advertised addresses and numeric port bounds", () => {
  assert.deepEqual(parseMemberAddress(" node-5 ", " node-5 ", "7005"), { ok: true, address });
  for (const port of ["", "0", "65536", "1.5", "NaN"]) assert.equal(parseMemberAddress("node-5", "node-5", port).ok, false);
  assert.equal(parseMemberAddress("", "node-5", "7005").ok, false);
  assert.equal(parseMemberAddress("node-5", "http://node-5", "7005").ok, false);
  assert.equal(parseMemberAddress("node-5", "node-5/path", "7005").ok, false);
});

test("membership UI reports success only for a final committed configuration", () => {
  assert.equal(membershipOutcome(answered({ ok: true, result: { phase: "final" } })).status, "ok");
  for (const phase of ["learner", "joint", undefined] as const) {
    assert.equal(membershipOutcome(answered({ ok: true, result: { phase } })).status, "unknown");
  }
  assert.equal(membershipOutcome(answered({ ok: false, error: "NO_QUORUM" })).status, "unknown");
  assert.equal(membershipOutcome(answered({ ok: false, error: "STATE_REQUIRED" })).status, "error");
  assert.equal(membershipOutcome({ kind: "unknown", reason: "timeout", hops: [] }).status, "unknown");
});

test("add member follows client-side redirect while preserving the advertised server address", async (context) => {
  const calls: Array<{ url: string; body: unknown }> = [];
  context.mock.method(globalThis, "fetch", async (url: string, init: RequestInit) => {
    calls.push({ url, body: JSON.parse(String(init.body)) });
    return Response.json(calls.length === 1
      ? { ok: false, error: "NOT_LEADER", leader: { id: "node-2", host: "node-2", port: 7002 } }
      : { ok: true, result: { phase: "final" } });
  });

  const result = await callWithRedirect(book[0], book, membershipCall("add", address));

  assert.deepEqual(calls, [
    { url: `${book[0].url}/cluster/add`, body: { address } },
    { url: `${book[1].url}/cluster/add`, body: { address } },
  ]);
  assert.equal(membershipOutcome(result).status, "ok");
});

test("add and remove calls can run concurrently without waiting for the other response", async (context) => {
  let release!: () => void;
  const added = new Promise<void>((resolve) => { release = resolve; });
  const calls: string[] = [];
  context.mock.method(globalThis, "fetch", async (url: string, init: RequestInit) => {
    calls.push(url);
    assert.equal(init.method, "POST");
    assert.deepEqual(JSON.parse(String(init.body)), { address });
    if (url.endsWith("/add")) await added;
    else release();
    return Response.json({ ok: true, result: { phase: "final" } });
  });

  const results = await Promise.all([membershipCall("add", address)(book[0]), membershipCall("remove", address)(book[0])]);

  assert.ok(results.every((result) => result.ok));
  assert.deepEqual(calls, [`${book[0].url}/cluster/add`, `${book[0].url}/cluster/remove`]);
});
