import assert from "node:assert/strict";
import test from "node:test";
import { DEFAULT_NODES, isValidEndpoint, loadNodes, saveNodes, usableNodes } from "../src/lib/address-book";

test("ambiguous node IDs cannot be selected or used as Leader hint targets", () => {
  const nodes = [
    { id: "node-1", url: "http://127.0.0.1:7001" },
    { id: "node-1", url: "http://127.0.0.1:7009" },
    { id: "node-2", url: "http://127.0.0.1:7002" },
    { id: "node-3", url: "not-a-url" },
  ];
  assert.deepEqual(usableNodes(nodes), [nodes[2]]);
});

// Spec 2.1 #7: the client knows some or all server addresses; the demo uses four server nodes.
const memoryStorage = (initial: Record<string, string> = {}) => {
  const data = new Map(Object.entries(initial));
  return {
    getItem: (key: string) => data.get(key) ?? null,
    setItem: (key: string, value: string) => void data.set(key, value),
  };
};

test("default address book lists the four demo servers with distinct ids and valid URLs", () => {
  assert.equal(DEFAULT_NODES.length, 4);
  assert.equal(new Set(DEFAULT_NODES.map((node) => node.id)).size, 4);
  assert.equal(new Set(DEFAULT_NODES.map((node) => node.url)).size, 4);
  for (const node of DEFAULT_NODES) assert.ok(isValidEndpoint(node), node.url);
});

test("endpoint validation accepts http(s) addresses and rejects anything a browser cannot POST to", () => {
  const ok = (url: string, id = "node-1") => isValidEndpoint({ id, url });
  assert.ok(ok("http://127.0.0.1:7001"));
  assert.ok(ok("https://raft.example:443/"));
  assert.ok(ok("  http://10.0.0.5:7005  "));
  assert.equal(ok("not a url"), false);
  assert.equal(ok(""), false);
  assert.equal(ok("ftp://127.0.0.1:7001"), false);
  assert.equal(ok("javascript:alert(1)"), false);
  assert.equal(ok("http://127.0.0.1:7001", "   "), false, "a node needs a non-blank id to match Leader hints");
});

test("a saved partial address book is restored as-is: the client may know only some servers", () => {
  const storage = memoryStorage();
  const partial = [{ id: "node-3", url: "http://127.0.0.1:7003" }];
  saveNodes(storage, partial);
  assert.deepEqual(loadNodes(storage), partial);
});

test("unusable stored address books fall back to the defaults instead of leaving the client without servers", () => {
  const stored = (value: string) => loadNodes(memoryStorage({ "raft-client-nodes": value }));
  assert.deepEqual(loadNodes(null), DEFAULT_NODES);
  assert.deepEqual(loadNodes(memoryStorage()), DEFAULT_NODES);
  assert.deepEqual(stored("{not json"), DEFAULT_NODES);
  assert.deepEqual(stored("[]"), DEFAULT_NODES);
  assert.deepEqual(stored('{"id":"node-1"}'), DEFAULT_NODES);
  assert.deepEqual(stored('[{"id":"node-1"}]'), DEFAULT_NODES);
  assert.deepEqual(stored('[{"id":1,"url":"http://127.0.0.1:7001"}]'), DEFAULT_NODES);
  const throwing = { getItem: () => { throw new Error("SecurityError"); } };
  assert.deepEqual(loadNodes(throwing), DEFAULT_NODES);
});

test("a storage failure while saving does not break the client", () => {
  const full = { setItem: () => { throw new Error("QuotaExceededError"); } };
  assert.doesNotThrow(() => saveNodes(full, DEFAULT_NODES));
  assert.doesNotThrow(() => saveNodes(null, DEFAULT_NODES));
});
