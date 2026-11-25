import assert from "node:assert/strict";
import test from "node:test";
import { usableNodes } from "../src/lib/address-book";

test("ambiguous node IDs cannot be selected or used as Leader hint targets", () => {
  const nodes = [
    { id: "node-1", url: "http://127.0.0.1:7001" },
    { id: "node-1", url: "http://127.0.0.1:7009" },
    { id: "node-2", url: "http://127.0.0.1:7002" },
    { id: "node-3", url: "not-a-url" },
  ];
  assert.deepEqual(usableNodes(nodes), [nodes[2]]);
});
