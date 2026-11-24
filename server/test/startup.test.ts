import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { readStartupConfig, joinCluster } from "../src/startup.ts";
import { RaftNode } from "../src/raft/raft-node.ts";

const nodes = [1, 2, 3].map((index) => ({ id: `node-${index}`, host: "127.0.0.1", port: 7000 + index }));
const address = { id: "node-4", host: "127.0.0.1", port: 7004 };
function setup(context: TestContext) {
  const directory = mkdtempSync(join(tmpdir(), "raft-startup-"));
  const configPath = join(directory, "cluster.json");
  writeFileSync(configPath, JSON.stringify({ nodes }));
  context.after(() => rmSync(directory, { recursive: true, force: true }));
  return { directory, configPath, environment: { RAFT_CLUSTER_CONFIG: configPath } };
}

test("fixed initial voters start without a contact address or learner mode", (context) => {
  const { environment } = setup(context);
  const config = readStartupConfig({ ...environment, RAFT_NODE_ID: "node-2" });
  assert.deepEqual(config.address, nodes[1]);
  assert.deepEqual(config.nodes, nodes);
  assert.equal(config.learner, false);
  assert.equal(config.contact, undefined);
});

test("a new server uses an explicit address and a contact without modifying the fixed voter list", (context) => {
  const { environment } = setup(context);
  const config = readStartupConfig({ ...environment, RAFT_NODE_ID: address.id, RAFT_NODE_HOST: address.host,
    RAFT_NODE_PORT: String(address.port), RAFT_CONTACT_ADDRESS: JSON.stringify(nodes[0]) });
  assert.deepEqual(config.address, address);
  assert.deepEqual(config.contact, nodes[0]);
  assert.deepEqual(config.nodes, nodes);
  assert.equal(config.learner, true);
});

test("CLI accepts server ip port contactIp contactPort and matches a known contact", (context) => {
  const { environment } = setup(context);
  const config = readStartupConfig({ ...environment, RAFT_NODE_ID: address.id },
    [address.host, String(address.port), nodes[1].host, String(nodes[1].port)]);
  assert.deepEqual(config.address, address);
  assert.deepEqual(config.contact, nodes[1]);
  assert.equal(config.learner, true);
});

test("manual admission mode keeps the new node a learner until a user adds it", (context) => {
  const { environment } = setup(context);
  const config = readStartupConfig({ ...environment, RAFT_NODE_ID: address.id, RAFT_NODE_HOST: address.host,
    RAFT_NODE_PORT: String(address.port), RAFT_CONTACT_ADDRESS: JSON.stringify(nodes[0]), RAFT_JOIN_ON_START: "0" });
  assert.equal(config.learner, true);
  assert.equal(config.joinOnStart, false);
  assert.throws(() => readStartupConfig({ ...environment, RAFT_JOIN_ON_START: "false" }), /must be 0 or 1/);
});

test("startup rejects duplicate endpoints, missing contact, invalid ports, and malformed CLI", (context) => {
  const { environment, configPath } = setup(context);
  assert.throws(() => readStartupConfig({ ...environment, RAFT_NODE_ID: "new", RAFT_NODE_HOST: "127.0.0.1", RAFT_NODE_PORT: "7005" }), /contact address/);
  assert.throws(() => readStartupConfig(environment, ["127.0.0.1", "65536"]), /valid/);
  assert.throws(() => readStartupConfig(environment, ["127.0.0.1", "7001", "extra"]), /Usage/);
  assert.throws(() => readStartupConfig({ ...environment, RAFT_CONTACT_ADDRESS: '{"id":"bad"}' }), /contact address/);
  writeFileSync(configPath, JSON.stringify({ nodes: [nodes[0], { ...nodes[0], id: "other" }] }));
  assert.throws(() => readStartupConfig(environment), /Invalid cluster config/);
});

function learner(context: TestContext) {
  const { directory } = setup(context);
  const node = new RaftNode({ address, nodes, learner: true, statePath: join(directory, "state.json") });
  context.after(() => node.stop());
  return node;
}

test("joining server follows a Follower redirect as a client and sends its own address", async (context) => {
  const node = learner(context);
  const targets: string[] = [];
  context.mock.method(globalThis, "fetch", async (input: string, init: RequestInit) => {
    const url = new URL(input);
    targets.push(url.host);
    assert.equal(url.pathname, "/cluster/join");
    assert.deepEqual(JSON.parse(String(init.body)).address, address);
    if (targets.length === 1) return Response.json({ ok: false, error: "NOT_LEADER", leader: nodes[1] });
    node.handleAdmitLearner({ term: 1, address, leader: nodes[1], initialNodes: nodes, admissionIndex: 1 });
    return Response.json({ ok: true, result: { phase: "final" } });
  });

  await joinCluster(node, nodes[0], new AbortController().signal);

  assert.deepEqual(targets, ["127.0.0.1:7001", "127.0.0.1:7002"]);
  assert.equal(node.joinRequest.admissionIndex, 1);
});

test("join does not silently promote a node whose old voter state was lost", async (context) => {
  const node = learner(context);
  context.mock.method(globalThis, "fetch", async () => Response.json({ ok: false, error: "STATE_REQUIRED" }));

  await assert.rejects(joinCluster(node, nodes[0], new AbortController().signal), /STATE_REQUIRED/);
  assert.equal(node.role, "LEARNER");
  assert.equal(await node.startElection(), false);
});

test("shutdown aborts an in-flight membership RPC and stops the retry loop", async (context) => {
  const node = learner(context);
  const controller = new AbortController();
  let entered!: () => void;
  const called = new Promise<void>((resolve) => { entered = resolve; });
  context.mock.method(globalThis, "fetch", (_input: string, init: RequestInit) => new Promise((_resolve, reject) => {
    init.signal!.addEventListener("abort", () => reject(init.signal!.reason), { once: true });
    entered();
  }));
  const joining = joinCluster(node, nodes[0], controller.signal);
  await called;
  controller.abort();
  await joining;
});
