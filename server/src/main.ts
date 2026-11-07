import { readFileSync } from "node:fs";
import { once } from "node:events";
import { createHttpServer } from "./http/server.js";
import { isNodeAddress, type NodeAddress } from "@raft/shared";
import { RaftNode } from "./raft/raft-node.js";
import { readTimingConfig } from "./timing-config.js";

function readNodes(path: string): NodeAddress[] {
  const config: unknown = JSON.parse(readFileSync(path, "utf8"));
  if (typeof config !== "object" || config === null || Array.isArray(config)) {
    throw new Error(`Invalid cluster config in ${path}`);
  }
  const { nodes, bootstrapLeaderId } = config as Record<string, unknown>;
  if (!Array.isArray(nodes) || nodes.length === 0 || !nodes.every(isNodeAddress) ||
      new Set(nodes.map((node) => node.id)).size !== nodes.length ||
      new Set(nodes.map((node) => JSON.stringify([node.host.toLowerCase(), node.port]))).size !== nodes.length ||
      (bootstrapLeaderId !== undefined && bootstrapLeaderId !== nodes[0].id)) {
    throw new Error(`Invalid cluster config in ${path}`);
  }
  return nodes;
}

const configPath = process.env.RAFT_CLUSTER_CONFIG ?? "config/cluster.example.json";
const nodes = readNodes(configPath);
const nodeId = process.env.RAFT_NODE_ID ?? nodes[0].id;
const address = nodes.find((node) => node.id === nodeId);
if (!address) throw new Error(`Node ${nodeId} is not in cluster config ${configPath}`);
const timing = readTimingConfig(process.env);

const raft = new RaftNode({
  address,
  nodes,
  statePath: process.env.RAFT_STATE_PATH ?? `data/${address.id}/raft-state.json`,
  ...timing,
});
const server = createHttpServer({
  appendEntries: (request) => raft.handleAppendEntries(request),
  requestVote: async () => ({ term: raft.currentTerm, voteGranted: false }),
  execute: (request) => raft.execute(request),
  requestLog: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
  join: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
  add: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
  remove: async () => ({ ok: false, error: "NOT_IMPLEMENTED" }),
});

server.listen(address.port, address.host);
await once(server, "listening");
await raft.start();

const shutdown = () => {
  raft.stopHeartbeat();
  server.close();
};
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
