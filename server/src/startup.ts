import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { isNodeAddress, isNodeList, isClusterChangeResponse, type NodeAddress } from "@raft/shared";
import { rpc } from "./http/rpc-client.js";
import { logAction } from "./raft/logger.js";
import type { RaftNode } from "./raft/raft-node.js";

type Environment = Record<string, string | undefined>;

export function readStartupConfig(environment: Environment, args: string[] = []) {
  const projectRoot = fileURLToPath(new URL("../..", import.meta.url));
  const configPath = environment.RAFT_CLUSTER_CONFIG ?? join(projectRoot, "config/cluster.example.json");
  const config: unknown = JSON.parse(readFileSync(configPath, "utf8"));
  if (typeof config !== "object" || config === null || !isNodeList((config as { nodes?: unknown }).nodes)) {
    throw new Error(`Invalid cluster config in ${configPath}`);
  }
  const nodes = (config as { nodes: NodeAddress[] }).nodes;
  if (![0, 2, 4].includes(args.length)) throw new Error("Usage: server <ip> <port> [contactIp contactPort]");
  const declared = nodes.find((node) => node.id === environment.RAFT_NODE_ID) ?? (environment.RAFT_NODE_ID ? undefined : nodes[0]);
  const host = args[0] ?? environment.RAFT_NODE_HOST ?? declared?.host;
  const portText = args[1] ?? environment.RAFT_NODE_PORT ?? declared?.port.toString();
  const known = nodes.find((node) => node.host.toLowerCase() === host?.toLowerCase() && node.port.toString() === portText);
  const address = { id: environment.RAFT_NODE_ID ?? known?.id ?? `${host}:${portText}`, host, port: Number(portText) };
  if (!isNodeAddress(address)) throw new Error("Provide a valid RAFT_NODE_ID/RAFT_NODE_HOST/RAFT_NODE_PORT or server <ip> <port>");
  let contact: NodeAddress | undefined;
  if (args.length === 4) {
    contact = nodes.find((node) => node.host.toLowerCase() === args[2].toLowerCase() && node.port === Number(args[3])) ??
      { id: `${args[2]}:${args[3]}`, host: args[2], port: Number(args[3]) };
  } else if (environment.RAFT_CONTACT_ADDRESS) {
    contact = JSON.parse(environment.RAFT_CONTACT_ADDRESS);
  }
  if (contact !== undefined && !isNodeAddress(contact)) throw new Error("Invalid contact address");
  if (!nodes.some((node) => node.id === address.id) && !contact) throw new Error("A new node requires a contact address");
  if (environment.RAFT_JOIN_ON_START !== undefined && !["0", "1"].includes(environment.RAFT_JOIN_ON_START)) {
    throw new Error("RAFT_JOIN_ON_START must be 0 or 1");
  }
  return {
    address, nodes, contact, learner: Boolean(contact), joinOnStart: environment.RAFT_JOIN_ON_START !== "0",
    statePath: environment.RAFT_STATE_PATH ?? join(projectRoot, "data", encodeURIComponent(address.id).replaceAll(".", "%2E"), "raft-state.json"),
  };
}

function retryDelay(signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const finish = () => { clearTimeout(timer); signal.removeEventListener("abort", finish); resolve(); };
    const timer = setTimeout(finish, 500);
    signal.addEventListener("abort", finish, { once: true });
    if (signal.aborted) finish();
  });
}

// The joining server is a client here: a Follower supplies a hint and never forwards the join.
export async function joinCluster(node: RaftNode, contact: NodeAddress, signal: AbortSignal): Promise<void> {
  const seeds = [contact, ...node.nodes.filter((peer) => peer.id !== node.address.id && peer.id !== contact.id)];
  let target = contact;
  let nextSeed = 0;
  while (!signal.aborted) {
    logAction(node.address, node.role, `requesting membership from ${target.id}`);
    const response = await rpc(target, "POST", "/cluster/join", node.joinRequest,
      isClusterChangeResponse, Math.max(30_000, node.membershipTimeoutMs + node.electionTimeoutMinMs * 4), signal);
    if (signal.aborted) return;
    if (response.ok) {
      if (response.value.ok) {
        if (node.joinRequest.learner && node.joinRequest.admissionIndex === undefined) {
          throw new Error("STATE_REQUIRED: remove the old member before admitting a node with empty state");
        }
        logAction(node.address, node.role, "membership join committed; following Leader replication");
        return;
      }
      const { error, leader } = response.value;
      if (error === "NOT_LEADER" && leader && leader.id !== target.id) { target = leader; continue; }
      if (["STATE_REQUIRED", "ADDRESS_CONFLICT", "IDENTITY_MISMATCH", "CLUSTER_MISMATCH", "BAD_REQUEST"].includes(error)) {
        throw new Error(`Join rejected: ${error}`);
      }
      logAction(node.address, node.role, `join deferred (${error})`);
    } else logAction(node.address, node.role, `contact ${target.id} unavailable (${response.error.kind})`);
    target = seeds[nextSeed++ % seeds.length];
    await retryDelay(signal);
  }
}
