import { isClusterConfiguration, type ClusterConfiguration, type LogEntry, type NodeAddress } from "@raft/shared";
import { hasQuorum } from "./election.js";

export const addressKey = (node: NodeAddress) => JSON.stringify([node.host.toLowerCase(), node.port]);
export const sameAddress = (left: NodeAddress, right: NodeAddress) => left.id === right.id && addressKey(left) === addressKey(right);
export const nodeListKey = (nodes: readonly NodeAddress[]) => JSON.stringify(
  [...nodes].sort((left, right) => left.id.localeCompare(right.id)).map((node) => [node.id, addressKey(node)]));

export function configurationNodes(configuration: ClusterConfiguration): NodeAddress[] {
  const nodes = configuration.phase === "final" ? configuration.voters : [...configuration.oldVoters, ...configuration.newVoters];
  return [...new Map(nodes.map((node) => [node.id, node])).values()];
}

export const configurationKey = (configuration: ClusterConfiguration) => configuration.phase === "final"
  ? `final:${nodeListKey(configuration.voters)}`
  : `joint:${nodeListKey(configuration.oldVoters)}:${nodeListKey(configuration.newVoters)}`;

export function configurationHasQuorum(acknowledged: Iterable<string>, configuration: ClusterConfiguration): boolean {
  const ids = new Set(acknowledged);
  return configuration.phase === "final"
    ? hasQuorum(ids, configuration.voters.map((node) => node.id))
    : hasQuorum(ids, configuration.oldVoters.map((node) => node.id)) &&
      hasQuorum(ids, configuration.newVoters.map((node) => node.id));
}

// Joint rules apply on receipt; the team keeps them until the final entry is committed.
export function configurationFromLog(initialNodes: NodeAddress[], log: readonly LogEntry[], commitIndex: number,
  starting?: ClusterConfiguration): ClusterConfiguration {
  let configuration: ClusterConfiguration = starting ?? { phase: "final", voters: initialNodes };
  for (const entry of log) {
    if (entry.type !== "config" || !entry.config) continue;
    if (entry.config.phase === "joint" || entry.index <= commitIndex) configuration = entry.config;
  }
  return configuration;
}

export function validConfigurationHistory(initialNodes: NodeAddress[], log: readonly LogEntry[], commitIndex: number,
  starting?: ClusterConfiguration): boolean {
  let previous: ClusterConfiguration = starting ?? { phase: "final", voters: initialNodes };
  let finalIndex = 0;
  for (const entry of log) {
    if (entry.type !== "config") continue;
    const next = entry.config;
    if (!isClusterConfiguration(next)) return false;
    if (next.phase === "joint") {
      if (previous.phase !== "final" || finalIndex > commitIndex ||
          nodeListKey(next.oldVoters) !== nodeListKey(previous.voters)) return false;
    } else {
      if (previous.phase !== "joint" || nodeListKey(next.voters) !== nodeListKey(previous.newVoters)) return false;
      finalIndex = entry.index;
    }
    previous = next;
  }
  return true;
}
