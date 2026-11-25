import type { ExecuteResponse, NodeRole, NodeStatusResponse } from "@raft/shared";
import type { Transport } from "./raft-client";

export type ProbeObservation = {
  kind: "leader" | "not-leader" | "candidate" | "learner" | "no-quorum" | "quorum-unknown" | "failed" | "error";
  detail: string;
  leaderHint?: string;
};

export type QuorumObservation = "confirmed" | "unavailable" | "unknown" | "no-leader";

export type TopologySnapshot = {
  addresses: string;
  checkedAt: string;
  observations: ProbeObservation[];
  statuses: (NodeStatusResponse | null)[];
  latencies: (number | null)[];
  quorum: QuorumObservation;
};

export const formatRole = (role: NodeRole) => role[0] + role.slice(1).toLowerCase();

export function formatHeartbeat(status: NodeStatusResponse | null | undefined, now = Date.now()): string {
  if (!status) return "Status unavailable";
  if (!status.heartbeat) return status.role === "LEADER" ? "Waiting to send" : "Waiting for Leader";
  const elapsed = Math.max(0, now - status.heartbeat.at);
  const age = elapsed < 1000 ? `${elapsed} ms` : elapsed < 60_000
    ? `${(elapsed / 1000).toFixed(1)} s` : `${Math.floor(elapsed / 60_000)} min`;
  return `${status.heartbeat.direction === "sent" ? "Sent" : "Received"} ${age} ago`;
}

export function classifyProbe(result: Transport<ExecuteResponse>): ProbeObservation {
  if (!result.ok) return { kind: "failed", detail: result.reason };

  const response = result.value;
  if (response.ok) {
    return response.result === "PONG"
      ? { kind: "leader", detail: "PONG · quorum confirmed" }
      : { kind: "error", detail: "Unexpected ping result" };
  }
  if (response.error === "NOT_LEADER") {
    return {
      kind: "not-leader",
      detail: response.leader ? `Leader hint: ${response.leader.id}` : "Leader hint unavailable",
      leaderHint: response.leader?.id,
    };
  }
  if (response.error === "NO_QUORUM") {
    return { kind: "no-quorum", detail: "Leader replied without quorum" };
  }
  return { kind: "error", detail: response.error };
}
