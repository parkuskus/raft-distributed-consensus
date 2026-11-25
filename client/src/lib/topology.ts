import type { ExecuteResponse } from "@raft/shared";
import type { Transport } from "./raft-client";

export type ProbeObservation = {
  kind: "leader" | "not-leader" | "no-quorum" | "failed" | "error";
  detail: string;
  leaderHint?: string;
};

export type TopologySnapshot = {
  addresses: string;
  checkedAt: string;
  observations: ProbeObservation[];
};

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
