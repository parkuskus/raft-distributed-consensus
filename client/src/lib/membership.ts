import { isNodeAddress, type ClusterChangeResponse, type NodeAddress } from "@raft/shared";
import type { RedirectResult } from "./raft-client";

export function parseMemberAddress(id: string, host: string, port: string):
  { ok: true; address: NodeAddress } | { ok: false; error: string } {
  const address = { id: id.trim(), host: host.trim(), port: /^\d+$/.test(port) ? Number(port) : NaN };
  if (!isNodeAddress(address)) return { ok: false, error: "Enter a member ID, host, and port from 1 to 65535." };
  if (/[\s/?#]/.test(address.host) || address.host.includes("://")) {
    return { ok: false, error: "Use the advertised host name or IP without a protocol or path." };
  }
  return { ok: true, address };
}

export type MembershipOutcome = { status: "ok" | "error" | "unknown"; text: string };
export function membershipOutcome(result: RedirectResult<ClusterChangeResponse>): MembershipOutcome {
  if (result.kind === "unknown") return { status: "unknown", text: `outcome unknown: ${result.reason}; retry the same change` };
  if (!result.response.ok) return {
    status: ["NO_QUORUM", "INTERNAL_ERROR"].includes(result.response.error) ? "unknown" : "error",
    text: result.response.error,
  };
  return result.response.result.phase === "final"
    ? { status: "ok", text: "Final membership configuration committed." }
    : { status: "unknown", text: `Waiting for final configuration (${result.response.result.phase ?? "pending"}); retry the same change.` };
}
