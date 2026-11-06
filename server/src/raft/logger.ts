import type { NodeAddress, NodeRole } from "@raft/shared";

export function logAction(address: NodeAddress, role: NodeRole, message: string): void {
  const time = new Date().toTimeString().slice(0, 8);
  console.log(`[${address.host}:${address.port}] [${time}] [${role}] ${message}`);
}
