import { normalizeUrl, type NodeEndpoint } from "./raft-client";

const STORAGE_KEY = "raft-client-nodes";

export const DEFAULT_NODES: NodeEndpoint[] = [1, 2, 3, 4].map((index) => ({
  id: `node-${index}`,
  url: `http://127.0.0.1:${7000 + index}`,
}));

export function isValidEndpoint(node: NodeEndpoint): boolean {
  if (node.id.trim() === "") return false;
  try {
    const url = new URL(normalizeUrl(node.url));
    return url.protocol === "http:" || url.protocol === "https:";
  } catch {
    return false;
  }
}

export function loadNodes(storage: Pick<Storage, "getItem"> | null): NodeEndpoint[] {
  try {
    const stored: unknown = JSON.parse(storage?.getItem(STORAGE_KEY) ?? "null");
    if (Array.isArray(stored) && stored.length > 0 && stored.every((node) =>
      typeof node?.id === "string" && typeof node?.url === "string")) return stored;
  } catch {
    // Fall through to defaults on unreadable storage.
  }
  return DEFAULT_NODES;
}

export function saveNodes(storage: Pick<Storage, "setItem"> | null, nodes: NodeEndpoint[]): void {
  try {
    storage?.setItem(STORAGE_KEY, JSON.stringify(nodes));
  } catch {
    // Address book is a convenience; ignore storage failures.
  }
}
