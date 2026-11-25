import {
  isExecuteResponse,
  isNodeStatusResponse,
  isRequestLogResponse,
  isClusterChangeResponse,
  type ClusterChangeResponse,
  type ClientResponse,
  type ExecuteRequest,
  type ExecuteResponse,
  type NodeAddress,
  type NodeStatusResponse,
  type RequestLogResponse,
} from "@raft/shared";

export type NodeEndpoint = { id: string; url: string };
export type Hop = { node: NodeEndpoint; outcome: string };
export type Transport<T> = { ok: true; value: T } | { ok: false; reason: string };
export type Call<T> = (node: NodeEndpoint) => Promise<Transport<T>>;

export type RedirectResult<T> =
  | { kind: "answered"; response: T; node: NodeEndpoint; hops: Hop[] }
  | { kind: "unknown"; reason: string; hops: Hop[] };

export type RedirectOptions = {
  maxAttempts?: number;
  retryDelayMs?: number;
  sleep?: (ms: number) => Promise<void>;
};

export const normalizeUrl = (url: string) => url.trim().replace(/\/+$/, "");

// Prefer the operator's address book: in Docker the Leader reports its in-network host name.
export function resolveLeader(leader: NodeAddress, book: NodeEndpoint[]): NodeEndpoint {
  const known = book.find((node) => node.id === leader.id);
  if (known) return known;
  const host = leader.host.includes(":") && !leader.host.startsWith("[") ? `[${leader.host}]` : leader.host;
  return { id: leader.id, url: `http://${host}:${leader.port}` };
}

function nextInBook(current: NodeEndpoint, book: NodeEndpoint[], tried: Set<string>): NodeEndpoint {
  const untried = book.find((node) => !tried.has(node.id));
  if (untried) return untried;
  const index = book.findIndex((node) => node.id === current.id);
  return book[(index + 1) % book.length] ?? current;
}

// Client-side redirect: follow NOT_LEADER hints, fall back to other known nodes on failure.
export async function callWithRedirect<T extends ClientResponse<unknown>>(
  start: NodeEndpoint,
  book: NodeEndpoint[],
  call: Call<T>,
  options: RedirectOptions = {},
): Promise<RedirectResult<T>> {
  const maxAttempts = options.maxAttempts ?? 10;
  const retryDelayMs = options.retryDelayMs ?? 500;
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)));
  const hops: Hop[] = [];
  const tried = new Set<string>();
  let target = start;

  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    tried.add(target.id);
    const result = await call(target);
    if (!result.ok) {
      hops.push({ node: target, outcome: result.reason });
      target = nextInBook(target, book, tried);
      await sleep(retryDelayMs);
      continue;
    }
    const response = result.value;
    if (!response.ok && response.error === "NOT_LEADER") {
      if (response.leader && response.leader.id !== target.id) {
        const leader = resolveLeader(response.leader, book);
        hops.push({ node: target, outcome: `NOT_LEADER -> ${leader.id}` });
        target = leader;
        continue;
      }
      hops.push({ node: target, outcome: "NOT_LEADER (leader unknown)" });
      target = nextInBook(target, book, tried);
      await sleep(retryDelayMs);
      continue;
    }
    hops.push({ node: target, outcome: response.ok ? "OK" : response.error });
    return { kind: "answered", response, node: target, hops };
  }
  return { kind: "unknown", reason: `no Leader answered after ${maxAttempts} attempts`, hops };
}

export function httpCall<T>(
  method: "GET" | "POST",
  path: string,
  body: unknown,
  validate: (value: unknown) => value is T,
  timeoutMs = 5000,
): Call<T> {
  return async (node) => {
    try {
      const response = await fetch(`${normalizeUrl(node.url)}${path}`, {
        method,
        headers: body === undefined ? undefined : { "content-type": "application/json" },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(timeoutMs),
      });
      const value: unknown = await response.json().catch(() => undefined);
      if (!validate(value)) return { ok: false, reason: `invalid response (HTTP ${response.status})` };
      return { ok: true, value };
    } catch (error) {
      const timedOut = error instanceof Error && error.name === "TimeoutError";
      return { ok: false, reason: timedOut ? "timeout" : "unreachable" };
    }
  };
}

export const executeCall = (request: ExecuteRequest) =>
  httpCall<ExecuteResponse>("POST", "/client/execute", request, isExecuteResponse);

export const requestLogCall = () =>
  httpCall<RequestLogResponse>("GET", "/client/request-log", undefined, isRequestLogResponse);

export const nodeStatusCall = () =>
  httpCall<NodeStatusResponse>("GET", "/client/status", undefined, isNodeStatusResponse, 3500);

export type MembershipOperation = "add" | "remove";
export const membershipCall = (operation: MembershipOperation, address: NodeAddress) =>
  httpCall<ClusterChangeResponse>("POST", `/cluster/${operation}`, { address }, isClusterChangeResponse, 30_000);

// NO_QUORUM and transport failures leave the outcome unknown, so the same seq must be retried.
export function isDefinitive(result: RedirectResult<ClientResponse<unknown>>): boolean {
  return result.kind === "answered" && (result.response.ok || result.response.error !== "NO_QUORUM");
}
