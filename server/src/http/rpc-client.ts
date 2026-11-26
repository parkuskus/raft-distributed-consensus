import { promises as dnsPromises } from "node:dns";
import { isIP } from "node:net";
import type { NodeAddress } from "@raft/shared";

export type RpcTransportError = {
  kind: "timeout" | "network" | "invalid-response";
  message: string;
};
export type RpcResult<T> =
  | { ok: true; value: T }
  | { ok: false; error: RpcTransportError };
export type RpcResponseValidator<T> = (value: unknown) => value is T;

const LOOKUP_TTL_MS = 2_000;
type Lookup = { address?: string; pending: Promise<string>; checkedAt?: number };
const lookups = new Map<string, Lookup>();

const resolver = new dnsPromises.Resolver({ timeout: 1_000, tries: 1 });

// In Docker, getaddrinfo waits ~4 s while any dead peer's name is resolving; querying the DNS server directly
// does not. getaddrinfo is kept only for names the server does not know (hosts file, e.g. localhost).
async function lookupAddress(host: string): Promise<string> {
  try {
    return (await resolver.resolve4(host))[0];
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ETIMEOUT") throw error;
    return (await dnsPromises.lookup(host)).address;
  }
}

// One shared lookup per host; a known address keeps being used while it is refreshed,
// and is dropped once the name stops resolving or a request to it fails.
function resolveHost(host: string): Promise<string> {
  if (isIP(host)) return Promise.resolve(host);
  let entry = lookups.get(host);
  if (!entry || (entry.checkedAt !== undefined && Date.now() - entry.checkedAt >= LOOKUP_TTL_MS)) {
    const next: Lookup = { address: entry?.address, pending: lookupAddress(host) };
    next.pending.then((address) => { next.address = address; }, () => { next.address = undefined; })
      .finally(() => { next.checkedAt = Date.now(); });
    lookups.set(host, next);
    entry = next;
  }
  return entry.address === undefined ? entry.pending : Promise.resolve(entry.address);
}

// A restarted container may come back on another IP.
function forgetHost(host: string) {
  const entry = lookups.get(host);
  if (entry?.checkedAt !== undefined) lookups.set(host, { pending: entry.pending, checkedAt: 0 });
}

function untilAborted(signal: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    if (signal.aborted) reject(signal.reason);
    else signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
}

export async function rpc<T>(
  address: NodeAddress,
  method: "GET" | "POST",
  path: string,
  body: unknown,
  validateResponse: RpcResponseValidator<T>,
  timeoutMs = 1000,
  externalSignal?: AbortSignal,
): Promise<RpcResult<T>> {
  const timeoutSignal = AbortSignal.timeout(timeoutMs);
  const controller = externalSignal ? new AbortController() : undefined;
  const abortExternal = () => controller?.abort(externalSignal?.reason);
  const abortTimeout = () => controller?.abort(timeoutSignal.reason);
  if (controller) {
    externalSignal!.addEventListener("abort", abortExternal, { once: true });
    timeoutSignal.addEventListener("abort", abortTimeout, { once: true });
    if (externalSignal!.aborted) abortExternal();
  }
  const signal = controller?.signal ?? timeoutSignal;
  const host = address.host.replace(/^\[(.*)\]$/, "$1");
  try {
    const ip = await Promise.race([resolveHost(host), untilAborted(signal)]);
    const hostname = isIP(ip) === 6 ? `[${ip}]` : ip;
    const response = await fetch(`http://${hostname}:${address.port}${path}`, {
      method,
      headers: body === undefined ? undefined : { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal,
    });
    if (!response.ok) {
      return {
        ok: false,
        error: { kind: "invalid-response", message: `HTTP ${response.status}` },
      };
    }
    let value: unknown;
    try {
      value = await response.json();
    } catch {
      return {
        ok: false,
        error: { kind: "invalid-response", message: "Response was not valid JSON" },
      };
    }
    if (!validateResponse(value)) {
      return {
        ok: false,
        error: { kind: "invalid-response", message: "Response did not match the expected contract" },
      };
    }
    return { ok: true, value };
  } catch (error) {
    if (!externalSignal?.aborted) forgetHost(host);
    const timedOut = error instanceof Error && error.name === "TimeoutError";
    return {
      ok: false,
      error: {
        kind: timedOut ? "timeout" : "network",
        message: error instanceof Error ? error.message : String(error),
      },
    };
  } finally {
    externalSignal?.removeEventListener("abort", abortExternal);
    timeoutSignal.removeEventListener("abort", abortTimeout);
  }
}
