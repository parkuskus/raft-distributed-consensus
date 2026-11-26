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

// One shared lookup per host. In Docker every lookup stalls ~4 s while a dead peer's name is resolving,
// so a known address keeps being used while it is refreshed, and is dropped once the name stops resolving.
function resolveHost(host: string): Promise<string> {
  if (isIP(host)) return Promise.resolve(host);
  let entry = lookups.get(host);
  if (!entry || (entry.checkedAt !== undefined && Date.now() - entry.checkedAt >= LOOKUP_TTL_MS)) {
    const next: Lookup = { address: entry?.address, pending: dnsPromises.lookup(host).then(({ address }) => address) };
    next.pending.then((address) => { next.address = address; }, () => { next.address = undefined; })
      .finally(() => { next.checkedAt = Date.now(); });
    lookups.set(host, next);
    entry = next;
  }
  return entry.address === undefined ? entry.pending : Promise.resolve(entry.address);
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
  try {
    const ip = await Promise.race([resolveHost(address.host.replace(/^\[(.*)\]$/, "$1")), untilAborted(signal)]);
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
