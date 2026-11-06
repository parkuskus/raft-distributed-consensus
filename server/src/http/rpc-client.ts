import type { NodeAddress } from "@raft/shared";

export type RpcTransportError = {
  kind: "timeout" | "network" | "invalid-response";
  message: string;
};
export type RpcResult<T> =
  | { ok: true; value: T }
  | { ok: false; error: RpcTransportError };
export type RpcResponseValidator<T> = (value: unknown) => value is T;

export async function rpc<T>(
  address: NodeAddress,
  method: "GET" | "POST",
  path: string,
  body: unknown,
  validateResponse: RpcResponseValidator<T>,
  timeoutMs = 1000,
): Promise<RpcResult<T>> {
  const hostname = address.host.includes(":") && !address.host.startsWith("[")
    ? `[${address.host}]`
    : address.host;
  try {
    const response = await fetch(`http://${hostname}:${address.port}${path}`, {
      method,
      headers: body === undefined ? undefined : { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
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
  }
}
