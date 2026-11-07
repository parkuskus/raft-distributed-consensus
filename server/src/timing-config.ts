const defaults = { heartbeatIntervalMs: 500, rpcTimeoutMs: 1000 };

export function readTimingConfig(environment: Record<string, string | undefined>) {
  const readPositiveInteger = (name: string, fallback: number) => {
    const value = environment[name];
    if (value === undefined) return fallback;
    if (!/^[1-9]\d*$/.test(value) || !Number.isSafeInteger(Number(value))) {
      throw new Error(`${name} must be a positive integer`);
    }
    return Number(value);
  };

  return {
    heartbeatIntervalMs: readPositiveInteger("RAFT_HEARTBEAT_INTERVAL_MS", defaults.heartbeatIntervalMs),
    rpcTimeoutMs: readPositiveInteger("RAFT_RPC_TIMEOUT_MS", defaults.rpcTimeoutMs),
  };
}
